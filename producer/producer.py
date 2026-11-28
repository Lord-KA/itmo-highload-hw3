import json
import logging
import os
import random
import signal
import sqlite3
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from prometheus_client import Counter, start_http_server


running = True
delivered_total = Counter("events_producer_delivered_total", "Confirmed Kafka deliveries")
delivery_failures_total = Counter("events_producer_delivery_failures_total", "Failed Kafka delivery attempts")


def stop(signal_number, frame):
    global running
    running = False
    logging.info("Received signal %s; stopping production", signal_number)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    start_http_server(8000)
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    pod_id = os.environ["POD_ID"]
    key_mode = os.getenv("KEY_MODE", "user_id")
    if key_mode not in ("user_id", "none"):
        raise ValueError("KEY_MODE must be user_id or none")

    rate = float(os.getenv("RATE_PER_SECOND", "10"))
    user_count = int(os.getenv("USERS_PER_PRODUCER", "10"))
    if rate <= 0 or user_count <= 0:
        raise ValueError("RATE_PER_SECOND and USERS_PER_PRODUCER must be positive")

    database = sqlite3.connect("/data/producer.db")
    database.execute(
        "CREATE TABLE IF NOT EXISTS users ("
        "user_id TEXT PRIMARY KEY, next_seq INTEGER NOT NULL, pending_event TEXT)"
    )
    database.commit()

    users = []
    for number in range(1, user_count + 1):
        user_id = f"{pod_id}-user-{number}"
        users.append(user_id)
        database.execute(
            "INSERT OR IGNORE INTO users (user_id, next_seq) VALUES (?, 1)",
            (user_id,),
        )
    database.commit()

    producer = Producer({
        "bootstrap.servers": os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "kafka-1:19092,kafka-2:19092,kafka-3:19092",
        ),
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
    })

    logging.info("pod=%s users=%d rate=%s/s key_mode=%s", pod_id, user_count, rate, key_mode)
    user_index = 0
    try:
        while running:
            user_id = users[user_index]
            row = database.execute(
                "SELECT next_seq, pending_event FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            next_seq, pending_event = row
            if pending_event is not None:
                event = json.loads(pending_event)
            else:
                event = {
                    "event_id": str(uuid.uuid4()),
                    "user_id": user_id,
                    "type": random.choice(["page_view", "add_to_cart", "purchase"]),
                    "seq": next_seq,
                    "produced_at": datetime.now(timezone.utc).isoformat(),
                    "payload": {"poison": random.random() < 0.02},
                }
                database.execute(
                    "UPDATE users SET pending_event = ? WHERE user_id = ?",
                    (json.dumps(event), user_id),
                )
                database.commit()
            key = user_id if key_mode == "user_id" else None
            sent = False
            while running and not sent:
                delivery_errors = []

                def on_delivery(error, message):
                    if error is not None:
                        logging.error("Delivery failed for event_id=%s: %s", event["event_id"], error)
                        delivery_errors.append(error)

                try:
                    producer.produce(
                        "events",
                        key=key,
                        value=json.dumps(event).encode("utf-8"),
                        on_delivery=on_delivery,
                    )
                    while producer.flush(1.0) > 0:
                        pass
                except Exception:
                    logging.exception("Failed to produce event_id=%s", event["event_id"])
                    delivery_errors.append("produce failed")

                if delivery_errors:
                    delivery_failures_total.inc()
                    if running:
                        time.sleep(1)
                else:
                    sent = True

            if not sent:
                break

            delivered_total.inc()

            database.execute(
                "UPDATE users SET next_seq = ?, pending_event = NULL WHERE user_id = ?",
                (event["seq"] + 1, user_id),
            )
            database.commit()
            logging.info("Delivered user_id=%s seq=%d poison=%s", user_id, event["seq"], event["payload"]["poison"])
            user_index = (user_index + 1) % user_count
            time.sleep(1 / rate)
    finally:
        pending = producer.flush(50)
        if pending:
            logging.error("Shutdown left %d messages undelivered", pending)
        else:
            logging.info("Producer buffer is empty")
        database.close()


if __name__ == "__main__":
    main()
