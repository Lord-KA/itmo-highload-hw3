import json
import logging
import os
import signal
import time

import psycopg2
from confluent_kafka import Consumer, Producer, TopicPartition
from prometheus_client import Counter, Gauge, start_http_server


running = True
sink_inserts_total = Counter("events_consumer_sink_inserts_total", "New events committed to the sink")
duplicates_total = Counter("events_consumer_duplicates_total", "Duplicate events committed to the sink")
dlt_deliveries_total = Counter("events_consumer_dlt_deliveries_total", "Events confirmed in the dead letter topic")
dlt_errors_total = Counter("events_consumer_dlt_errors_total", "Failed dead letter delivery attempts")
processing_failures_total = Counter("events_consumer_processing_failures_total", "Failed processing attempts")
sink_errors_total = Counter("events_consumer_sink_errors_total", "Failed sink write attempts")
commit_errors_total = Counter("events_consumer_commit_errors_total", "Failed Kafka offset commits")
partition_assignment = Gauge(
    "events_consumer_partition_assignment",
    "Whether this consumer currently owns an events partition",
    ["partition"],
)


def stop(signal_number, frame):
    global running
    running = False
    logging.info("Received signal %s; stopping", signal_number)


def connect_to_sink():
    while running:
        try:
            return psycopg2.connect(os.environ["DATABASE_URL"])
        except psycopg2.Error:
            sink_errors_total.inc()
            logging.exception("Sink connection failed; retrying")
            time.sleep(1)
    return None


def write_to_sink(database, event, message, worker_id):
    duplicate = False
    with database:
        with database.cursor() as cursor:
            cursor.execute(
                "INSERT INTO processed_events "
                "(event_id, user_id, seq, worker_id, topic, partition_id, kafka_offset) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s) "
                "ON CONFLICT (event_id) DO NOTHING",
                (
                    event["event_id"], event["user_id"], event["seq"], worker_id,
                    message.topic(), message.partition(), message.offset(),
                ),
            )
            if cursor.rowcount == 0:
                duplicate = True
                cursor.execute(
                    "UPDATE metrics SET value = value + 1 WHERE name = 'duplicates_dropped'"
                )
                logging.info("Duplicate dropped event_id=%s", event["event_id"])
    if duplicate:
        duplicates_total.inc()
    else:
        sink_inserts_total.inc()


def send_to_dlt(producer, message, reason):
    errors = []

    def on_delivery(error, delivered_message):
        if error is not None:
            errors.append(error)

    producer.produce(
        "events.dlt",
        key=message.key(),
        value=message.value(),
        headers={
            "error_reason": str(reason).encode("utf-8"),
            "original_topic": message.topic().encode("utf-8"),
            "original_partition": str(message.partition()).encode("ascii"),
            "original_offset": str(message.offset()).encode("ascii"),
        },
        on_delivery=on_delivery,
    )
    while producer.flush(1.0) > 0:
        pass
    if errors:
        raise RuntimeError(f"DLT delivery failed: {errors[0]}")
    dlt_deliveries_total.inc()
    logging.info("Sent to DLT %s[%d]@%d: %s", message.topic(), message.partition(), message.offset(), reason)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    start_http_server(8000)
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    worker_id = os.environ["WORKER_ID"]
    for partition_number in range(3):
        partition_assignment.labels(partition=str(partition_number)).set(0)
    delay_ms = int(os.getenv("PROCESSING_DELAY_MS", "10"))
    if delay_ms < 0:
        raise ValueError("PROCESSING_DELAY_MS must not be negative")

    brokers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "kafka-1:19092,kafka-2:19092,kafka-3:19092",
    )
    consumer = Consumer({
        "bootstrap.servers": brokers,
        "group.id": "events-processor",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 900000,
    })
    dlt_producer = Producer({
        "bootstrap.servers": brokers,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
    })
    database = connect_to_sink()
    if database is None:
        return

    processed_offsets = {}

    def commit_offsets(partitions):
        offsets = []
        for partition in partitions:
            key = (partition.topic, partition.partition)
            if key in processed_offsets:
                offsets.append(TopicPartition(partition.topic, partition.partition, processed_offsets[key]))
        if offsets:
            consumer.commit(offsets=offsets, asynchronous=False)

    def on_assign(client, partitions):
        assigned = {partition.partition for partition in partitions if partition.topic == "events"}
        for partition_number in range(3):
            partition_assignment.labels(partition=str(partition_number)).set(
                1 if partition_number in assigned else 0
            )
        logging.info("Assigned partitions: %s", partitions)

    def on_revoke(client, partitions):
        logging.info("Revoking partitions: %s", partitions)
        try:
            commit_offsets(partitions)
        except Exception:
            commit_errors_total.inc()
            logging.exception("Commit during rebalance failed; records may be redelivered")
        for partition in partitions:
            if partition.topic == "events":
                partition_assignment.labels(partition=str(partition.partition)).set(0)
            processed_offsets.pop((partition.topic, partition.partition), None)

    def on_lost(client, partitions):
        logging.warning("Lost partitions: %s", partitions)
        for partition in partitions:
            if partition.topic == "events":
                partition_assignment.labels(partition=str(partition.partition)).set(0)
            processed_offsets.pop((partition.topic, partition.partition), None)

    consumer.subscribe(["events"], on_assign=on_assign, on_revoke=on_revoke, on_lost=on_lost)
    logging.info("Consumer %s started with delay_ms=%d", worker_id, delay_ms)

    try:
        while running:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error() is not None:
                logging.error("Kafka consume error: %s", message.error())
                continue

            failure = None
            processed = False
            event = None
            for attempt in range(1, 4):
                time.sleep(delay_ms / 1000)
                try:
                    event = json.loads(message.value())
                    if event["payload"].get("poison"):
                        raise ValueError("poison event")
                    processed = True
                    break
                except (ValueError, KeyError, TypeError) as error:
                    processing_failures_total.inc()
                    failure = error
                    logging.warning("Processing failed attempt=%d event=%s: %s", attempt, message.offset(), error)

            if not processed:
                while running:
                    try:
                        send_to_dlt(dlt_producer, message, failure)
                        break
                    except Exception:
                        dlt_errors_total.inc()
                        logging.exception("DLT send failed; retrying")
                        time.sleep(1)
                if not running:
                    break
            else:
                while running:
                    try:
                        write_to_sink(database, event, message, worker_id)
                        break
                    except psycopg2.Error:
                        sink_errors_total.inc()
                        logging.exception("Sink write failed; retrying")
                        database.close()
                        database = connect_to_sink()
                        if database is None:
                            break
                if not running:
                    break

            key = (message.topic(), message.partition())
            processed_offsets[key] = message.offset() + 1
            try:
                consumer.commit(message=message, asynchronous=False)
            except Exception:
                commit_errors_total.inc()
                logging.exception("Offset commit failed; record may be redelivered")
    finally:
        try:
            commit_offsets(consumer.assignment())
        except Exception:
            commit_errors_total.inc()
            logging.exception("Final offset commit failed")
        consumer.close()
        dlt_producer.flush(30)
        database.close()
        logging.info("Consumer stopped")


if __name__ == "__main__":
    main()
