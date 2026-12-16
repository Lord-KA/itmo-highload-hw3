import json
import os
import sys
import time
import uuid
from datetime import datetime

import psycopg2
from confluent_kafka import Consumer, TopicPartition


BROKERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka-1:19092,kafka-2:19092,kafka-3:19092",
)
GROUP = "events-processor"


def new_consumer(group):
    return Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })


def partitions_for(consumer, topic):
    metadata = consumer.list_topics(topic=topic, timeout=15)
    topic_metadata = metadata.topics.get(topic)
    if topic_metadata is None or topic_metadata.error is not None:
        raise RuntimeError(f"Cannot read metadata for {topic}: {topic_metadata}")
    return [TopicPartition(topic, number) for number in sorted(topic_metadata.partitions)]


def watermarks(consumer, topic):
    result = {}
    for partition in partitions_for(consumer, topic):
        low, high = consumer.get_watermark_offsets(partition, timeout=15, cached=False)
        result[partition.partition] = (low, high)
    return result


def group_lag(consumer):
    partitions = partitions_for(consumer, "events")
    committed = consumer.committed(partitions, timeout=15)
    lag = 0
    for partition, position in zip(partitions, committed):
        low, high = consumer.get_watermark_offsets(partition, timeout=15, cached=False)
        offset = position.offset if position.offset >= 0 else low
        lag += max(0, high - max(low, offset))
    return lag


def read_dlt(consumer):
    bounds = watermarks(consumer, "events.dlt")
    pending = {part: high for part, (low, high) in bounds.items() if low < high}
    events = {}
    duplicate_copies = 0
    anomalies = []
    if not pending:
        return events, duplicate_copies, anomalies, bounds

    consumer.assign([
        TopicPartition("events.dlt", part, low)
        for part, (low, high) in bounds.items() if low < high
    ])
    deadline = time.monotonic() + 60
    try:
        while pending:
            message = consumer.poll(1.0)
            if message is None:
                if time.monotonic() > deadline:
                    raise RuntimeError("Timed out reading the DLT snapshot")
                continue
            if message.error() is not None:
                raise RuntimeError(f"DLT read failed: {message.error()}")
            part = message.partition()
            if part not in pending:
                continue
            if message.offset() >= pending[part]:
                del pending[part]
                continue
            deadline = time.monotonic() + 60
            try:
                event = json.loads(message.value())
                event_id = str(uuid.UUID(event["event_id"]))
                user_id = event["user_id"]
                seq = event["seq"]
                if not isinstance(user_id, str) or not user_id or type(seq) is not int or seq < 1:
                    raise ValueError("invalid user_id or seq")
                headers = dict(message.headers() or [])
                if (headers.get("original_topic") != b"events"
                        or headers.get("error_reason") in (None, b"")
                        or headers.get("original_partition") is None
                        or headers.get("original_offset") is None):
                    raise ValueError("missing or invalid DLT headers")
            except (ValueError, KeyError, TypeError, json.JSONDecodeError) as error:
                anomalies.append(f"DLT[{part}]@{message.offset()}: {error}")
            else:
                previous = events.get(event_id)
                if previous is not None:
                    duplicate_copies += 1
                    if previous != (user_id, seq):
                        anomalies.append(f"DLT event_id={event_id} has conflicting user_id or seq")
                else:
                    events[event_id] = (user_id, seq)
            if message.offset() + 1 >= pending[part]:
                del pending[part]
    finally:
        consumer.unassign()
    return events, duplicate_copies, anomalies, bounds


class UserState:
    def __init__(self, max_seq):
        self.max_seq = max_seq
        self.seen = bytearray(max_seq + 1)
        self.tree = [0] * (max_seq + 1)
        self.sink_count = 0
        self.dlt_count = 0
        self.inversions = 0
        self.repeated_seq = 0

    def add_seq(self, seq):
        if self.seen[seq]:
            self.repeated_seq += 1
        else:
            self.seen[seq] = 1

    def add_sink(self, seq):
        smaller_or_equal = 0
        position = seq
        while position:
            smaller_or_equal += self.tree[position]
            position -= position & -position
        self.inversions += self.sink_count - smaller_or_equal
        position = seq
        while position <= self.max_seq:
            self.tree[position] += 1
            position += position & -position
        self.sink_count += 1
        self.add_seq(seq)

    def missing_summary(self):
        count = 0
        examples = []
        for seq in range(1, self.max_seq + 1):
            if not self.seen[seq]:
                count += 1
                if len(examples) < 10:
                    examples.append(seq)
        return count, examples


def inspect_sink(database, dlt_events):
    with database.cursor() as cursor:
        cursor.execute("SELECT user_id, max(seq) FROM processed_events GROUP BY user_id")
        maximums = dict(cursor.fetchall())
        cursor.execute("SELECT value FROM metrics WHERE name = 'duplicates_dropped'")
        row = cursor.fetchone()
        duplicates_dropped = row[0] if row else 0

    for user_id, seq in dlt_events.values():
        maximums[user_id] = max(maximums.get(user_id, 0), seq)
    users = {user_id: UserState(max_seq) for user_id, max_seq in maximums.items()}
    for user_id, seq in dlt_events.values():
        users[user_id].dlt_count += 1
        users[user_id].add_seq(seq)

    anomalies = []
    cursor = database.cursor(name="verify_sink_rows")
    cursor.itersize = 10000
    cursor.execute("SELECT id, event_id, user_id, seq FROM processed_events ORDER BY id")
    try:
        for row_id, event_id, user_id, seq in cursor:
            if user_id not in users or not isinstance(seq, int) or seq < 1 or seq > users[user_id].max_seq:
                anomalies.append(f"Sink id={row_id}: invalid user_id or seq")
                continue
            if str(event_id) in dlt_events:
                anomalies.append(f"Sink id={row_id}: event_id also exists in DLT")
            users[user_id].add_sink(seq)
    finally:
        cursor.close()
    return users, duplicates_dropped, anomalies


def print_report(users, duplicates_dropped, duplicate_dlt_copies, anomalies, lag_before, lag_after, source_changed, dlt_changed):
    complete = lag_before == 0 and lag_after == 0 and not source_changed and not dlt_changed
    total_gaps = 0
    total_inversions = 0
    total_repeated_seq = 0
    for user_id in sorted(users):
        user = users[user_id]
        gap_count, examples = user.missing_summary()
        total_gaps += gap_count
        total_inversions += user.inversions
        total_repeated_seq += user.repeated_seq
        label = "missing" if complete else "unconfirmed_gaps"
        preview = ",".join(str(seq) for seq in examples) or "none"
        if gap_count > 10:
            preview += ",..."
        print(f"user={user_id} sink={user.sink_count} dlt={user.dlt_count} {label}={gap_count} [{preview}] order_violations={user.inversions} repeated_seq={user.repeated_seq}")
    print(f"duplicates_dropped={duplicates_dropped} duplicate_dlt_copies={duplicate_dlt_copies}")
    print(f"total_users={len(users)} total_gaps={total_gaps} total_order_violations={total_inversions} total_repeated_seq={total_repeated_seq}")
    print(f"lag_before={lag_before} lag_after={lag_after} source_changed={source_changed} dlt_changed={dlt_changed}")
    for anomaly in anomalies[:20]:
        print(f"anomaly: {anomaly}")
    if len(anomalies) > 20:
        print(f"anomaly: {len(anomalies) - 20} more")
    if not complete:
        print("status=INCOMPLETE: stop producers and wait for consumer lag to reach zero")
        return 2
    if total_gaps or total_inversions or total_repeated_seq or anomalies:
        print("status=FAIL")
        return 1
    print("status=PASS")
    return 0


def main():
    login = os.getenv("GITHUB_LOGIN", "")
    print(f"{login or 'UNKNOWN_GITHUB_LOGIN'} {datetime.now().astimezone().isoformat()}", flush=True)
    if not login:
        print("GITHUB_LOGIN is required", file=sys.stderr)
        return 2

    metadata = new_consumer(GROUP)
    reader = new_consumer(f"verify-read-{uuid.uuid4()}")
    try:
        source_before = watermarks(metadata, "events")
        lag_before = group_lag(metadata)
        dlt_events, duplicate_dlt_copies, dlt_anomalies, dlt_bounds = read_dlt(reader)
        database = psycopg2.connect(os.environ["DATABASE_URL"])
        try:
            database.set_session(readonly=True, isolation_level="REPEATABLE READ")
            users, duplicates_dropped, sink_anomalies = inspect_sink(database, dlt_events)
        finally:
            database.close()
        lag_after = group_lag(metadata)
        source_changed = watermarks(metadata, "events") != source_before
        dlt_changed = watermarks(metadata, "events.dlt") != dlt_bounds
        return print_report(users, duplicates_dropped, duplicate_dlt_copies,
                            dlt_anomalies + sink_anomalies, lag_before, lag_after,
                            source_changed, dlt_changed)
    finally:
        reader.close()
        metadata.close()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(f"status=ERROR: {error}", file=sys.stderr)
        sys.exit(2)
