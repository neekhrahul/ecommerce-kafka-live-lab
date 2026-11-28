"""eCommerce Streaming producer.

Every POLL_INTERVAL_SECONDS it pulls up to BATCH_SIZE_ORDERS new orders from mystore
(orders.created_at after the watermark in app.etl_watermark), builds one JSON event
per order, sends them to Kafka keyed by order_number with a trace_id header (UUID4),
and moves the watermark forward only after Kafka has acknowledged every message.

Run:
    .venv\\Scripts\\python producer.py
It asks for a run duration in milliseconds; press Enter to run until Ctrl+C.
"""

import time
from datetime import datetime, timezone

import psycopg2
from kafka.errors import KafkaError

from db_connection import (
    fetch_batch,
    get_connection,
    get_watermark,
    load_db_config,
    load_source_sql,
    update_watermark,
)
from event_builder import build_events, event_headers, event_key, event_value, new_trace_id
from kafka_connection import create_producer, ensure_topic, load_kafka_config, send_batch

POLL_INTERVAL_SECONDS = 60
BATCH_SIZE_ORDERS = 5
TOPIC_PARTITIONS = 3
TOPIC_REPLICATION_FACTOR = 1  # must not exceed the number of brokers in your cluster
SOURCE_TABLE = "orders"


def log(message: str) -> None:
    print(f"{datetime.now().isoformat(timespec='seconds')} {message}", flush=True)


def ask_duration_ms() -> int | None:
    """Ask how long to run, in milliseconds. Empty input means run until Ctrl+C."""
    while True:
        answer = input("Run duration in milliseconds (press Enter to run until Ctrl+C): ").strip()
        if answer == "":
            return None
        if answer.isdigit() and int(answer) > 0:
            return int(answer)
        print("Please enter a whole number greater than 0, or press Enter.")


def run_poll(conn, producer, topic: str, source_sql: str) -> int:
    """One poll: pull a batch, send it, then move the watermark. Returns orders sent."""
    last_watermark = get_watermark(conn, SOURCE_TABLE)
    window_end = datetime.now(timezone.utc)

    rows = fetch_batch(conn, source_sql, last_watermark, window_end, BATCH_SIZE_ORDERS)
    if not rows:
        log(f"[poll] No new orders after {last_watermark.isoformat()}")
        return 0

    events = build_events(rows)
    trace_ids = [new_trace_id() for _ in events]
    messages = [
        (event_key(event), event_value(event), event_headers(trace_id))
        for event, trace_id in zip(events, trace_ids)
    ]
    log(f"[poll] Pulled {len(events)} orders ({len(rows)} line rows); sending to '{topic}'")

    results = send_batch(producer, topic, messages)
    for event, trace_id, result in zip(events, trace_ids, results):
        log(f"[kafka] {event['order_number']} trace_id={trace_id} "
            f"-> partition {result.partition}, offset {result.offset}")

    new_watermark = max(event["created_at"] for event in events)
    update_watermark(conn, SOURCE_TABLE, new_watermark, len(events))
    log(f"[poll] Watermark moved to {new_watermark.isoformat()} ({len(events)} orders)")
    return len(events)


def main() -> None:
    duration_ms = ask_duration_ms()
    db_config = load_db_config()
    kafka_config = load_kafka_config()
    source_sql = load_source_sql()
    topic = kafka_config["topic"]

    conn = None
    producer = None
    total_sent = 0
    try:
        producer = create_producer(kafka_config)
        ensure_topic(kafka_config, TOPIC_PARTITIONS, TOPIC_REPLICATION_FACTOR)

        deadline = None if duration_ms is None else time.monotonic() + duration_ms / 1000
        if deadline is None:
            log(f"[main] Polling every {POLL_INTERVAL_SECONDS}s until Ctrl+C")
        else:
            log(f"[main] Polling every {POLL_INTERVAL_SECONDS}s for {duration_ms} ms (or until Ctrl+C)")

        while True:
            poll_started = time.monotonic()
            try:
                if conn is None or conn.closed:
                    conn = get_connection(db_config)
                total_sent += run_poll(conn, producer, topic, source_sql)
            except KafkaError as error:
                log(f"[kafka] Send failed: {error!r}. Watermark not moved; this batch is retried next poll.")
            except psycopg2.Error as error:
                log(f"[db] Database error: {error!r}. Reconnecting next poll.")
                if conn is not None:
                    conn.close()
                conn = None

            next_poll = poll_started + POLL_INTERVAL_SECONDS
            wake_at = next_poll if deadline is None else min(next_poll, deadline)
            pause = wake_at - time.monotonic()
            if pause > 0:
                time.sleep(pause)
            if deadline is not None and time.monotonic() >= deadline:
                log("[main] Run duration reached")
                break
    except KeyboardInterrupt:
        log("[main] Ctrl+C received, stopping")
    finally:
        if producer is not None:
            producer.close(timeout=10)
        if conn is not None:
            conn.close()
        log(f"[main] Stopped. Orders sent in this run: {total_sent}")


if __name__ == "__main__":
    main()
