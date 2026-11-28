"""eCommerce Streaming consumer.

Reads order events from the Kafka topic (KAFKA_TOPIC) as a member of the consumer
group KAFKA_GROUP_ID, turns each event into one row per line item, and writes the
rows to reporting.daily_orders in mystore_reporting.

Each poll returns up to CONSUMER_BATCH_SIZE messages. The poll batch is written in
one database transaction; Kafka offsets are committed only after that commit, so a
failure means the same messages are read again. UNIQUE (order_id, order_detail_id)
makes the re-read safe: lines already in the table are skipped.

Run one copy per terminal (the topic has 3 partitions, so 3 copies):
    .venv\\Scripts\\python.exe consumer.py [--duration-ms 60000] [--name c1]
Both arguments are optional. Without --duration-ms it runs until Ctrl+C.
"""

import argparse
import sys
import time
from datetime import datetime

import psycopg2
from kafka.errors import CommitFailedError

from db_connection import get_connection, insert_rows, load_db_config
from kafka_connection import create_consumer, load_kafka_config, rewind_to_committed
from row_builder import TABLE_COLUMNS, InvalidMessage, build_rows, message_position

POLL_TIMEOUT_MS = 1000
RETRY_PAUSE_SECONDS = 5

_consumer_name = None


def log(message: str) -> None:
    prefix = f" [{_consumer_name}]" if _consumer_name else ""
    print(f"{datetime.now().isoformat(timespec='seconds')}{prefix} {message}", flush=True)


def _positive_int(text: str) -> int:
    if not text.isdigit() or int(text) < 1:
        raise argparse.ArgumentTypeError("must be a whole number greater than 0")
    return int(text)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consume order events and write them to reporting.daily_orders.")
    parser.add_argument("--duration-ms", type=_positive_int, default=None,
                        help="how long to run, in milliseconds (default: until Ctrl+C)")
    parser.add_argument("--name", default=None,
                        help="label for this consumer's log lines, also sent to Kafka as client_id (e.g. c1)")
    return parser.parse_args()


def _first_line(error: Exception) -> str:
    text = str(error).strip()
    return text.splitlines()[0] if text else type(error).__name__


def _offset_ranges(messages) -> str:
    """e.g. 'p0:12-16 p2:40-44' for a log line."""
    ranges = {}
    for message in messages:
        low, high = ranges.get(message.partition, (message.offset, message.offset))
        ranges[message.partition] = (min(low, message.offset), max(high, message.offset))
    return " ".join(f"p{p}:{low}-{high}" for p, (low, high) in sorted(ranges.items()))


def build_batch(messages) -> tuple[list, int]:
    """Rows for every message in the poll. Invalid messages are logged and skipped."""
    built, invalid = [], 0
    for message in messages:
        try:
            built.append((message, build_rows(message)))
        except InvalidMessage as error:
            invalid += 1
            log(f"[skip] {message_position(message)}: {error}")
    return built, invalid


def _insert_datetime() -> datetime:
    """Timestamp for insert_datetime, taken when the INSERT is built (timezone-aware)."""
    return datetime.now().astimezone()


def write_batch(conn, schema: str, built: list) -> tuple[int, int, int]:
    """Write the batch in one transaction.

    Returns (rows inserted, messages rejected, rows in the rejected messages).

    If the database rejects a row (e.g. a value too long for its column), the batch
    is rolled back and written again one message per transaction, so only the
    message with the bad row is skipped. Connection errors and other database errors
    are raised to the caller.
    """
    rows = [row for _, message_rows in built for row in message_rows]
    try:
        inserted = insert_rows(conn, schema, TABLE_COLUMNS, rows, _insert_datetime())
        conn.commit()
        return inserted, 0, 0
    except (psycopg2.DataError, psycopg2.IntegrityError) as error:
        conn.rollback()
        log(f"[db] Batch rejected ({_first_line(error)}); retrying one message at a time")

    inserted, rejected, rejected_rows = 0, 0, 0
    for message, message_rows in built:
        try:
            inserted += insert_rows(conn, schema, TABLE_COLUMNS, message_rows, _insert_datetime())
            conn.commit()
        except (psycopg2.DataError, psycopg2.IntegrityError) as error:
            conn.rollback()
            rejected += 1
            rejected_rows += len(message_rows)
            log(f"[skip] {message_position(message)}: database rejected the row: {_first_line(error)}")
    return inserted, rejected, rejected_rows


def _close_quietly(conn) -> None:
    if conn is not None and not conn.closed:
        try:
            conn.close()
        except psycopg2.Error:
            pass


def main() -> int:
    global _consumer_name
    args = parse_args()
    _consumer_name = args.name

    db_config = load_db_config()
    kafka_config = load_kafka_config()
    schema = db_config["schema"]

    consumer = None
    conn = None
    exit_code = 0
    totals = {"messages": 0, "inserted": 0, "duplicates": 0, "skipped": 0}
    try:
        consumer = create_consumer(kafka_config, client_id=args.name)
        deadline = None if args.duration_ms is None else time.monotonic() + args.duration_ms / 1000
        log(f"[main] Group '{kafka_config['group_id']}' reading '{kafka_config['topic']}' "
            f"(up to {kafka_config['batch_size']} messages per poll) into {schema}.daily_orders, "
            + ("until Ctrl+C" if deadline is None else f"for {args.duration_ms} ms (or until Ctrl+C)"))

        while True:
            timeout_ms = POLL_TIMEOUT_MS
            if deadline is not None:
                remaining_ms = int((deadline - time.monotonic()) * 1000)
                if remaining_ms <= 0:
                    log("[main] Run duration reached")
                    break
                timeout_ms = min(timeout_ms, remaining_ms)

            records = consumer.poll(timeout_ms=timeout_ms)
            messages = [message for partition_messages in records.values() for message in partition_messages]
            if not messages:
                continue

            built, invalid = build_batch(messages)
            row_count = sum(len(message_rows) for _, message_rows in built)
            inserted, rejected, rejected_rows = 0, 0, 0
            if built:
                try:
                    if conn is None or conn.closed:
                        conn = get_connection(db_config)
                    inserted, rejected, rejected_rows = write_batch(conn, schema, built)
                except (psycopg2.OperationalError, psycopg2.InterfaceError) as error:
                    log(f"[db] Connection problem: {_first_line(error)}. Batch not written; "
                        f"going back to the last committed offsets and retrying in {RETRY_PAUSE_SECONDS}s")
                    _close_quietly(conn)
                    conn = None
                    rewind_to_committed(consumer)
                    pause = RETRY_PAUSE_SECONDS if deadline is None else max(0.0, min(RETRY_PAUSE_SECONDS, deadline - time.monotonic()))
                    time.sleep(pause)
                    continue

            try:
                consumer.commit()
            except CommitFailedError as error:
                log(f"[kafka] Offset commit failed ({_first_line(error)}). The rows are written; these messages "
                    "will be read again and their rows skipped as duplicates.")

            duplicates = row_count - rejected_rows - inserted
            skipped = invalid + rejected
            totals["messages"] += len(messages)
            totals["inserted"] += inserted
            totals["duplicates"] += duplicates
            totals["skipped"] += skipped
            log(f"[batch] {len(messages)} messages ({_offset_ranges(messages)}) -> {row_count} rows: "
                f"{inserted} inserted, {duplicates} already present, {skipped} messages skipped")
    except KeyboardInterrupt:
        log("[main] Ctrl+C received, stopping")
    except psycopg2.Error as error:
        log(f"[db] Database error: {_first_line(error)}. Stopping; offsets for this batch were not committed, "
            "so it will be read again on the next run.")
        exit_code = 1
    finally:
        _close_quietly(conn)
        if consumer is not None:
            consumer.close()
        log(f"[main] Stopped. Messages read: {totals['messages']}, rows inserted: {totals['inserted']}, "
            f"rows already present: {totals['duplicates']}, messages skipped: {totals['skipped']}")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
