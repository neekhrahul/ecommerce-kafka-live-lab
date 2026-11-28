"""Kafka access for the consumer: settings, consumer creation, and rewinding after a failure.

Reads its settings from the consumer's .env file:
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_MECHANISM,
    KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD, KAFKA_TOPIC, KAFKA_GROUP_ID,
    CONSUMER_BATCH_SIZE

Library: kafka-python-ng. Offsets are committed by consumer.py after the database
commit (auto-commit is off). A new group starts from the earliest offset.
"""

import os
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaConsumer

ENV_FILE = Path(__file__).resolve().parent / ".env"

REQUIRED_KAFKA_VARS = (
    "KAFKA_BOOTSTRAP_SERVERS",
    "KAFKA_SECURITY_PROTOCOL",
    "KAFKA_SASL_MECHANISM",
    "KAFKA_SASL_USERNAME",
    "KAFKA_SASL_PASSWORD",
    "KAFKA_TOPIC",
    "KAFKA_GROUP_ID",
    "CONSUMER_BATCH_SIZE",
)


def load_kafka_config() -> dict:
    """Load the Kafka settings from .env and check that none are missing."""
    load_dotenv(ENV_FILE)
    missing = [name for name in REQUIRED_KAFKA_VARS if not os.getenv(name)]
    if missing:
        raise ValueError(f"Missing Kafka settings in {ENV_FILE}: {', '.join(missing)}")

    batch_size = os.environ["CONSUMER_BATCH_SIZE"].strip()
    if not batch_size.isdigit() or int(batch_size) < 1:
        raise ValueError(f"CONSUMER_BATCH_SIZE must be a whole number of at least 1, got '{batch_size}'")

    return {
        "bootstrap_servers": [s.strip() for s in os.environ["KAFKA_BOOTSTRAP_SERVERS"].split(",") if s.strip()],
        "security_protocol": os.environ["KAFKA_SECURITY_PROTOCOL"],
        "sasl_mechanism": os.environ["KAFKA_SASL_MECHANISM"],
        "sasl_plain_username": os.environ["KAFKA_SASL_USERNAME"],
        "sasl_plain_password": os.environ["KAFKA_SASL_PASSWORD"],
        "topic": os.environ["KAFKA_TOPIC"],
        "group_id": os.environ["KAFKA_GROUP_ID"],
        "batch_size": int(batch_size),
    }


def create_consumer(config: dict, client_id: str | None = None) -> KafkaConsumer:
    """Create a consumer in the configured group and subscribe it to the topic.

    - auto_offset_reset="earliest": a new group reads the topic from the beginning.
    - enable_auto_commit=False: offsets are committed only after the database commit.
    - max_poll_records = CONSUMER_BATCH_SIZE: the most messages one poll returns.
    Keys and values are left as bytes; row_builder.py decodes them.
    """
    settings = {
        "bootstrap_servers": config["bootstrap_servers"],
        "security_protocol": config["security_protocol"],
        "sasl_mechanism": config["sasl_mechanism"],
        "sasl_plain_username": config["sasl_plain_username"],
        "sasl_plain_password": config["sasl_plain_password"],
        "group_id": config["group_id"],
        "auto_offset_reset": "earliest",
        "enable_auto_commit": False,
        "max_poll_records": config["batch_size"],
    }
    if client_id:
        settings["client_id"] = client_id

    consumer = KafkaConsumer(**settings)
    consumer.subscribe([config["topic"]])
    return consumer


def rewind_to_committed(consumer: KafkaConsumer) -> None:
    """Move every assigned partition back to its last committed offset.

    Used when a batch could not be written to the database, so the next poll
    returns the same messages again. A partition with no committed offset yet
    goes back to the beginning (same as auto_offset_reset="earliest").
    """
    for partition in consumer.assignment():
        committed = consumer.committed(partition)
        if committed is None:
            consumer.seek_to_beginning(partition)
        else:
            consumer.seek(partition, committed)
