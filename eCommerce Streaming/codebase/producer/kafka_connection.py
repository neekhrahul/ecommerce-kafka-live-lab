"""Kafka access for the producer: client settings, topic creation, and batch send.

Reads its settings from the producer's .env file:
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_MECHANISM,
    KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD, KAFKA_TOPIC

Library: kafka-python-ng. Uses its producer defaults for delivery:
acks=1 (leader confirms) and retries=0, so a failed send fails the batch and the
batch is retried on the next poll (the watermark only moves after every ack).
"""

import os
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

ENV_FILE = Path(__file__).resolve().parent / ".env"

REQUIRED_KAFKA_VARS = (
    "KAFKA_BOOTSTRAP_SERVERS",
    "KAFKA_SECURITY_PROTOCOL",
    "KAFKA_SASL_MECHANISM",
    "KAFKA_SASL_USERNAME",
    "KAFKA_SASL_PASSWORD",
    "KAFKA_TOPIC",
)


def load_kafka_config() -> dict:
    """Load the Kafka settings from .env and check that none are missing."""
    load_dotenv(ENV_FILE)
    missing = [name for name in REQUIRED_KAFKA_VARS if not os.getenv(name)]
    if missing:
        raise ValueError(f"Missing Kafka settings in {ENV_FILE}: {', '.join(missing)}")

    return {
        "bootstrap_servers": [s.strip() for s in os.environ["KAFKA_BOOTSTRAP_SERVERS"].split(",") if s.strip()],
        "security_protocol": os.environ["KAFKA_SECURITY_PROTOCOL"],
        "sasl_mechanism": os.environ["KAFKA_SASL_MECHANISM"],
        "sasl_plain_username": os.environ["KAFKA_SASL_USERNAME"],
        "sasl_plain_password": os.environ["KAFKA_SASL_PASSWORD"],
        "topic": os.environ["KAFKA_TOPIC"],
    }


def _client_settings(config: dict) -> dict:
    """Connection settings shared by the producer and the admin client."""
    return {
        "bootstrap_servers": config["bootstrap_servers"],
        "security_protocol": config["security_protocol"],
        "sasl_mechanism": config["sasl_mechanism"],
        "sasl_plain_username": config["sasl_plain_username"],
        "sasl_plain_password": config["sasl_plain_password"],
    }


def create_producer(config: dict) -> KafkaProducer:
    """Create the Kafka producer. Keys and values are sent as bytes."""
    return KafkaProducer(**_client_settings(config))


def ensure_topic(config: dict, num_partitions: int, replication_factor: int) -> None:
    """Create the topic if it doesn't exist.

    kafka-python-ng needs an explicit replication factor (it can't use the broker default).
    An existing topic is left as it is.
    """
    topic = config["topic"]
    admin = KafkaAdminClient(**_client_settings(config))
    try:
        if topic in admin.list_topics():
            partitions = len(admin.describe_topics([topic])[0]["partitions"])
            print(f"[kafka] Topic '{topic}' already exists ({partitions} partitions)")
            return
        try:
            new_topic = NewTopic(name=topic, num_partitions=num_partitions, replication_factor=replication_factor)
            admin.create_topics([new_topic])
            print(f"[kafka] Created topic '{topic}' with {num_partitions} partitions, "
                  f"replication factor {replication_factor}")
        except TopicAlreadyExistsError:
            print(f"[kafka] Topic '{topic}' was created by someone else just now; using it")
    finally:
        admin.close()


def send_batch(producer: KafkaProducer, topic: str, messages: list[tuple[bytes, bytes, list]]) -> list:
    """Send (key, value, headers) messages and wait until Kafka has acknowledged every one.

    headers is a list of (name: str, value: bytes) pairs.
    Raises a KafkaError if any message could not be delivered.
    Returns the RecordMetadata (partition, offset) of each message, in order.
    """
    futures = [
        producer.send(topic, key=key, value=value, headers=headers)
        for key, value, headers in messages
    ]
    producer.flush()
    return [future.get() for future in futures]
