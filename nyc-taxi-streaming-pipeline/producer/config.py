"""
config.py
---------
Confluent Kafka connection configuration.
Reads credentials from environment variables.
"""

import os
from dotenv import load_dotenv

load_dotenv()


def get_producer_config() -> dict:
    """Return Confluent Kafka producer configuration."""
    return {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
        # Reliability settings
        "acks": "all",                  # wait for all replicas to confirm
        "retries": 3,                   # retry on transient failures
        "retry.backoff.ms": 1000,       # wait 1s between retries
        "linger.ms": 10,                # batch messages for 10ms before sending
        "batch.size": 16384,            # batch size in bytes
    }


def get_consumer_config(group_id: str = "nyc-taxi-consumer") -> dict:
    """Return Confluent Kafka consumer configuration."""
    return {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
        "group.id": group_id,
        "auto.offset.reset": "earliest",    # start from beginning if no offset
        "enable.auto.commit": False,         # manual commit for exactly-once
        "max.poll.interval.ms": 300000,      # 5 min max between polls
    }


TOPIC = os.environ.get("KAFKA_TOPIC", "nyc-taxi-trips")
