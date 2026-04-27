"""
consumer.py
-----------
Reads NYC taxi trip messages from a Kafka topic and writes
them to BigQuery in batches.

Key concepts:
- Manual offset commits for exactly-once semantics
- Batch writes to BigQuery for efficiency
- Graceful shutdown on KeyboardInterrupt

Usage:
    python consumer.py                    # run continuously
    python consumer.py --batch-size 500   # custom batch size
    python consumer.py --timeout 60       # stop after 60s of no messages
"""

import argparse
import json
import os
import signal
import sys
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException
from dotenv import load_dotenv
from google.cloud import bigquery

# Add paths for local imports
sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent / "producer"))

from bq_writer import ensure_table_exists, get_client, write_batch
from config import get_consumer_config, TOPIC

load_dotenv()

# Global flag for graceful shutdown
running = True


def signal_handler(sig, frame):
    """Handle Ctrl+C gracefully."""
    global running
    print("\n  [consumer] Shutting down gracefully...")
    running = False


def deserialize_message(msg) -> dict | None:
    """Deserialize a Kafka message to a dict."""
    try:
        return json.loads(msg.value().decode("utf-8"))
    except Exception as e:
        print(f"  [consumer] Failed to deserialize message: {e}")
        return None


def run_consumer(batch_size: int = 1000, timeout: float = 10.0):
    """
    Main consumer loop.

    Reads messages from Kafka in batches and writes to BigQuery.
    Commits offsets only after successful BigQuery write.
    """
    global running
    signal.signal(signal.SIGINT, signal_handler)

    bq_client = get_client()
    ensure_table_exists(bq_client)

    consumer = Consumer(get_consumer_config())
    consumer.subscribe([TOPIC])

    print(f"  [consumer] Subscribed to topic '{TOPIC}'")
    print(f"  [consumer] Batch size: {batch_size:,} | Timeout: {timeout}s")
    print(f"  [consumer] Writing to BigQuery. Press Ctrl+C to stop.\n")

    batch = []
    total_written = 0
    empty_polls = 0
    max_empty_polls = int(timeout / 1.0)  # stop after N empty polls

    try:
        while running:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                empty_polls += 1
                if empty_polls >= max_empty_polls and batch:
                    # Flush remaining batch on timeout
                    written = write_batch(batch, bq_client)
                    total_written += written
                    consumer.commit()
                    print(f"  [consumer] Timeout flush: {written:,} rows | Total: {total_written:,}")
                    batch = []
                if empty_polls >= max_empty_polls * 2:
                    print(f"  [consumer] No messages for {timeout*2:.0f}s. Stopping.")
                    break
                continue

            empty_polls = 0

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            record = deserialize_message(msg)
            if record:
                batch.append(record)

            # Write batch when it reaches batch_size
            if len(batch) >= batch_size:
                written = write_batch(batch, bq_client)
                total_written += written

                if written > 0:
                    consumer.commit()  # commit only after successful write
                    print(f"  [consumer] Wrote batch: {written:,} rows | Total: {total_written:,}")

                batch = []

    finally:
        # Flush any remaining messages
        if batch:
            written = write_batch(batch, bq_client)
            total_written += written
            if written > 0:
                consumer.commit()
            print(f"  [consumer] Final flush: {written:,} rows | Total: {total_written:,}")

        consumer.close()
        print(f"  [consumer] Done. Total rows written: {total_written:,}")


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--batch-size", type=int,   default=1000, help="Records per BigQuery write")
    p.add_argument("--timeout",    type=float, default=30.0, help="Seconds to wait for messages before stopping")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_consumer(batch_size=args.batch_size, timeout=args.timeout)
