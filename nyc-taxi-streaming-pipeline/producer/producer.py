"""
producer.py
-----------
Reads NYC taxi trip records from BigQuery and publishes them
to a Kafka topic one by one, simulating a real-time stream.

The producer replays historical 2022 records with a configurable
delay between messages to simulate real-time ingestion.

Usage:
    python producer.py                          # stream all months
    python producer.py --month 1                # stream January 2022 only
    python producer.py --month 1 --delay 0.1   # faster replay (0.1s between messages)
    python producer.py --limit 1000            # only send 1000 messages (for testing)
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv
from google.cloud import bigquery

# Add parent directory to path for config import
sys.path.insert(0, str(Path(__file__).parent))
from config import get_producer_config, TOPIC

load_dotenv()

SOURCE_TABLE = "bigquery-public-data.new_york_taxi_trips.tlc_yellow_trips_2022"


def serialize_record(record: dict) -> bytes:
    """Serialize a trip record to JSON bytes for Kafka."""
    from datetime import datetime, date
    serializable = {}
    for key, value in record.items():
        if isinstance(value, (datetime, date)):
            serializable[key] = value.isoformat()
        elif value is None:
            serializable[key] = None
        elif isinstance(value, (int, float, bool)):
            serializable[key] = value
        else:
            serializable[key] = str(value)
    return json.dumps(serializable).encode("utf-8")


def delivery_report(err, msg):
    """Called by Kafka producer after each message is delivered."""
    if err is not None:
        print(f"  [producer] Delivery failed: {err}")


def fetch_trips(month: int, limit: int | None = None) -> list[dict]:
    """Fetch trips from BigQuery for a given month."""
    client = bigquery.Client(project=os.environ["GCP_PROJECT_ID"])

    limit_clause = f"LIMIT {limit}" if limit else ""

    sql = f"""
        SELECT
            vendor_id,
            pickup_datetime,
            dropoff_datetime,
            passenger_count,
            trip_distance,
            pickup_location_id,
            dropoff_location_id,
            rate_code,
            store_and_fwd_flag,
            payment_type,
            fare_amount,
            extra,
            mta_tax,
            tip_amount,
            tolls_amount,
            imp_surcharge,
            airport_fee,
            total_amount
        FROM `{SOURCE_TABLE}`
        WHERE data_file_year = 2022
          AND data_file_month = {month}
          AND pickup_datetime >= '2022-01-01'
          AND pickup_datetime <  '2023-01-01'
        ORDER BY pickup_datetime
        {limit_clause}
    """

    print(f"  [producer] Fetching month {month} from BigQuery...")
    job = client.query(sql)
    rows = [dict(row) for row in job.result()]
    print(f"  [producer] Fetched {len(rows):,} records")
    return rows


def stream_trips(month: int, delay: float = 0.05, limit: int | None = None):
    """Stream trips to Kafka topic."""
    producer = Producer(get_producer_config())
    trips = fetch_trips(month, limit)

    print(f"  [producer] Starting stream to topic '{TOPIC}'...")
    sent = 0

    for trip in trips:
        # Use pickup_location_id as the Kafka message key
        # This ensures trips from the same zone go to the same partition
        key = str(trip.get("pickup_location_id", "unknown")).encode("utf-8")
        value = serialize_record(trip)

        producer.produce(
            topic=TOPIC,
            key=key,
            value=value,
            callback=delivery_report,
        )

        sent += 1

        # Poll to trigger delivery callbacks
        producer.poll(0)

        # Progress update every 10,000 messages
        if sent % 10000 == 0:
            print(f"  [producer] Sent {sent:,} messages...")

        # Simulate real-time delay
        if delay > 0:
            time.sleep(delay)

    # Flush remaining messages
    producer.flush()
    print(f"  [producer] Done. Total messages sent: {sent:,}")


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--month",  type=int, default=1,    help="Month to stream (1-6)")
    p.add_argument("--delay",  type=float, default=0.0, help="Delay between messages in seconds")
    p.add_argument("--limit",  type=int, default=None,  help="Max records to send (for testing)")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    stream_trips(month=args.month, delay=args.delay, limit=args.limit)
