"""
bq_writer.py
------------
BigQuery write helper for the Kafka consumer.
Batches records and writes them to BigQuery efficiently.
"""

import os
from datetime import datetime, timezone
from google.cloud import bigquery
from dotenv import load_dotenv

load_dotenv()

RAW_DATASET = os.environ.get("BQ_RAW_DATASET", "raw_streaming")
RAW_TABLE   = "yellow_trips_stream"


def get_client() -> bigquery.Client:
    return bigquery.Client(project=os.environ["GCP_PROJECT_ID"])


def get_table_ref(client: bigquery.Client) -> str:
    return f"{client.project}.{RAW_DATASET}.{RAW_TABLE}"


def ensure_table_exists(client: bigquery.Client) -> None:
    """Create the raw streaming table if it doesn't exist."""
    table_ref = get_table_ref(client)

    schema = [
        bigquery.SchemaField("vendor_id",          "STRING"),
        bigquery.SchemaField("pickup_datetime",     "TIMESTAMP"),
        bigquery.SchemaField("dropoff_datetime",    "TIMESTAMP"),
        bigquery.SchemaField("passenger_count",     "INTEGER"),
        bigquery.SchemaField("trip_distance",       "NUMERIC"),
        bigquery.SchemaField("pickup_location_id",  "STRING"),
        bigquery.SchemaField("dropoff_location_id", "STRING"),
        bigquery.SchemaField("rate_code",           "STRING"),
        bigquery.SchemaField("store_and_fwd_flag",  "STRING"),
        bigquery.SchemaField("payment_type",        "STRING"),
        bigquery.SchemaField("fare_amount",         "NUMERIC"),
        bigquery.SchemaField("extra",               "NUMERIC"),
        bigquery.SchemaField("mta_tax",             "NUMERIC"),
        bigquery.SchemaField("tip_amount",          "NUMERIC"),
        bigquery.SchemaField("tolls_amount",        "NUMERIC"),
        bigquery.SchemaField("imp_surcharge",       "NUMERIC"),
        bigquery.SchemaField("airport_fee",         "NUMERIC"),
        bigquery.SchemaField("total_amount",        "NUMERIC"),
        bigquery.SchemaField("kafka_ingested_at",   "TIMESTAMP"),
    ]

    table = bigquery.Table(table_ref, schema=schema)
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="pickup_datetime",
    )

    try:
        client.create_table(table)
        print(f"  [bq_writer] Created table {table_ref}")
    except Exception:
        pass  # table already exists


def write_batch(records: list[dict], client: bigquery.Client) -> int:
    """Write a batch of records to BigQuery. Returns number of rows written."""
    if not records:
        return 0

    table_ref = get_table_ref(client)

    # Add ingestion timestamp
    ingested_at = datetime.now(timezone.utc).isoformat()
    for record in records:
        record["kafka_ingested_at"] = ingested_at

    errors = client.insert_rows_json(table_ref, records)

    if errors:
        print(f"  [bq_writer] Errors writing batch: {errors[:3]}")
        return 0

    return len(records)
