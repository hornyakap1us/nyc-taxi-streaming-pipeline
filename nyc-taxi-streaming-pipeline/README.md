# NYC Taxi Streaming Pipeline

Real-time data engineering pipeline simulating a streaming NYC taxi feed using Kafka, BigQuery, dbt, and Airflow.

**Stack:** Confluent Kafka · Google BigQuery · dbt Core · Apache Airflow

---

## Architecture

```
Python Producer (replays 2022 NYC taxi trips)
        ↓
Kafka Topic (Confluent Cloud - nyc-taxi-trips)
        ↓
Python Consumer (batch writes to BigQuery)
        ↓
BigQuery raw_streaming.yellow_trips_stream (Bronze)
        ↓
dbt staging + intermediate models (Silver)
        ↓
dbt snapshots (Type 2 SCD) + mart models (Gold)
        ↓
Airflow DAG (orchestration + scheduling)
```

---

## Project structure

```
nyc-taxi-streaming-pipeline/
├── producer/
│   ├── producer.py         # Reads from BigQuery, publishes to Kafka topic
│   └── config.py           # Kafka connection config
├── consumer/
│   ├── consumer.py         # Reads from Kafka, writes to BigQuery in batches
│   └── bq_writer.py        # BigQuery streaming insert helper
├── dbt_project/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/        # stg_yellow_trips_stream
│   │   ├── intermediate/   # int_trips_enriched
│   │   └── marts/          # fct_trips, dim_pickup_zones
│   ├── snapshots/          # snap_pickup_zones (Type 2 SCD)
│   └── tests/              # Custom singular tests
├── airflow/
│   └── dags/
│       └── taxi_pipeline_dag.py  # Airflow DAG
├── docs/
│   └── lineage.png
├── requirements.txt
└── .env.example
```

---

## Key concepts demonstrated

### Kafka streaming
- **Producer** reads NYC taxi records from BigQuery and publishes them to a Kafka topic one message at a time, simulating real-time ingestion
- **Message key** is set to `pickup_location_id` so trips from the same zone always route to the same partition
- **Consumer** reads messages in configurable batches with manual offset commits — offsets are only committed after a successful BigQuery write, preventing data loss on failure

### dbt transformation layer
- Three layer medallion architecture: Bronze → Silver → Gold
- Staging model cleans, types, deduplicates, and adds `ingestion_lag_seconds` to measure streaming latency
- Intermediate model enriches trips with business logic: `time_of_day`, `day_type`, `payment_method`, `trip_distance_category`, `ingestion_latency_class`
- Incremental fact table partitioned by `pickup_date` and clustered by `time_of_day` and `payment_method`

### Type 2 Slowly Changing Dimensions
The `snap_pickup_zones` snapshot tracks historical changes to NYC taxi zones using dbt's built-in snapshot feature. On each run dbt compares the current zone data to the snapshot table. If a zone name or borough changes:
- The old row is closed with a `dbt_valid_to` timestamp
- A new row is inserted with `dbt_valid_from` set to the current timestamp
- The `is_current` flag identifies the active record

This means the fact table can accurately reflect zone names as they were at the time of each trip.

### Airflow orchestration
The `taxi_pipeline_dag.py` DAG orchestrates the full pipeline on an hourly schedule:

```
start → start_consumer → dbt_run → dbt_snapshot → dbt_test → dbt_docs → end
```

Key Airflow concepts demonstrated:
- `BashOperator` for running Python scripts and dbt commands
- Task dependencies defined with the `>>` operator
- Hourly cron schedule: `0 * * * *`
- `default_args` with retries and retry_delay
- `execution_timeout` per task
- DAG tags for filtering in the Airflow UI

---

## Quickstart

### 1. Prerequisites
- GCP account with BigQuery API enabled
- Confluent Cloud account (free tier)
- Python 3.11+

### 2. Environment setup
```bash
conda create -n taxi-streaming python=3.11 -y
conda activate taxi-streaming
pip install -r requirements.txt
```

### 3. Configure environment variables
```bash
cp .env.example .env
# Fill in GCP and Kafka credentials
```

### 4. Run the producer
```bash
cd producer
python producer.py --month 1 --limit 1000
```

### 5. Run the consumer
```bash
cd consumer
python consumer.py --batch-size 100 --timeout 60
```

### 6. Run dbt
```bash
cd dbt_project
dbt run
dbt snapshot
dbt test
dbt docs generate && dbt docs serve
```

### 7. Airflow DAG
The DAG is located at `airflow/dags/taxi_pipeline_dag.py`. To run locally on Linux or WSL:
```bash
airflow db migrate
airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com
airflow webserver --port 8080
airflow scheduler
```

---

## Data lineage

![dbt lineage graph](docs/lineage.png)

---

## Test results

22/22 tests passing across all layers:
- Source freshness checks on `kafka_ingested_at`
- `not_null` and `unique` tests on all key columns
- `accepted_values` tests on categorical fields
- Custom singular test: `assert_no_negative_fares`
- Streaming-specific test: `ingestion_latency_class` accepted values