# NYC Taxi Streaming Pipeline

Real-time data engineering pipeline simulating a streaming NYC taxi feed using Kafka, BigQuery, dbt, and Airflow.

**Stack:** Confluent Kafka · Google BigQuery · dbt Core · Apache Airflow (Astronomer)

---

## Architecture

```
Python Producer (replay 2022 trips)
        ↓
Kafka Topic (Confluent Cloud)
        ↓
Python Consumer (batch writes to BigQuery)
        ↓
BigQuery raw.yellow_trips_stream (Bronze)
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
│   ├── producer.py         # Reads CSV, publishes to Kafka topic
│   └── config.py           # Kafka connection config
├── consumer/
│   ├── consumer.py         # Reads from Kafka, writes to BigQuery
│   └── bq_writer.py        # BigQuery write helper
├── dbt_project/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/        # stg_* models
│   │   ├── intermediate/   # int_* models
│   │   └── marts/          # fct_* and dim_* models
│   ├── snapshots/          # Type 2 SCD snapshots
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

- **Kafka producer/consumer** pattern for real-time data ingestion
- **Confluent Cloud** free tier as managed Kafka
- **Type 2 Slowly Changing Dimensions** using dbt snapshots
- **Apache Airflow** DAG orchestration with task dependencies
- **Medallion architecture** Bronze → Silver → Gold
- **BigQuery** streaming inserts and partitioned tables

---

## Quickstart

### 1. Prerequisites
- GCP account with BigQuery API enabled
- Confluent Cloud account (free tier)
- Astronomer account (free tier)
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
# Fill in your values
```

### 4. Run the producer
```bash
cd producer
python producer.py
```

### 5. Run the consumer
```bash
cd consumer
python consumer.py
```

### 6. Run dbt
```bash
cd dbt_project
dbt run
dbt snapshot
dbt test
```

---

## Data lineage

![dbt lineage graph](docs/lineage.png)

---

## Type 2 SCD explanation

The `dim_pickup_zones` dimension is tracked as a Type 2 SCD using dbt snapshots. When a zone's name or borough changes:
- The old row is closed with a `valid_to` date
- A new row is inserted with the updated values and a new `valid_from` date
- The `is_current` flag identifies the active record

This means the fact table always reflects the zone name as it was at the time of the trip, not just the current name.
