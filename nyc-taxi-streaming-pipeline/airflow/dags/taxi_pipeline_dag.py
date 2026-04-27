"""
taxi_pipeline_dag.py
--------------------
Airflow DAG that orchestrates the NYC taxi streaming pipeline.

Pipeline steps:
1. start_consumer   — runs the Kafka consumer to ingest new messages into BigQuery
2. dbt_run          — builds all dbt models (staging, intermediate, marts)
3. dbt_snapshot     — runs dbt snapshots to track Type 2 SCD changes
4. dbt_test         — validates all models with data quality tests
5. dbt_docs         — regenerates the lineage documentation

Key Airflow concepts demonstrated:
- BashOperator for running Python scripts and dbt commands
- Task dependencies with >> operator
- Schedule with cron expression
- Default args with retries and retry_delay
- Environment variable injection
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

# ─────────────────────────────────────────────
# Default arguments
# ─────────────────────────────────────────────

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# ─────────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────────

with DAG(
    dag_id="nyc_taxi_streaming_pipeline",
    description="NYC taxi streaming pipeline: Kafka consumer → dbt → tests",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 * * * *",  # every hour
    catchup=False,
    tags=["nyc-taxi", "streaming", "dbt", "kafka"],
) as dag:

    # ── Start ──────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ── Step 1: Run Kafka consumer ──────────────
    # Reads new messages from Kafka and writes to BigQuery
    # Runs for 5 minutes then stops (--timeout 300)
    start_consumer = BashOperator(
        task_id="start_consumer",
        bash_command="""
            cd {{ var.value.project_root }}/consumer &&
            conda run -n taxi-streaming python consumer.py \
                --batch-size 1000 \
                --timeout 300
        """,
        execution_timeout=timedelta(minutes=10),
    )

    # ── Step 2: dbt run ─────────────────────────
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="""
            cd {{ var.value.project_root }}/dbt_project &&
            conda run -n taxi-streaming dbt run \
                --profiles-dir {{ var.value.project_root }}/dbt_project
        """,
        execution_timeout=timedelta(minutes=15),
    )

    # ── Step 3: dbt snapshot ────────────────────
    # Runs Type 2 SCD snapshots to track dimension changes
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command="""
            cd {{ var.value.project_root }}/dbt_project &&
            conda run -n taxi-streaming dbt snapshot \
                --profiles-dir {{ var.value.project_root }}/dbt_project
        """,
        execution_timeout=timedelta(minutes=10),
    )

    # ── Step 4: dbt test ────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="""
            cd {{ var.value.project_root }}/dbt_project &&
            conda run -n taxi-streaming dbt test \
                --profiles-dir {{ var.value.project_root }}/dbt_project
        """,
        execution_timeout=timedelta(minutes=10),
    )

    # ── Step 5: dbt docs ────────────────────────
    dbt_docs = BashOperator(
        task_id="dbt_docs",
        bash_command="""
            cd {{ var.value.project_root }}/dbt_project &&
            conda run -n taxi-streaming dbt docs generate \
                --profiles-dir {{ var.value.project_root }}/dbt_project
        """,
        execution_timeout=timedelta(minutes=5),
    )

    # ── End ────────────────────────────────────
    end = EmptyOperator(task_id="end")

    # ── Task dependencies ───────────────────────
    # This defines the order tasks run in
    start >> start_consumer >> dbt_run >> dbt_snapshot >> dbt_test >> dbt_docs >> end
