"""Apache Airflow DAG orchestrating daily e-commerce lakehouse ingestion and dbt builds."""

from __future__ import annotations

from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_ROOT = os.getenv("LAKEHOUSE_PROJECT_ROOT", "/opt/airflow/project")
PIPELINE_MODE = os.getenv("PIPELINE_MODE", "local")
DBT_TARGET = os.getenv("DBT_TARGET", "local")

default_args = {
    "owner": "nicolas-romero",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="ecommerce_lakehouse_daily",
    description="Daily batch ingestion to AWS S3 / local Parquet + dbt staging, SCD2 snapshot, Star Schema marts, and quality tests.",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    tags=["ecommerce", "lakehouse", "aws-s3", "dbt", "duckdb"],
) as dag:
    ingest_raw_batch = BashOperator(
        task_id="ingest_raw_batch",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"python -m ecommerce_lakehouse.ingest --mode {PIPELINE_MODE} --batch-date {{{{ ds }}}}"
        ),
    )

    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt run --project-dir dbt_project --profiles-dir dbt_project --target {DBT_TARGET} --select staging"
        ),
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt snapshot --project-dir dbt_project --profiles-dir dbt_project --target {DBT_TARGET}"
        ),
    )

    dbt_run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt run --project-dir dbt_project --profiles-dir dbt_project --target {DBT_TARGET} --exclude staging"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt test --project-dir dbt_project --profiles-dir dbt_project --target {DBT_TARGET}"
        ),
    )

    ingest_raw_batch >> dbt_run_staging >> dbt_snapshot >> dbt_run_marts >> dbt_test
