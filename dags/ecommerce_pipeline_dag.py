"""Apache Airflow DAG orchestrating daily e-commerce lakehouse ingestion, dbt builds, and audit logging."""

from __future__ import annotations

from datetime import datetime, timedelta
import logging
import os
from typing import Any

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)

PROJECT_ROOT = os.getenv("LAKEHOUSE_PROJECT_ROOT", "/opt/airflow/project")
PIPELINE_MODE = os.getenv("PIPELINE_MODE", "local")
DBT_TARGET = os.getenv("DBT_TARGET", "local")


def notify_task_failure(context: dict[str, Any]) -> None:
    """Log structured failure details for alerting and post-mortem debugging."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown"
    task_id = ti.task_id if ti else "unknown"
    run_id = context.get("run_id", "unknown")
    exc = context.get("exception")
    logger.error(
        "Airflow task failed | dag_id=%s task_id=%s run_id=%s error=%s",
        dag_id,
        task_id,
        run_id,
        exc,
    )


default_args = {
    "owner": "nicolas-romero",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": notify_task_failure,
}


@dag(
    dag_id="ecommerce_lakehouse_daily",
    description=(
        "Daily batch ingestion (TaskFlow Python) to AWS S3 / local Parquet + "
        "dbt staging, SCD2 snapshot, Star Schema marts, quality tests, and DuckDB audit summary."
    ),
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,  # Prevent DuckDB single-writer file lock contention during backfills
    tags=["ecommerce", "lakehouse", "aws-s3", "dbt", "duckdb"],
)
def ecommerce_lakehouse_daily() -> None:
    @task(task_id="ingest_raw_batch")
    def ingest_raw_batch(ds: str | None = None) -> dict[str, Any]:
        """Run Python batch ingestion natively and push manifest metrics to XCom."""
        from ecommerce_lakehouse.config import load_config
        from ecommerce_lakehouse.ingest import run_ingest

        assert ds is not None, "Airflow execution date (ds) is required"
        cfg = load_config(mode=PIPELINE_MODE)
        manifest = run_ingest(config=cfg, batch_date=ds)
        logger.info(
            "Airflow ingest finished | batch_date=%s written=%d skipped=%d rows=%s",
            ds,
            manifest["files_written"],
            manifest["files_skipped"],
            manifest["row_counts"],
        )
        return {
            "batch_date": ds,
            "mode": manifest["mode"],
            "files_written": manifest["files_written"],
            "files_skipped": manifest["files_skipped"],
            "row_counts": manifest["row_counts"],
            "duplicate_counts": manifest["duplicate_counts"],
        }

    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt run --project-dir dbt_project --profiles-dir dbt_project "
            f"--target {DBT_TARGET} --select staging --vars '{{\"batch_date\": \"{{{{ ds }}}}\"}}'"
        ),
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt snapshot --project-dir dbt_project --profiles-dir dbt_project "
            f"--target {DBT_TARGET} --vars '{{\"batch_date\": \"{{{{ ds }}}}\"}}'"
        ),
    )

    dbt_run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt run --project-dir dbt_project --profiles-dir dbt_project "
            f"--target {DBT_TARGET} --select intermediate marts --vars '{{\"batch_date\": \"{{{{ ds }}}}\"}}'"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"dbt test --project-dir dbt_project --profiles-dir dbt_project "
            f"--target {DBT_TARGET}"
        ),
    )

    @task(task_id="log_audit_summary")
    def log_audit_summary(ingest_metrics: dict[str, Any]) -> dict[str, Any]:
        """Log post-dbt warehouse metrics alongside ingestion XCom metrics."""
        from ecommerce_lakehouse.audit import fetch_audit_summary
        from ecommerce_lakehouse.config import load_config

        cfg = load_config(mode=PIPELINE_MODE)
        summary = fetch_audit_summary(cfg.db_path, limit=5)
        logger.info(
            "Pipeline run verified | batch_date=%s warehouse_metrics=%s",
            ingest_metrics.get("batch_date"),
            summary["warehouse_metrics"],
        )
        return summary["warehouse_metrics"]

    ingest_metrics = ingest_raw_batch()
    audit_task = log_audit_summary(ingest_metrics)

    ingest_metrics >> dbt_run_staging >> dbt_snapshot >> dbt_run_marts >> dbt_test >> audit_task


ecommerce_lakehouse_daily()
