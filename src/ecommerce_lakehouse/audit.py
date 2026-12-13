"""Lightweight DuckDB audit logging and pipeline observability summary CLI."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
from typing import Any
import uuid

import duckdb

from ecommerce_lakehouse.config import load_config

logger = logging.getLogger(__name__)

_AUDIT_DDL = """
create schema if not exists meta;

create table if not exists meta.pipeline_runs (
    run_id varchar primary key,
    batch_date date not null,
    mode varchar not null,
    started_at_utc timestamp not null,
    duration_seconds double not null,
    status varchar not null,
    total_rows_ingested bigint not null,
    duplicate_orders_detected bigint not null,
    files_written integer not null,
    files_skipped integer not null,
    error_message varchar,
    row_counts_json varchar
);
"""


def ensure_audit_table(con: duckdb.DuckDBPyConnection) -> None:
    """Create the meta.pipeline_runs audit table if it does not already exist."""
    con.execute(_AUDIT_DDL)


def record_ingest_run(
    db_path: Path,
    *,
    batch_date: str,
    mode: str,
    started_at_utc: datetime,
    duration_seconds: float,
    status: str,
    total_rows_ingested: int,
    duplicate_orders_detected: int,
    files_written: int,
    files_skipped: int,
    row_counts: dict[str, int] | None = None,
    error_message: str | None = None,
    run_id: str | None = None,
) -> str:
    """Insert a pipeline ingestion execution record into meta.pipeline_runs."""
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    resolved_run_id = run_id or str(uuid.uuid4())
    ts_naive = started_at_utc.astimezone(timezone.utc).replace(tzinfo=None)

    con = duckdb.connect(str(db_path))
    try:
        ensure_audit_table(con)
        con.execute(
            """
            insert into meta.pipeline_runs (
                run_id,
                batch_date,
                mode,
                started_at_utc,
                duration_seconds,
                status,
                total_rows_ingested,
                duplicate_orders_detected,
                files_written,
                files_skipped,
                error_message,
                row_counts_json
            ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                resolved_run_id,
                batch_date,
                mode,
                ts_naive,
                round(duration_seconds, 4),
                status,
                total_rows_ingested,
                duplicate_orders_detected,
                files_written,
                files_skipped,
                error_message,
                json.dumps(row_counts or {}, sort_keys=True),
            ],
        )
    finally:
        con.close()

    logger.info(
        "Recorded audit run | run_id=%s batch_date=%s status=%s rows=%d dups=%d written=%d skipped=%d",
        resolved_run_id[:8],
        batch_date,
        status,
        total_rows_ingested,
        duplicate_orders_detected,
        files_written,
        files_skipped,
    )
    return resolved_run_id


def fetch_audit_summary(db_path: Path, limit: int = 10) -> dict[str, Any]:
    """Read recent ingestion runs and current warehouse mart counts from DuckDB."""
    db_path = Path(db_path)
    if not db_path.exists():
        raise FileNotFoundError(f"DuckDB database not found at {db_path}")

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        tables = {
            f"{row[0]}.{row[1]}"
            for row in con.execute(
                "select table_schema, table_name from information_schema.tables"
            ).fetchall()
        }

        recent_runs: list[dict[str, Any]] = []
        if "meta.pipeline_runs" in tables:
            rows = con.execute(
                """
                select
                    run_id,
                    cast(batch_date as varchar) as batch_date,
                    mode,
                    cast(started_at_utc as varchar) as started_at_utc,
                    duration_seconds,
                    status,
                    total_rows_ingested,
                    duplicate_orders_detected,
                    files_written,
                    files_skipped,
                    error_message
                from meta.pipeline_runs
                order by started_at_utc desc
                limit ?
                """,
                [limit],
            ).fetchall()
            cols = [
                "run_id",
                "batch_date",
                "mode",
                "started_at_utc",
                "duration_seconds",
                "status",
                "total_rows_ingested",
                "duplicate_orders_detected",
                "files_written",
                "files_skipped",
                "error_message",
            ]
            recent_runs = [dict(zip(cols, row, strict=True)) for row in rows]

        warehouse_metrics: dict[str, Any] = {}
        if "main_marts.fct_orders" in tables:
            total, distinct, revenue = con.execute(
                """
                select
                    count(*),
                    count(distinct order_id),
                    round(coalesce(sum(net_collected_usd), 0.0), 2)
                from main_marts.fct_orders
                """
            ).fetchone()
            recon = con.execute(
                """
                select reconciliation_status, count(*)
                from main_marts.fct_orders
                group by 1
                order by 1
                """
            ).fetchall()
            warehouse_metrics["fct_orders"] = {
                "rows": total,
                "unique_orders": distinct,
                "net_collected_usd": float(revenue),
                "reconciliation": {k: v for k, v in recon},
            }

        if "snapshots.snap_customers" in tables:
            active, closed = con.execute(
                """
                select
                    count(*) filter (where dbt_valid_to is null),
                    count(*) filter (where dbt_valid_to is not null)
                from snapshots.snap_customers
                """
            ).fetchone()
            warehouse_metrics["snap_customers"] = {
                "active": active,
                "closed_history": closed,
            }

        for schema_table in (
            "main_marts.dim_customers",
            "main_marts.dim_products",
            "main_marts.fct_order_items",
            "main_marts.mart_monthly_cohorts",
        ):
            if schema_table in tables:
                cnt = con.execute(f"select count(*) from {schema_table}").fetchone()[0]
                warehouse_metrics[schema_table.split(".")[1]] = {"rows": cnt}

        return {
            "db_path": str(db_path),
            "recent_runs": recent_runs,
            "warehouse_metrics": warehouse_metrics,
        }
    finally:
        con.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Display pipeline execution audit history and current DuckDB mart metrics."
    )
    parser.add_argument(
        "--db-path",
        default=None,
        help="Path to the DuckDB warehouse file (defaults to configured DUCKDB_PATH).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=10,
        help="Maximum number of recent pipeline runs to display.",
    )
    args = parser.parse_args(argv)
    db_path = Path(args.db_path) if args.db_path else load_config().db_path
    summary = fetch_audit_summary(db_path=db_path, limit=args.limit)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
