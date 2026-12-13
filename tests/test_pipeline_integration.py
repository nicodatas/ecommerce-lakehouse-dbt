"""End-to-end integration tests verifying multi-batch ingestion, incremental dbt builds, late-arriving data, and SCD Type 2."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

import duckdb
import pytest

from ecommerce_lakehouse.audit import fetch_audit_summary
from ecommerce_lakehouse.config import load_config
from ecommerce_lakehouse.ingest import run_ingest

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_EXECUTABLE = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")


def _run_dbt_build(data_dir: Path, db_path: Path, full_refresh: bool = False) -> None:
    env = os.environ.copy()
    env["DBT_TARGET"] = "local"
    env["DBT_RAW_PATH"] = (data_dir / "raw" / "ecommerce").as_posix()
    env["DUCKDB_PATH"] = db_path.as_posix()

    cmd = [
        str(DBT_EXECUTABLE),
        "build",
        "--project-dir",
        str(REPO_ROOT / "dbt_project"),
        "--profiles-dir",
        str(REPO_ROOT / "dbt_project"),
        "--target",
        "local",
    ]
    if full_refresh:
        cmd.append("--full-refresh")

    result = subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, (
        f"dbt build failed (exit {result.returncode}):\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
    )


@pytest.mark.integration
def test_three_consecutive_batches_idempotency_late_data_and_scd2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DBT_RAW_PATH", raising=False)
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "warehouse" / "integration.duckdb"))
    cfg = load_config(mode="local", data_dir=tmp_path)

    # 1) Run 3 consecutive daily batches with incremental dbt builds after each batch
    for batch_date in ("2026-11-01", "2026-11-02", "2026-11-03"):
        manifest = run_ingest(cfg, batch_date=batch_date, seed=42)
        assert manifest["files_written"] == 5
        _run_dbt_build(tmp_path, cfg.db_path)

    # 2) Idempotent rerun of day 2 should skip unchanged Parquet writes and preserve exact mart state
    rerun = run_ingest(cfg, batch_date="2026-11-02", seed=42)
    assert rerun["files_written"] == 0
    assert rerun["files_skipped"] == 5
    _run_dbt_build(tmp_path, cfg.db_path)

    con = duckdb.connect(str(cfg.db_path), read_only=True)
    try:
        # Total unique orders = 450 baseline + 35 day2 + 1 late order + 35 day3 = 521
        total_orders, unique_orders = con.execute(
            "select count(*), count(distinct order_id) from main_marts.fct_orders"
        ).fetchone()
        assert total_orders == unique_orders == 521

        # Late-arriving order (order_date 2026-10-25 landed on 2026-11-02) was captured incrementally
        late_order = con.execute(
            """
            select order_id, order_date, ingest_date, effective_ingest_date, reconciliation_status
            from main_marts.fct_orders
            where order_date = date '2026-10-25' and ingest_date = date '2026-11-02'
            """
        ).fetchall()
        assert len(late_order) == 1
        assert late_order[0][4] == "reconciled"

        # Late payment settlement (day-1 pending order settled on day 2 without order updated_at bump)
        late_payment = con.execute(
            """
            select order_id, payment_count, latest_payment_status, reconciliation_status
            from main_marts.fct_orders
            where ingest_date = date '2026-11-01' and effective_ingest_date = date '2026-11-02'
            """
        ).fetchall()
        assert len(late_payment) == 1
        assert late_payment[0][1] == 2
        assert late_payment[0][2] == "captured"
        assert late_payment[0][3] == "reconciled"

        # Refunded & cancelled orders never report positive net_collected_usd
        bad_refunds = con.execute(
            """
            select count(*)
            from main_marts.fct_orders
            where order_status in ('refunded', 'cancelled') and abs(net_collected_usd) > 0.01
            """
        ).fetchone()[0]
        assert bad_refunds == 0

        # SCD Type 2: 196 active customers (180 + 8 + 8) + 20 closed historical rows (10 day2 + 10 day3)
        active_cnt, closed_cnt = con.execute(
            """
            select
                count(*) filter (where dbt_valid_to is null),
                count(*) filter (where dbt_valid_to is not null)
            from snapshots.snap_customers
            """
        ).fetchone()
        assert active_cnt == 196
        assert closed_cnt == 20

        # Unchanged re-emitted customers (CUST-0151, CUST-0152) must NOT create phantom SCD2 versions
        unchanged_versions = con.execute(
            "select count(*) from snapshots.snap_customers where customer_id in ('CUST-0151', 'CUST-0152')"
        ).fetchone()[0]
        assert unchanged_versions == 2

        # dim_customers is sourced from active snap_customers
        dim_cnt, dim_sk_cnt = con.execute(
            "select count(*), count(customer_sk) from main_marts.dim_customers"
        ).fetchone()
        assert dim_cnt == dim_sk_cnt == active_cnt

        # Verify DECIMAL(12,2) monetary types & fct_order_items line-item fact table
        col_types = dict(
            con.execute(
                """
                select column_name, data_type
                from information_schema.columns
                where table_schema = 'main_marts' and table_name = 'fct_orders'
                  and column_name in ('order_total_usd', 'net_collected_usd')
                """
            ).fetchall()
        )
        assert col_types == {
            "order_total_usd": "DECIMAL(12,2)",
            "net_collected_usd": "DECIMAL(12,2)",
        }
        item_fact_count = con.execute("select count(*) from main_marts.fct_order_items").fetchone()[0]
        assert item_fact_count > 900

        # Snapshot current fct_orders rows for incremental vs. full-refresh parity comparison
        incremental_rows = con.execute(
            """
            select order_id, order_total_usd, net_collected_usd, reconciliation_status, effective_ingest_date
            from main_marts.fct_orders
            order by order_id
            """
        ).fetchall()
    finally:
        con.close()

    # 3) Verify incremental fct_orders matches --full-refresh identically
    _run_dbt_build(tmp_path, cfg.db_path, full_refresh=True)
    con = duckdb.connect(str(cfg.db_path), read_only=True)
    try:
        full_refresh_rows = con.execute(
            """
            select order_id, order_total_usd, net_collected_usd, reconciliation_status, effective_ingest_date
            from main_marts.fct_orders
            order by order_id
            """
        ).fetchall()
        assert incremental_rows == full_refresh_rows
    finally:
        con.close()

    # 4) Verify DuckDB audit summary captures all 4 runs and warehouse metrics
    summary = fetch_audit_summary(cfg.db_path)
    assert len(summary["recent_runs"]) == 4
    assert summary["warehouse_metrics"]["fct_orders"]["rows"] == 521
    assert summary["warehouse_metrics"]["fct_order_items"]["rows"] > 900
    assert summary["warehouse_metrics"]["snap_customers"] == {"active": 196, "closed_history": 20}


@pytest.mark.integration
def test_additive_schema_evolution_across_parquet_partitions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Adding a new nullable column to a newer Parquet partition must not break DuckDB or dbt."""
    import pandas as pd

    monkeypatch.delenv("DBT_RAW_PATH", raising=False)
    monkeypatch.setenv("DUCKDB_PATH", str(tmp_path / "warehouse" / "schema_evo.duckdb"))
    cfg = load_config(mode="local", data_dir=tmp_path)

    run_ingest(cfg, batch_date="2026-11-01", seed=42)
    run_ingest(cfg, batch_date="2026-11-02", seed=42)

    # Evolve day-2 orders Parquet file with a brand-new optional column (promo_code)
    day2_orders_path = (
        tmp_path / "raw" / "ecommerce" / "orders" / "ingest_date=2026-11-02" / "part-000.parquet"
    )
    df = pd.read_parquet(day2_orders_path)
    df["promo_code"] = "SPRING10"
    df.to_parquet(day2_orders_path, index=False, engine="pyarrow")

    # union_by_name=true in sources.yml must read both day 1 (without promo_code) and day 2 cleanly
    _run_dbt_build(tmp_path, cfg.db_path)

    con = duckdb.connect(str(cfg.db_path), read_only=True)
    try:
        cnt = con.execute("select count(*) from main_marts.fct_orders").fetchone()[0]
        assert cnt == 486
    finally:
        con.close()
