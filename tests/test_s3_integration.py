"""Opt-in live AWS S3 integration tests using an isolated per-run S3 prefix.

Skipped automatically unless RUN_S3_INTEGRATION_TESTS=1 is set in the environment,
so local pytest and GitHub Actions CI remain 100% independent of AWS credentials.
Existing objects in raw/ecommerce/ and _manifests/ are never modified or deleted.
"""

from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import sys
import uuid

from dotenv import load_dotenv
import duckdb
import pytest

from ecommerce_lakehouse.config import load_config
from ecommerce_lakehouse.ingest import run_ingest

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_EXECUTABLE = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")


def _run_dbt_s3(s3_raw_path: str, db_path: Path) -> None:
    env = os.environ.copy()
    env["DBT_TARGET"] = "s3"
    env["DBT_RAW_PATH"] = s3_raw_path
    env["DUCKDB_PATH"] = db_path.as_posix()

    result = subprocess.run(
        [
            str(DBT_EXECUTABLE),
            "build",
            "--project-dir",
            str(REPO_ROOT / "dbt_project"),
            "--profiles-dir",
            str(REPO_ROOT / "dbt_project"),
            "--target",
            "s3",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, (
        f"dbt build --target s3 failed (exit {result.returncode}):\n"
        f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
    )


@pytest.mark.s3_integration
@pytest.mark.skipif(
    os.getenv("RUN_S3_INTEGRATION_TESTS") != "1",
    reason="Opt-in live AWS S3 test. Set RUN_S3_INTEGRATION_TESTS=1 with valid AWS credentials to run.",
)
def test_isolated_s3_prefix_three_batches_idempotency_and_scd2(tmp_path: Path) -> None:
    load_dotenv(REPO_ROOT / ".env")
    bucket = os.getenv("S3_BUCKET", "").strip()
    assert bucket, "S3_BUCKET must be set when RUN_S3_INTEGRATION_TESTS=1"

    run_tag = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    isolated_prefix = f"test/runs/{run_tag}/raw/ecommerce"
    db_path = tmp_path / "warehouse" / "ecommerce_s3_isolated.duckdb"

    os.environ["DUCKDB_PATH"] = str(db_path)
    cfg = load_config(
        mode="s3",
        data_dir=tmp_path,
        s3_bucket=bucket,
        s3_prefix=isolated_prefix,
        dbt_raw_path=f"s3://{bucket}/{isolated_prefix}",
    )
    assert cfg.s3_manifest_prefix == f"test/runs/{run_tag}/_manifests"

    # 1) Run 3 consecutive clean batches into the isolated S3 prefix
    for batch_date in ("2026-11-01", "2026-11-02", "2026-11-03"):
        manifest = run_ingest(cfg, batch_date=batch_date, seed=42)
        assert manifest["files_written"] == 5
        assert manifest["manifest_uri"].startswith(
            f"s3://{bucket}/test/runs/{run_tag}/_manifests/"
        )
        _run_dbt_s3(cfg.dbt_raw_path, db_path)

    # 2) Idempotent rerun of day 2 skips unchanged S3 objects via SHA-256 metadata
    rerun = run_ingest(cfg, batch_date="2026-11-02", seed=42)
    assert rerun["files_written"] == 0
    assert rerun["files_skipped"] == 5
    _run_dbt_s3(cfg.dbt_raw_path, db_path)

    # 3) Verify exact warehouse state, late-arriving data, and clean 20-row SCD2 history
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        total_orders, unique_orders = con.execute(
            "select count(*), count(distinct order_id) from main_marts.fct_orders"
        ).fetchone()
        assert total_orders == unique_orders == 521

        late_order = con.execute(
            "select count(*) from main_marts.fct_orders where order_date = date '2026-10-25' and ingest_date = date '2026-11-02'"
        ).fetchone()[0]
        assert late_order == 1

        late_payment = con.execute(
            "select count(*) from main_marts.fct_orders where ingest_date = date '2026-11-01' and effective_ingest_date = date '2026-11-02' and reconciliation_status = 'reconciled'"
        ).fetchone()[0]
        assert late_payment == 1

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

        unchanged_versions = con.execute(
            "select count(*) from snapshots.snap_customers where customer_id in ('CUST-0151', 'CUST-0152')"
        ).fetchone()[0]
        assert unchanged_versions == 2
    finally:
        con.close()
