from datetime import datetime, timezone
import json
from pathlib import Path
import pytest

from ecommerce_lakehouse.audit import fetch_audit_summary, main, record_ingest_run


def test_audit_records_success_and_failure_and_cli_prints_json(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db_path = tmp_path / "warehouse" / "audit_test.duckdb"
    now = datetime.now(timezone.utc)

    record_ingest_run(
        db_path,
        batch_date="2026-11-01",
        mode="local",
        started_at_utc=now,
        duration_seconds=0.42,
        status="success",
        total_rows_ingested=2033,
        duplicate_orders_detected=3,
        files_written=5,
        files_skipped=0,
        row_counts={"orders": 453},
    )
    record_ingest_run(
        db_path,
        batch_date="2026-11-02",
        mode="s3",
        started_at_utc=now,
        duration_seconds=0.15,
        status="failed",
        total_rows_ingested=0,
        duplicate_orders_detected=0,
        files_written=0,
        files_skipped=0,
        error_message="Simulated S3 outage",
    )

    summary = fetch_audit_summary(db_path)
    assert len(summary["recent_runs"]) == 2
    statuses = {r["batch_date"]: r["status"] for r in summary["recent_runs"]}
    assert statuses == {"2026-11-01": "success", "2026-11-02": "failed"}

    exit_code = main(["--db-path", str(db_path), "--limit", "5"])
    assert exit_code == 0
    captured = json.loads(capsys.readouterr().out)
    assert len(captured["recent_runs"]) == 2
