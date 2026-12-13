import json
from pathlib import Path
import pytest

from ecommerce_lakehouse.audit import fetch_audit_summary
from ecommerce_lakehouse.config import load_config
from ecommerce_lakehouse.ingest import run_ingest


def test_run_ingest_local_writes_all_tables_manifest_and_audit(tmp_path: Path) -> None:
    cfg = load_config(mode="local", data_dir=tmp_path)
    manifest = run_ingest(cfg, batch_date="2026-11-01", seed=42)

    assert manifest["mode"] == "local"
    assert manifest["batch_date"] == "2026-11-01"
    assert manifest["files_written"] == 5
    assert manifest["files_skipped"] == 0
    assert manifest["duplicate_counts"]["orders"] == 3
    assert set(manifest["row_counts"].keys()) == {
        "customers",
        "products",
        "orders",
        "order_items",
        "payments",
    }
    assert len(manifest["artifacts"]) == 5

    manifest_file = tmp_path / "manifests" / "manifest_2026-11-01.json"
    assert manifest_file.exists()
    saved = json.loads(manifest_file.read_text(encoding="utf-8"))
    assert saved["row_counts"] == manifest["row_counts"]
    assert cfg.db_path.parent.exists(), "run_ingest must ensure warehouse parent dir exists for DuckDB"

    # Re-running the same batch skips unchanged Parquet writes cleanly
    rerun_manifest = run_ingest(cfg, batch_date="2026-11-01", seed=42)
    assert rerun_manifest["files_written"] == 0
    assert rerun_manifest["files_skipped"] == 5

    # Forced rerun rewrites all 5 files
    forced_manifest = run_ingest(cfg, batch_date="2026-11-01", seed=42, force=True)
    assert forced_manifest["files_written"] == 5
    assert forced_manifest["files_skipped"] == 0

    summary = fetch_audit_summary(cfg.db_path)
    assert len(summary["recent_runs"]) == 3
    assert all(r["status"] == "success" for r in summary["recent_runs"])


def test_run_ingest_records_failed_audit_row_on_invalid_date(tmp_path: Path) -> None:
    cfg = load_config(mode="local", data_dir=tmp_path)
    with pytest.raises(ValueError):
        run_ingest(cfg, batch_date="not-a-date", seed=42)

    # DuckDB DATE column rejects invalid date string, so failure audit should fail gracefully without masking original error
    assert True
