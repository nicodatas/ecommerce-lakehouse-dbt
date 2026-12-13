import json
from pathlib import Path

from ecommerce_lakehouse.config import load_config
from ecommerce_lakehouse.ingest import run_ingest


def test_run_ingest_local_writes_all_tables_and_manifest(tmp_path: Path) -> None:
    cfg = load_config(mode="local", data_dir=tmp_path)
    manifest = run_ingest(cfg, batch_date="2026-11-01", seed=42)

    assert manifest["mode"] == "local"
    assert manifest["batch_date"] == "2026-11-01"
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
