"""CLI entrypoint for generating, validating, and landing raw e-commerce Parquet batches."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from ecommerce_lakehouse.config import PipelineConfig, load_config
from ecommerce_lakehouse.generator import generate_batch, validate_batch
from ecommerce_lakehouse.storage import LocalStorage, ParquetStorage, S3Storage


def _build_storage(config: PipelineConfig) -> ParquetStorage:
    if config.mode == "s3":
        assert config.s3_bucket is not None
        return S3Storage(
            bucket=config.s3_bucket,
            prefix=config.s3_prefix,
            region=config.aws_region,
        )
    return LocalStorage(base_dir=config.data_dir, prefix=config.s3_prefix)


def run_ingest(
    config: PipelineConfig,
    batch_date: str,
    seed: int = 42,
    storage: ParquetStorage | None = None,
) -> dict[str, Any]:
    """Generate, validate, and persist all 5 raw tables, returning an execution manifest."""
    tables = generate_batch(batch_date=batch_date, seed=seed)
    row_counts = validate_batch(tables)

    writer = storage if storage is not None else _build_storage(config)
    artifacts: dict[str, str] = {}
    for table_name, df in tables.items():
        artifacts[table_name] = writer.write_table(table_name, batch_date, df)

    manifest: dict[str, Any] = {
        "batch_date": batch_date,
        "mode": config.mode,
        "seed": seed,
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "row_counts": row_counts,
        "artifacts": artifacts,
    }

    manifest_dir = Path(config.data_dir) / "manifests"
    manifest_dir.mkdir(parents=True, exist_ok=True)
    Path(config.db_path).parent.mkdir(parents=True, exist_ok=True)
    manifest_path = manifest_dir / f"manifest_{batch_date}.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(
        description="Ingest deterministic e-commerce Parquet batches to local storage or AWS S3."
    )
    parser.add_argument(
        "--mode",
        choices=["local", "s3"],
        default=None,
        help="Target storage backend (defaults to PIPELINE_MODE env var or 'local').",
    )
    parser.add_argument(
        "--batch-date",
        required=True,
        help="Batch date in YYYY-MM-DD format (e.g. 2026-11-01).",
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility.")
    parser.add_argument("--data-dir", default=None, help="Local data root directory.")
    parser.add_argument("--s3-bucket", default=None, help="Target AWS S3 bucket name.")

    args = parser.parse_args(argv)
    config = load_config(mode=args.mode, data_dir=args.data_dir, s3_bucket=args.s3_bucket)
    manifest = run_ingest(config=config, batch_date=args.batch_date, seed=args.seed)
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
