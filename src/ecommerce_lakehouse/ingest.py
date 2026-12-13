"""CLI entrypoint for generating, validating, and landing raw e-commerce Parquet batches."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import time
from typing import Any

from dotenv import load_dotenv

from ecommerce_lakehouse.audit import record_ingest_run
from ecommerce_lakehouse.config import PipelineConfig, load_config
from ecommerce_lakehouse.generator import generate_batch, validate_batch_detailed
from ecommerce_lakehouse.storage import LocalStorage, ParquetStorage, S3Storage

logger = logging.getLogger(__name__)


def _build_storage(config: PipelineConfig) -> ParquetStorage:
    if config.mode == "s3":
        assert config.s3_bucket is not None
        return S3Storage(
            bucket=config.s3_bucket,
            prefix=config.s3_prefix,
            region=config.aws_region,
            manifest_prefix=config.s3_manifest_prefix,
        )
    return LocalStorage(base_dir=config.data_dir, prefix=config.s3_prefix)


def run_ingest(
    config: PipelineConfig,
    batch_date: str,
    seed: int = 42,
    storage: ParquetStorage | None = None,
    force: bool = False,
    record_audit: bool = True,
) -> dict[str, Any]:
    """Generate, validate, and persist all 5 raw tables, returning an execution manifest."""
    started_at = datetime.now(timezone.utc)
    t0 = time.perf_counter()

    logger.info(
        "Starting batch ingestion | mode=%s batch_date=%s seed=%d force=%s",
        config.mode,
        batch_date,
        seed,
        force,
    )

    try:
        tables = generate_batch(batch_date=batch_date, seed=seed)
        validation = validate_batch_detailed(tables)

        writer = storage if storage is not None else _build_storage(config)
        artifacts: dict[str, str] = {}
        write_statuses: dict[str, str] = {}
        checksums: dict[str, str] = {}
        files_written = 0
        files_skipped = 0

        for table_name, df in tables.items():
            result = writer.write_table(table_name, batch_date, df, force=force)
            artifacts[table_name] = result.uri
            write_statuses[table_name] = result.status
            checksums[table_name] = result.sha256
            if result.status == "written":
                files_written += 1
            else:
                files_skipped += 1

        duration_s = round(time.perf_counter() - t0, 4)
        manifest: dict[str, Any] = {
            "batch_date": batch_date,
            "mode": config.mode,
            "seed": seed,
            "executed_at_utc": started_at.isoformat(),
            "duration_seconds": duration_s,
            "row_counts": validation.row_counts,
            "duplicate_counts": validation.duplicate_counts,
            "warnings": validation.warnings,
            "files_written": files_written,
            "files_skipped": files_skipped,
            "write_statuses": write_statuses,
            "checksums": checksums,
            "artifacts": artifacts,
        }

        Path(config.db_path).parent.mkdir(parents=True, exist_ok=True)
        manifest_uri = writer.write_manifest(batch_date, manifest)
        manifest["manifest_uri"] = manifest_uri

        # Always keep a local copy of the manifest when running in S3 mode too
        if config.mode == "s3" and storage is None:
            local_manifest_writer = LocalStorage(base_dir=config.data_dir, prefix=config.s3_prefix)
            local_manifest_writer.write_manifest(batch_date, manifest)

        if record_audit:
            record_ingest_run(
                config.db_path,
                batch_date=batch_date,
                mode=config.mode,
                started_at_utc=started_at,
                duration_seconds=duration_s,
                status="success",
                total_rows_ingested=sum(validation.row_counts.values()),
                duplicate_orders_detected=validation.duplicate_counts.get("orders", 0),
                files_written=files_written,
                files_skipped=files_skipped,
                row_counts=validation.row_counts,
            )

        logger.info(
            "Completed batch ingestion | batch_date=%s duration_s=%.3f written=%d skipped=%d",
            batch_date,
            duration_s,
            files_written,
            files_skipped,
        )
        return manifest
    except Exception as exc:
        duration_s = round(time.perf_counter() - t0, 4)
        logger.exception("Batch ingestion failed | batch_date=%s error=%s", batch_date, exc)
        if record_audit:
            try:
                record_ingest_run(
                    config.db_path,
                    batch_date=batch_date,
                    mode=config.mode,
                    started_at_utc=started_at,
                    duration_seconds=duration_s,
                    status="failed",
                    total_rows_ingested=0,
                    duplicate_orders_detected=0,
                    files_written=0,
                    files_skipped=0,
                    error_message=str(exc),
                )
            except Exception:
                logger.warning("Failed to record failure entry in meta.pipeline_runs")
        raise


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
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
    parser.add_argument(
        "--s3-prefix",
        default=None,
        help="Target S3 key prefix (defaults to S3_PREFIX env var or 'raw/ecommerce').",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite target partitions even if the Parquet SHA-256 checksum is unchanged.",
    )

    args = parser.parse_args(argv)
    config = load_config(
        mode=args.mode,
        data_dir=args.data_dir,
        s3_bucket=args.s3_bucket,
        s3_prefix=args.s3_prefix,
    )
    manifest = run_ingest(
        config=config,
        batch_date=args.batch_date,
        seed=args.seed,
        force=args.force,
    )
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
