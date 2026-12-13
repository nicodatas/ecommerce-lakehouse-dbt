"""Configuration loader for local and AWS S3 lakehouse modes."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
from typing import Literal

PipelineMode = Literal["local", "s3"]


@dataclass(frozen=True)
class PipelineConfig:
    mode: PipelineMode
    data_dir: Path
    db_path: Path
    s3_bucket: str | None
    s3_prefix: str
    s3_manifest_prefix: str
    aws_region: str
    dbt_raw_path: str


def _derive_manifest_prefix(s3_prefix: str, explicit_manifest_prefix: str | None = None) -> str:
    candidate = (
        explicit_manifest_prefix
        if explicit_manifest_prefix is not None
        else os.getenv("S3_MANIFEST_PREFIX", "")
    ).strip().strip("/")
    if candidate:
        return candidate
    if s3_prefix == "raw/ecommerce":
        return "_manifests"
    if s3_prefix.endswith("/raw/ecommerce"):
        return f"{s3_prefix[:-len('/raw/ecommerce')]}/_manifests"
    return f"{s3_prefix}/_manifests"


def load_config(
    mode: str | None = None,
    data_dir: str | Path | None = None,
    s3_bucket: str | None = None,
    s3_prefix: str | None = None,
    s3_manifest_prefix: str | None = None,
    dbt_raw_path: str | None = None,
) -> PipelineConfig:
    """Load and validate pipeline configuration from explicit arguments or environment variables."""
    explicit_mode = mode is not None
    resolved_mode = (mode or os.getenv("PIPELINE_MODE", "local")).strip().lower()
    if resolved_mode not in ("local", "s3"):
        raise ValueError(
            f"Unsupported pipeline mode: {resolved_mode!r}. Expected 'local' or 's3'."
        )

    resolved_data_dir = Path(data_dir or os.getenv("DATA_DIR", "data"))
    default_db_name = "ecommerce_s3.duckdb" if resolved_mode == "s3" else "ecommerce.duckdb"
    env_db_path = os.getenv("DUCKDB_PATH", "").strip()
    if resolved_mode == "local" and env_db_path.endswith("_s3.duckdb"):
        env_db_path = ""
    resolved_db_path = Path(env_db_path or str(resolved_data_dir / "warehouse" / default_db_name))
    resolved_bucket = (s3_bucket or os.getenv("S3_BUCKET", "")).strip() or None
    resolved_prefix = (
        s3_prefix if s3_prefix is not None else os.getenv("S3_PREFIX", "raw/ecommerce")
    ).strip().strip("/")
    resolved_manifest_prefix = _derive_manifest_prefix(
        resolved_prefix, explicit_manifest_prefix=s3_manifest_prefix
    )
    resolved_region = os.getenv("AWS_REGION", "us-east-2").strip()

    if resolved_mode == "s3" and not resolved_bucket:
        raise ValueError(
            "S3_BUCKET environment variable (or --s3-bucket) is required when mode='s3'."
        )

    raw_path_candidate = (
        dbt_raw_path if dbt_raw_path is not None else os.getenv("DBT_RAW_PATH", "")
    ).strip()
    strict_raw_check = (dbt_raw_path is not None) or (not explicit_mode)

    if resolved_mode == "s3":
        expected_s3_path = f"s3://{resolved_bucket}/{resolved_prefix}"
        if raw_path_candidate and not raw_path_candidate.startswith("s3://"):
            if strict_raw_check:
                raise ValueError(
                    f"Inconsistent configuration: mode='s3' cannot use non-S3 "
                    f"DBT_RAW_PATH={raw_path_candidate!r}. Expected an s3:// URI such as {expected_s3_path!r}."
                )
            raw_path_candidate = ""
        resolved_raw_path = raw_path_candidate or expected_s3_path
    else:
        if raw_path_candidate.startswith("s3://"):
            if strict_raw_check:
                raise ValueError(
                    f"Inconsistent configuration: mode='local' cannot use S3 "
                    f"DBT_RAW_PATH={raw_path_candidate!r}."
                )
            raw_path_candidate = ""
        resolved_raw_path = raw_path_candidate or (resolved_data_dir / resolved_prefix).as_posix()

    return PipelineConfig(
        mode=resolved_mode,  # type: ignore[arg-type]
        data_dir=resolved_data_dir,
        db_path=resolved_db_path,
        s3_bucket=resolved_bucket,
        s3_prefix=resolved_prefix,
        s3_manifest_prefix=resolved_manifest_prefix,
        aws_region=resolved_region,
        dbt_raw_path=resolved_raw_path,
    )
