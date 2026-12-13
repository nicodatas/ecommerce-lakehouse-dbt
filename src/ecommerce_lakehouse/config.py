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
    aws_region: str


def load_config(
    mode: str | None = None,
    data_dir: str | Path | None = None,
    s3_bucket: str | None = None,
) -> PipelineConfig:
    """Load pipeline configuration from explicit arguments or environment variables."""
    resolved_mode = (mode or os.getenv("PIPELINE_MODE", "local")).strip().lower()
    if resolved_mode not in ("local", "s3"):
        raise ValueError(
            f"Unsupported pipeline mode: {resolved_mode!r}. Expected 'local' or 's3'."
        )

    resolved_data_dir = Path(data_dir or os.getenv("DATA_DIR", "data"))
    resolved_db_path = Path(
        os.getenv("DUCKDB_PATH", str(resolved_data_dir / "warehouse" / "ecommerce.duckdb"))
    )
    resolved_bucket = (s3_bucket or os.getenv("S3_BUCKET", "")).strip() or None
    resolved_prefix = os.getenv("S3_PREFIX", "raw/ecommerce").strip().strip("/")
    resolved_region = os.getenv("AWS_REGION", "us-east-1").strip()

    if resolved_mode == "s3" and not resolved_bucket:
        raise ValueError(
            "S3_BUCKET environment variable (or --s3-bucket) is required when mode='s3'."
        )

    return PipelineConfig(
        mode=resolved_mode,  # type: ignore[arg-type]
        data_dir=resolved_data_dir,
        db_path=resolved_db_path,
        s3_bucket=resolved_bucket,
        s3_prefix=resolved_prefix,
        aws_region=resolved_region,
    )
