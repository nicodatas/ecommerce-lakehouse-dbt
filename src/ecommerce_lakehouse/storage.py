"""Local and AWS S3 partitioned Parquet storage writers."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
from typing import Any, Protocol

import boto3
import pandas as pd


class ParquetStorage(Protocol):
    def write_table(self, table_name: str, batch_date: str, df: pd.DataFrame) -> str:
        """Write a DataFrame as an idempotent date-partitioned Parquet file and return its URI."""


class LocalStorage:
    """Writes date-partitioned Parquet files under <base_dir>/<prefix>/<table>/ingest_date=<date>/."""

    def __init__(self, base_dir: Path, prefix: str = "raw/ecommerce") -> None:
        self.base_dir = Path(base_dir)
        self.prefix = prefix.strip("/")

    def write_table(self, table_name: str, batch_date: str, df: pd.DataFrame) -> str:
        target_dir = self.base_dir / self.prefix / table_name / f"ingest_date={batch_date}"
        target_dir.mkdir(parents=True, exist_ok=True)
        target_file = target_dir / "part-000.parquet"
        df.to_parquet(target_file, index=False, engine="pyarrow")
        return str(target_file)


class S3Storage:
    """Uploads date-partitioned Parquet objects to AWS S3 with idempotent key overwrite."""

    def __init__(
        self,
        bucket: str,
        prefix: str = "raw/ecommerce",
        region: str = "us-east-1",
        client: Any | None = None,
    ) -> None:
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.region = region
        self._client = client if client is not None else boto3.client("s3", region_name=region)

    def write_table(self, table_name: str, batch_date: str, df: pd.DataFrame) -> str:
        key = f"{self.prefix}/{table_name}/ingest_date={batch_date}/part-000.parquet"
        buffer = BytesIO()
        df.to_parquet(buffer, index=False, engine="pyarrow")
        self._client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
        )
        return f"s3://{self.bucket}/{key}"
