"""Local and AWS S3 partitioned Parquet storage writers with atomic writes and SHA-256 skip checks."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from io import BytesIO
import json
import logging
import os
from pathlib import Path
from typing import Any, Literal, Protocol

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
import pandas as pd

logger = logging.getLogger(__name__)

WriteStatus = Literal["written", "skipped_unchanged"]


@dataclass(frozen=True)
class WriteResult:
    uri: str
    status: WriteStatus
    sha256: str
    size_bytes: int


def _dataframe_to_parquet_bytes(df: pd.DataFrame) -> tuple[bytes, str]:
    buffer = BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    payload = buffer.getvalue()
    checksum = hashlib.sha256(payload).hexdigest()
    return payload, checksum


class ParquetStorage(Protocol):
    def write_table(
        self,
        table_name: str,
        batch_date: str,
        df: pd.DataFrame,
        force: bool = False,
    ) -> WriteResult:
        """Write a DataFrame as an idempotent date-partitioned Parquet file and return metadata."""

    def write_manifest(self, batch_date: str, manifest: dict[str, Any]) -> str:
        """Persist a JSON execution manifest and return its URI."""


class LocalStorage:
    """Writes date-partitioned Parquet files atomically under <base_dir>/<prefix>/<table>/ingest_date=<date>/."""

    def __init__(self, base_dir: Path, prefix: str = "raw/ecommerce") -> None:
        self.base_dir = Path(base_dir)
        self.prefix = prefix.strip("/")

    def write_table(
        self,
        table_name: str,
        batch_date: str,
        df: pd.DataFrame,
        force: bool = False,
    ) -> WriteResult:
        target_dir = self.base_dir / self.prefix / table_name / f"ingest_date={batch_date}"
        target_dir.mkdir(parents=True, exist_ok=True)
        target_file = target_dir / "part-000.parquet"

        payload, checksum = _dataframe_to_parquet_bytes(df)

        if not force and target_file.exists():
            existing_checksum = hashlib.sha256(target_file.read_bytes()).hexdigest()
            if existing_checksum == checksum:
                logger.info(
                    "Skipping unchanged local partition | table=%s batch_date=%s sha256=%s",
                    table_name,
                    batch_date,
                    checksum[:12],
                )
                return WriteResult(
                    uri=str(target_file),
                    status="skipped_unchanged",
                    sha256=checksum,
                    size_bytes=len(payload),
                )

        tmp_file = target_dir / ".part-000.parquet.tmp"
        tmp_file.write_bytes(payload)
        os.replace(tmp_file, target_file)
        logger.info(
            "Wrote local Parquet atomically | table=%s batch_date=%s bytes=%d sha256=%s",
            table_name,
            batch_date,
            len(payload),
            checksum[:12],
        )
        return WriteResult(
            uri=str(target_file),
            status="written",
            sha256=checksum,
            size_bytes=len(payload),
        )

    def write_manifest(self, batch_date: str, manifest: dict[str, Any]) -> str:
        manifest_dir = self.base_dir / "manifests"
        manifest_dir.mkdir(parents=True, exist_ok=True)
        target_file = manifest_dir / f"manifest_{batch_date}.json"
        tmp_file = manifest_dir / f".manifest_{batch_date}.json.tmp"
        tmp_file.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        os.replace(tmp_file, target_file)
        return str(target_file)


class S3Storage:
    """Uploads date-partitioned Parquet objects to AWS S3 with retries and SHA-256 skip checks."""

    def __init__(
        self,
        bucket: str,
        prefix: str = "raw/ecommerce",
        region: str = "us-east-2",
        manifest_prefix: str = "_manifests",
        client: Any | None = None,
    ) -> None:
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.manifest_prefix = manifest_prefix.strip("/")
        self.region = region
        if client is not None:
            self._client = client
        else:
            retry_config = BotoConfig(
                region_name=region,
                connect_timeout=10,
                read_timeout=30,
                retries={"max_attempts": 5, "mode": "standard"},
            )
            self._client = boto3.client("s3", config=retry_config)

    def _get_remote_sha256(self, key: str) -> str | None:
        if not hasattr(self._client, "head_object"):
            return None
        try:
            response = self._client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            error_code = str(exc.response.get("Error", {}).get("Code", ""))
            if error_code in ("404", "NoSuchKey", "NotFound"):
                return None
            raise
        metadata = response.get("Metadata", {}) or {}
        return metadata.get("sha256")

    def write_table(
        self,
        table_name: str,
        batch_date: str,
        df: pd.DataFrame,
        force: bool = False,
    ) -> WriteResult:
        key = f"{self.prefix}/{table_name}/ingest_date={batch_date}/part-000.parquet"
        uri = f"s3://{self.bucket}/{key}"
        payload, checksum = _dataframe_to_parquet_bytes(df)

        if not force:
            remote_sha = self._get_remote_sha256(key)
            if remote_sha == checksum:
                logger.info(
                    "Skipping unchanged S3 object | uri=%s sha256=%s",
                    uri,
                    checksum[:12],
                )
                return WriteResult(
                    uri=uri,
                    status="skipped_unchanged",
                    sha256=checksum,
                    size_bytes=len(payload),
                )

        self._client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=payload,
            ContentType="application/octet-stream",
            Metadata={
                "sha256": checksum,
                "batch_date": batch_date,
                "table_name": table_name,
            },
        )
        logger.info(
            "Uploaded S3 Parquet object | uri=%s bytes=%d sha256=%s",
            uri,
            len(payload),
            checksum[:12],
        )
        return WriteResult(
            uri=uri,
            status="written",
            sha256=checksum,
            size_bytes=len(payload),
        )

    def write_manifest(self, batch_date: str, manifest: dict[str, Any]) -> str:
        key = f"{self.manifest_prefix}/manifest_{batch_date}.json"
        body = json.dumps(manifest, indent=2).encode("utf-8")
        self._client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
            Metadata={"batch_date": batch_date},
        )
        uri = f"s3://{self.bucket}/{key}"
        logger.info("Uploaded S3 manifest | uri=%s", uri)
        return uri
