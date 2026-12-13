from io import BytesIO
from pathlib import Path

import pandas as pd

from ecommerce_lakehouse.storage import LocalStorage, S3Storage


class _FakeS3Client:
    def __init__(self) -> None:
        self.puts: list[dict] = []

    def put_object(self, **kwargs: object) -> dict:
        self.puts.append(dict(kwargs))
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}


def test_local_storage_writes_partitioned_parquet_idempotently(tmp_path: Path) -> None:
    storage = LocalStorage(base_dir=tmp_path)
    df = pd.DataFrame({"order_id": ["ORD-000001"], "amount_usd": [49.99]})

    uri1 = storage.write_table("orders", "2026-11-01", df)
    uri2 = storage.write_table("orders", "2026-11-01", df)

    expected = tmp_path / "raw" / "ecommerce" / "orders" / "ingest_date=2026-11-01" / "part-000.parquet"
    assert Path(uri1) == expected
    assert Path(uri2) == expected
    assert len(list(expected.parent.glob("*.parquet"))) == 1
    loaded = pd.read_parquet(expected)
    pd.testing.assert_frame_equal(loaded, df)


def test_s3_storage_uploads_valid_parquet_to_partitioned_key() -> None:
    fake_client = _FakeS3Client()
    storage = S3Storage(
        bucket="nicolas-lakehouse-bucket",
        prefix="raw/ecommerce",
        region="us-east-1",
        client=fake_client,
    )
    df = pd.DataFrame({"customer_id": ["CUST-0001"], "loyalty_tier": ["gold"]})

    uri = storage.write_table("customers", "2026-11-01", df)

    assert uri == "s3://nicolas-lakehouse-bucket/raw/ecommerce/customers/ingest_date=2026-11-01/part-000.parquet"
    assert len(fake_client.puts) == 1
    call = fake_client.puts[0]
    assert call["Bucket"] == "nicolas-lakehouse-bucket"
    assert call["Key"] == "raw/ecommerce/customers/ingest_date=2026-11-01/part-000.parquet"
    loaded = pd.read_parquet(BytesIO(call["Body"]))
    pd.testing.assert_frame_equal(loaded, df)
