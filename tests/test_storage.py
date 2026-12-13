from io import BytesIO
from pathlib import Path

from botocore.exceptions import ClientError
import pandas as pd

from ecommerce_lakehouse.storage import LocalStorage, S3Storage


class _FakeS3Client:
    def __init__(self) -> None:
        self.puts: list[dict] = []
        self.objects: dict[str, dict] = {}

    def head_object(self, Bucket: str, Key: str) -> dict:
        if Key not in self.objects:
            raise ClientError(
                {"Error": {"Code": "404", "Message": "Not Found"}},
                "HeadObject",
            )
        return {"Metadata": dict(self.objects[Key].get("Metadata", {}))}

    def put_object(self, **kwargs: object) -> dict:
        self.puts.append(dict(kwargs))
        self.objects[str(kwargs["Key"])] = dict(kwargs)
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}


def test_local_storage_writes_atomically_and_skips_unchanged(tmp_path: Path) -> None:
    storage = LocalStorage(base_dir=tmp_path)
    df = pd.DataFrame({"order_id": ["ORD-000001"], "amount_usd": [49.99]})

    res1 = storage.write_table("orders", "2026-11-01", df)
    res2 = storage.write_table("orders", "2026-11-01", df)
    res3 = storage.write_table("orders", "2026-11-01", df, force=True)

    expected = tmp_path / "raw" / "ecommerce" / "orders" / "ingest_date=2026-11-01" / "part-000.parquet"
    assert Path(res1.uri) == expected
    assert res1.status == "written"
    assert res2.status == "skipped_unchanged"
    assert res3.status == "written"
    assert res1.sha256 == res2.sha256 == res3.sha256
    assert len(list(expected.parent.glob("*.parquet"))) == 1
    assert not (expected.parent / ".part-000.parquet.tmp").exists()
    loaded = pd.read_parquet(expected)
    pd.testing.assert_frame_equal(loaded, df)


def test_s3_storage_uploads_parquet_skips_unchanged_and_writes_manifest() -> None:
    fake_client = _FakeS3Client()
    storage = S3Storage(
        bucket="nicolas-lakehouse-bucket",
        prefix="raw/ecommerce",
        region="us-east-2",
        client=fake_client,
    )
    df = pd.DataFrame({"customer_id": ["CUST-0001"], "loyalty_tier": ["gold"]})

    res1 = storage.write_table("customers", "2026-11-01", df)
    res2 = storage.write_table("customers", "2026-11-01", df)
    res3 = storage.write_table("customers", "2026-11-01", df, force=True)

    assert res1.uri == "s3://nicolas-lakehouse-bucket/raw/ecommerce/customers/ingest_date=2026-11-01/part-000.parquet"
    assert res1.status == "written"
    assert res2.status == "skipped_unchanged"
    assert res3.status == "written"
    assert len(fake_client.puts) == 2

    call = fake_client.puts[0]
    assert call["Bucket"] == "nicolas-lakehouse-bucket"
    assert call["Metadata"]["sha256"] == res1.sha256
    loaded = pd.read_parquet(BytesIO(call["Body"]))
    pd.testing.assert_frame_equal(loaded, df)

    manifest_uri = storage.write_manifest("2026-11-01", {"batch_date": "2026-11-01"})
    assert manifest_uri == "s3://nicolas-lakehouse-bucket/_manifests/manifest_2026-11-01.json"
    assert "_manifests/manifest_2026-11-01.json" in fake_client.objects

    isolated = S3Storage(
        bucket="nicolas-lakehouse-bucket",
        prefix="test/runs/run-1/raw/ecommerce",
        manifest_prefix="test/runs/run-1/_manifests",
        region="us-east-2",
        client=fake_client,
    )
    iso_manifest = isolated.write_manifest("2026-11-01", {"batch_date": "2026-11-01"})
    assert iso_manifest == "s3://nicolas-lakehouse-bucket/test/runs/run-1/_manifests/manifest_2026-11-01.json"
    assert "test/runs/run-1/_manifests/manifest_2026-11-01.json" in fake_client.objects
