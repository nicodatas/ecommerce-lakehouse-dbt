from pathlib import Path
import pytest

from ecommerce_lakehouse.config import PipelineConfig, load_config


def test_load_config_defaults_to_local(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PIPELINE_MODE", raising=False)
    monkeypatch.delenv("S3_BUCKET", raising=False)
    cfg = load_config()
    assert isinstance(cfg, PipelineConfig)
    assert cfg.mode == "local"
    assert cfg.data_dir == Path("data")
    assert cfg.s3_prefix == "raw/ecommerce"


def test_load_config_s3_requires_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("S3_BUCKET", raising=False)
    with pytest.raises(ValueError, match="S3_BUCKET"):
        load_config(mode="s3")


def test_load_config_s3_with_bucket_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("S3_BUCKET", "nicolas-lakehouse-demo")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    cfg = load_config(mode="s3")
    assert cfg.mode == "s3"
    assert cfg.s3_bucket == "nicolas-lakehouse-demo"
    assert cfg.aws_region == "us-east-1"


def test_load_config_rejects_invalid_mode() -> None:
    with pytest.raises(ValueError, match="Unsupported pipeline mode"):
        load_config(mode="gcs")
