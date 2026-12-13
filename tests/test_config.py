from pathlib import Path
import pytest

from ecommerce_lakehouse.config import PipelineConfig, load_config


def test_load_config_defaults_to_local(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PIPELINE_MODE", raising=False)
    monkeypatch.delenv("S3_BUCKET", raising=False)
    monkeypatch.delenv("DBT_RAW_PATH", raising=False)
    cfg = load_config()
    assert isinstance(cfg, PipelineConfig)
    assert cfg.mode == "local"
    assert cfg.data_dir == Path("data")
    assert cfg.s3_prefix == "raw/ecommerce"
    assert cfg.dbt_raw_path == "data/raw/ecommerce"


def test_load_config_s3_requires_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("S3_BUCKET", raising=False)
    monkeypatch.delenv("DBT_RAW_PATH", raising=False)
    with pytest.raises(ValueError, match="S3_BUCKET"):
        load_config(mode="s3")


def test_load_config_s3_with_bucket_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("S3_BUCKET", "nicolas-lakehouse-demo")
    monkeypatch.setenv("AWS_REGION", "us-east-2")
    monkeypatch.delenv("DBT_RAW_PATH", raising=False)
    cfg = load_config(mode="s3")
    assert cfg.mode == "s3"
    assert cfg.s3_bucket == "nicolas-lakehouse-demo"
    assert cfg.aws_region == "us-east-2"
    assert cfg.dbt_raw_path == "s3://nicolas-lakehouse-demo/raw/ecommerce"


def test_load_config_rejects_mismatched_dbt_raw_path(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PIPELINE_MODE", "s3")
    monkeypatch.setenv("S3_BUCKET", "nicolas-lakehouse-demo")
    monkeypatch.setenv("DBT_RAW_PATH", "data/raw/ecommerce")
    with pytest.raises(ValueError, match="Inconsistent configuration"):
        load_config()

    monkeypatch.setenv("PIPELINE_MODE", "local")
    monkeypatch.setenv("DBT_RAW_PATH", "s3://nicolas-lakehouse-demo/raw/ecommerce")
    with pytest.raises(ValueError, match="Inconsistent configuration"):
        load_config()

    # Explicit CLI mode override gracefully ignores opposite-backend env DBT_RAW_PATH
    cfg = load_config(mode="local")
    assert cfg.dbt_raw_path == "data/raw/ecommerce"


def test_load_config_derives_isolated_manifest_prefix_for_test_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("S3_BUCKET", "nicolas-lakehouse-demo")
    monkeypatch.delenv("DBT_RAW_PATH", raising=False)
    monkeypatch.delenv("S3_MANIFEST_PREFIX", raising=False)

    dev_cfg = load_config(mode="s3")
    assert dev_cfg.s3_manifest_prefix == "_manifests"

    test_cfg = load_config(mode="s3", s3_prefix="test/runs/20261213_abc/raw/ecommerce")
    assert test_cfg.s3_manifest_prefix == "test/runs/20261213_abc/_manifests"
    assert test_cfg.dbt_raw_path == "s3://nicolas-lakehouse-demo/test/runs/20261213_abc/raw/ecommerce"


def test_load_config_rejects_invalid_mode() -> None:
    with pytest.raises(ValueError, match="Unsupported pipeline mode"):
        load_config(mode="gcs")
