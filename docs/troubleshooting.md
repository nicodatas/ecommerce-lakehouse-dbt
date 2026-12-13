# Troubleshooting Guide

Common operational issues encountered with DuckDB, dbt, AWS S3, Docker, and Airflow, along with how to diagnose and resolve them.

---

## 1. `.env` S3 Variables Interfering with `--target local`

- **Symptom:** Running `dbt build --target local` tries to download DuckDB `httpfs` or read `s3://...` because `dbt-core` automatically loads `.env` from the working directory.
- **Built-in safeguard:** `dbt_project/models/sources.yml` and `dbt_project/profiles.yml` inspect `target.name` first, ignoring `s3://` `DBT_RAW_PATH` and `*_s3.duckdb` paths whenever `--target local` is selected.
- **If you override env vars manually:** Unset `DBT_RAW_PATH` and `DUCKDB_PATH` in your shell or pass explicit local paths.

## 2. DuckDB File Lock Errors During Concurrent Runs

- **Symptom:** `IO Error: Could not set lock on file "...ecommerce.duckdb"` when running two dbt commands or Airflow tasks simultaneously.
- **Cause:** DuckDB is an embedded single-writer database; only one process can hold a write lock at a time.
- **Resolution:**
  - The Airflow DAG enforces `max_active_runs=1` to serialize daily/backfill runs.
  - Ensure no interactive DuckDB CLI or `audit.py` write session is open while `dbt build` runs (`audit.py` opens DuckDB in `read_only=True` mode when querying).

## 3. AWS S3 `403 Forbidden` or Region Mismatch Errors

- **Symptom:** `botocore.exceptions.ClientError: An error occurred (403) when calling the PutObject/HeadObject operation` or DuckDB `HTTP 400/403` when reading from S3.
- **Checklist:**
  1. Confirm `AWS_REGION` in `.env` matches your bucket's actual AWS region (e.g., `us-east-2`).
  2. Confirm your IAM policy allows `s3:ListBucket` on `raw/ecommerce/*` and `_manifests/*`, plus `s3:GetObject` and `s3:PutObject` on both prefixes. (Note: `head_object` requires `s3:GetObject`.)
  3. Confirm credentials are exported in the current shell session before running `dbt build --target s3`, since DuckDB `provider: credential_chain` reads process environment variables, `~/.aws/credentials`, or IAM roles.

## 4. Reprocessing a Partition When Files Are Skipped (`skipped_unchanged`)

- **Symptom:** Re-running `python -m ecommerce_lakehouse.ingest --batch-date 2026-11-02` logs `files_written=0, files_skipped=5`.
- **Cause:** SHA-256 checksum deduplication skips rewriting identical Parquet payloads to save I/O and S3 PUT calls.
- **Resolution:** Pass `--force` to overwrite target partitions unconditionally:
  ```bash
  uv run python -m ecommerce_lakehouse.ingest --mode local --batch-date 2026-11-02 --force
  ```

## 5. Resetting Local State or Forcing a Full Warehouse Rebuild

To wipe local data and rebuild all 3 batches from scratch:

```bash
rm -rf data
uv run python -m ecommerce_lakehouse.ingest --mode local --batch-date 2026-11-01
uv run dbt build --project-dir dbt_project --profiles-dir dbt_project --target local
```

To rebuild incremental models (`fct_orders`) from all existing raw partitions without deleting raw Parquet files:

```bash
uv run dbt build --project-dir dbt_project --profiles-dir dbt_project --target local --full-refresh
```

## 6. Resetting Isolated S3 Test Runs Without Touching Dev Data

- **Never run clean SCD Type 2 validation against `raw/ecommerce/`** if that prefix already contains multiple historical dates, because DuckDB's `ingest_date=*` glob will read future partitions during batch 1.
- Use the opt-in isolated S3 test (`RUN_S3_INTEGRATION_TESTS=1 uv run pytest -v -m s3_integration`) or pass `--s3-prefix test/runs/<run_id>/raw/ecommerce` to `ingest.py`. Manifests automatically isolate to `test/runs/<run_id>/_manifests/`.
- To clean up old test prefixes safely, configure an S3 Lifecycle expiration rule scoped strictly to `test/runs/` (e.g., expire after 1 day) or delete only `test/runs/` manually in the AWS Console.

## 7. SQLFluff Linting Failures

Run SQLFluff from the repository root (where `.sqlfluff` lives):

```bash
uv run sqlfluff lint dbt_project/models dbt_project/tests
```

Common rule triggers: always qualify columns in joins (`alias.column`), use lowercase SQL keywords/functions, and avoid SQL keywords (like `existing`) as table aliases.
