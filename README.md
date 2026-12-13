# E-commerce Lakehouse Pipeline (AWS S3, DuckDB, dbt, Airflow)

Batch data pipeline built to practice cloud-backed ingestion, dimensional modeling, and automated data quality checks without paying for a managed warehouse.

The pipeline writes partitioned Parquet files to **AWS S3** (or local disk when running offline / in CI), transforms them into a star schema with **dbt + DuckDB**, tracks customer tier changes with **SCD Type 2 snapshots**, and wires the daily workflow into an **Apache Airflow** DAG.

> **Note on data:** The source dataset is synthetic and deterministic (`seed=42`, two batches: `2026-11-01` and `2026-11-02`). It was built to test specific edge cases like duplicate order events, partial payments, and changing customer attributes rather than to represent real business numbers.

## Architecture

![Architecture diagram](assets/architecture-diagram.jpg)

## What this pipeline does

1. **Ingestion (`src/ecommerce_lakehouse/`)**: generates 5 relational tables (`customers`, `products`, `orders`, `order_items`, `payments`), runs basic schema/null validation, and writes Hive-partitioned Parquet (`ingest_date=YYYY-MM-DD/part-000.parquet`) to either local disk or AWS S3 via `boto3`. Re-running a date overwrites that partition cleanly.
2. **Staging (`dbt_project/models/staging/`)**: reads the partitioned Parquet files directly from S3 (via DuckDB `httpfs`) or local disk, normalizes types, and deduplicates raw orders with `ROW_NUMBER()` ordered by `updated_at DESC, ingest_date DESC`.
3. **SCD Type 2 Snapshot (`dbt_project/snapshots/snap_customers.sql`)**: tracks changes to `loyalty_tier` across batches using `dbt_valid_from` and `dbt_valid_to`.
4. **Intermediate & Marts (`models/intermediate/`, `models/marts/`)**:
   - `int_order_financials`: reconciles order item totals against captured payments (`reconciled`, `partial_or_pending`, `overpaid`).
   - `fct_orders`: incremental fact table (`delete+insert` on `order_id`).
   - `dim_customers`, `dim_products`: customer LTV / AOV and product gross margin dimensions.
   - `mart_monthly_cohorts`: monthly customer retention and revenue by signup cohort.
5. **Orchestration & CI (`dags/`, `.github/workflows/ci.yml`)**: Airflow DAG running `ingest -> staging -> snapshot -> marts -> test`, plus GitHub Actions running `pytest`, a 2-batch `dbt build`, `sqlfluff`, and a Docker build on every push.

## Evidence from real runs

### dbt Lineage Graph (`dbt docs`)

![dbt lineage graph](assets/dbt-lineage-graph.png)

### AWS S3 Partitioned Parquet (`us-east-2`)

Tested live against an AWS Free Tier bucket with a least-privilege IAM user restricted to that single bucket prefix (setup steps in [docs/aws-setup-guide.md](docs/aws-setup-guide.md)).

![AWS S3 partitioned Parquet folders](assets/aws-s3-partitions.png)

### Verified 2-batch numbers (`2026-11-01` + `2026-11-02`)

Batch 1 lands 453 raw order rows (including 3 intentional stale duplicates). Batch 2 adds 35 new orders, 8 new customers, and 10 customer `loyalty_tier` updates.

- `main_marts.fct_orders`: **485** rows / **485** unique `order_id`s (`$140,664.26` completed-order revenue; 406 `reconciled`, 79 `partial_or_pending`, 0 `overpaid`)
- `snapshots.snap_customers`: **198** rows (**188** active + **10** closed historical records)
- `main_marts.dim_customers`: **188** rows | `main_marts.dim_products`: **32** rows
- `main_marts.mart_monthly_cohorts`: **7** monthly cohorts (**26** cohort-period rows)
- Checks: **54/54** `dbt build` nodes passing (both `--target local` and `--target s3`), **12/12** `pytest` tests passing, `sqlfluff` lint clean.

## Bugs Hit & Trade-offs

A few real issues I ran into while building and testing this, and how I fixed them:

- **Airflow DAG task order broke on a clean database:** Initially I put `dbt_snapshot` right after `ingest_raw_batch` and before `dbt_run`. On a brand-new DuckDB file, `snap_customers` failed because it selects from `stg_customers`, which hadn't been built yet. Splitting the DAG into `ingest_raw_batch >> dbt_run_staging >> dbt_snapshot >> dbt_run_marts >> dbt_test` fixed the dependency order and kept `dim_customers` reading fresh snapshot data.
- **Relative paths and Docker volume shadowing:** `dbt_project/profiles.yml` originally pointed to `../data/warehouse/...`, which worked when running dbt from inside `dbt_project/` but failed when invoked from the repo root with `--project-dir dbt_project`. On top of that, mounting `./data:/app/data` in `docker-compose.yml` shadowed the `/app/data/warehouse` folder created during image build. I standardized paths relative to the repo root and made `ingest.py` ensure the warehouse parent directory exists at runtime.
- **Incremental watermark on an empty table & SQLFluff rules:** In `fct_orders`, filtering `updated_at >= (select max(updated_at) from {{ this }})` returns `NULL` if the table is ever empty, silently dropping rows. Wrapping it with `coalesce(max(curr.updated_at), timestamp '1900-01-01')` and qualifying all column aliases fixed both the edge case and SQLFluff `RF02`/`RF03`/`RF04` warnings.
- **Why DuckDB + S3 instead of Redshift/Snowflake:** My AWS Free Tier expires soon and I wanted a project anyone can clone and run for `$0` locally (`--mode local`) while still proving real S3 + IAM + `httpfs` integration (`--mode s3`). DuckDB handles analytical Parquet queries fast enough for this scale without leaving idle cloud instances running.

## Project layout

```text
ecommerce-lakehouse-dbt/
├── src/ecommerce_lakehouse/   # config, synthetic generator, local/S3 storage, ingest CLI
├── dbt_project/               # profiles (local + s3), staging, intermediate, marts, snapshot, tests
├── dags/                      # Airflow DAG (ecommerce_pipeline_dag.py)
├── tests/                     # pytest suite (config, generator, mocked S3, CLI, DAG integrity)
├── assets/                    # architecture diagram, dbt lineage, S3 screenshot
├── docs/aws-setup-guide.md    # S3 bucket + least-privilege IAM policy walkthrough
├── Dockerfile                 # pipeline container
├── Dockerfile.airflow         # Airflow image with dbt-duckdb and package installed
├── docker-compose.yml
└── .github/workflows/ci.yml   # pytest + 2-batch dbt build + sqlfluff + docker build
```

## How to run

### Local mode (no AWS account needed)

```bash
uv sync --all-extras
uv run pytest -v

uv run python -m ecommerce_lakehouse.ingest --mode local --batch-date 2026-11-01
uv run dbt build --project-dir dbt_project --profiles-dir dbt_project

uv run python -m ecommerce_lakehouse.ingest --mode local --batch-date 2026-11-02
uv run dbt build --project-dir dbt_project --profiles-dir dbt_project

uv run sqlfluff lint dbt_project/models dbt_project/tests
uv run dbt docs generate --project-dir dbt_project --profiles-dir dbt_project
```

### AWS S3 mode

Follow [docs/aws-setup-guide.md](docs/aws-setup-guide.md) to set up the bucket and IAM user, copy `.env.example` to `.env`, and run:

```bash
# Linux / macOS (see docs/aws-setup-guide.md for PowerShell)
set -a && source .env && set +a
export PIPELINE_MODE=s3
export DBT_TARGET=s3
export DBT_RAW_PATH="s3://${S3_BUCKET}/${S3_PREFIX}"
export DUCKDB_PATH="data/warehouse/ecommerce_s3.duckdb"

uv run python -m ecommerce_lakehouse.ingest --mode s3 --batch-date 2026-11-01
uv run dbt build --project-dir dbt_project --profiles-dir dbt_project --target s3

uv run python -m ecommerce_lakehouse.ingest --mode s3 --batch-date 2026-11-02
uv run dbt build --project-dir dbt_project --profiles-dir dbt_project --target s3
```

### Docker

```bash
# Full 2-batch pipeline in container
docker compose up --build lakehouse-pipeline

# Optional: Airflow UI on http://localhost:8080
docker compose --profile orchestration up airflow
```

## Author

Nicolas Romero - [GitHub](https://github.com/nicodatas) | [LinkedIn](https://linkedin.com/in/nicolasromero-data)
