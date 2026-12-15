# E-commerce Lakehouse Pipeline (AWS S3, DuckDB, dbt, Airflow)

[![Lakehouse CI](https://github.com/nicodatas/ecommerce-lakehouse-dbt/actions/workflows/ci.yml/badge.svg)](https://github.com/nicodatas/ecommerce-lakehouse-dbt/actions/workflows/ci.yml)

End-to-end batch data engineering pipeline that ingests Hive-partitioned Parquet into **AWS S3** (with an offline local fallback), transforms it into a tested **Star Schema** using **dbt + DuckDB**, tracks customer attribute history with **SCD Type 2 snapshots**, logs run-level audit metrics, orchestrates daily runs in **Apache Airflow**, and validates every commit via a 3-stage **GitHub Actions CI** workflow.

> **Data scope note:** The source dataset is deterministic synthetic e-commerce data (`seed=42`, batches `2026-11-01` through `2026-11-03`). It intentionally injects duplicate order headers, late-arriving orders, late payment settlements, refunds, cancellations, and unchanged customer re-emissions to verify real pipeline edge cases reproducibly at `$0` cost.

## Architecture

![E-Commerce Lakehouse Pipeline Architecture](assets/architecture-diagram.jpg)

## What this pipeline does

1. **Reliable Ingestion (`src/ecommerce_lakehouse/`):**
   - Validates schemas, non-null keys, ISO dates/timestamps, domain enums, numeric bounds, duplicate keys, and additive schema drift before writing.
   - Writes atomic Hive-partitioned Parquet (`ingest_date=YYYY-MM-DD/part-000.parquet`) to local disk or AWS S3 (`boto3` standard retries + timeouts).
   - Computes SHA-256 checksums to skip unchanged files on reruns (`--force` to override), persists JSON manifests locally and to `s3://<bucket>/_manifests/`, and logs execution metrics to DuckDB `meta.pipeline_runs`.
2. **Warehouse & Modeling (`dbt_project/`):**
   - Reads raw partitions via DuckDB `read_parquet(..., hive_partitioning=true, union_by_name=true)` with `credential_chain` S3 auth (`httpfs` + `aws` extensions).
   - **Staging views (`main_staging`):** exact `DECIMAL(12, 2)` monetary types and version-aware `ROW_NUMBER()` deduplication.
   - **SCD Type 2 snapshot (`snapshots.snap_customers`):** `strategy='check'` on `['email', 'country', 'city', 'loyalty_tier']`.
   - **Materialized intermediate table (`main_intermediate.int_order_financials`):** separates `captured`, `authorized`, `refunded`, and `voided` payments, computes chronological `arg_max(..., paid_at)` payment states, and tracks `effective_ingest_date` across orders, items, and payments.
   - **Star Schema marts (`main_marts`):** `fct_orders` (incremental `delete+insert` keyed on `effective_ingest_date`), `fct_order_items` (line-item revenue, COGS & gross profit), `dim_customers` (sourced from active `snap_customers`), `dim_products`, and `mart_monthly_cohorts`.
3. **Orchestration, Observability & CI (`dags/`, `audit.py`, `.github/workflows/ci.yml`):**
   - Apache Airflow TaskFlow DAG (`ingest_raw_batch` -> `dbt_run_staging` -> `dbt_snapshot` -> `dbt_run_marts` -> `dbt_test` -> `log_audit_summary`) with `max_active_runs=1`, timeouts, exponential backoff, and failure callbacks.
   - 3-stage CI: unit tests + SQLFluff -> multi-batch integration & data quality tests -> Docker builds for both `Dockerfile` and `Dockerfile.airflow` (including live `DagBag` import verification).

---

## Verified 3-Batch Execution Evidence (`2026-11-01` to `2026-11-03`)

### dbt Lineage Graph (`dbt docs`)

![dbt lineage graph](assets/dbt-lineage-graph.png)

### AWS S3 Partitioned Parquet (`us-east-2`)

Tested live against a private AWS S3 bucket using a least-privilege, prefix-scoped, TLS-only IAM policy (see [docs/aws-setup-guide.md](docs/aws-setup-guide.md)). The screenshot below was taken during the initial 2-batch S3 run (`2026-11-01` and `2026-11-02`); the 3-batch run adds `ingest_date=2026-11-03/` alongside `_manifests/`.

![AWS S3 partitioned Parquet folders](assets/aws-s3-partitions.png)

### Verified Metrics (`python -m ecommerce_lakehouse.audit`)

Running 3 consecutive batches (`2026-11-01` baseline with 3 stale duplicate orders, `2026-11-02` with 1 late-arriving order from `2026-10-25` + 1 late payment settlement for `ORD-000022`, and `2026-11-03`):

- **`main_marts.fct_orders`:** `521` rows / `521` unique `order_id`s (`$153,211.59` net collected USD)
  - Reconciliation breakdown: `411` `reconciled` | `47` `partial_or_pending` | `34` `cancelled_voided` (`$0.00` net) | `29` `refunded` (`$0.00` net) | `0` `overpaid`
- **`main_marts.fct_order_items`:** `1,023` line-item rows reconciled against `fct_orders`
- **`snapshots.snap_customers` (SCD Type 2):** `216` rows (`196` active + `20` closed historical versions across days 2–3; `0` phantom versions on unchanged re-emitted customers)
- **`main_marts.dim_customers`:** `196` active rows (with `customer_sk` from `snap_customers`)
- **`main_marts.dim_products`:** `34` products | **`main_marts.mart_monthly_cohorts`:** `27` cohort-period rows
- **`meta.pipeline_runs`:** `3` audited runs (`2,033`, `159`, `164` raw rows ingested; `3` duplicate orders flagged)
- **Automated Checks:** `100/100` `dbt build` nodes passing (`11` models, `1` snapshot, `88` data tests) | `20/20` `pytest` unit & integration tests passing | `sqlfluff` clean.

---

## Real Bugs Hit & Engineering Fixes

- **Payment accounting & alphabetical `max()`:** Early versions summed `amount_usd` across all payment statuses (treating refunds and uncaptured authorizations as collected cash) and used `max(payment_status)` instead of chronological ordering. Fixed with status-filtered aggregations (`net_collected_usd = captured - refunded`) and DuckDB `arg_max(..., paid_at)`.
- **Incremental watermark dropping late data:** Filtering `fct_orders` on `orders.updated_at >= max(updated_at)` silently dropped late-arriving historical orders and ignored late payment settlements. Replaced with `effective_ingest_date = greatest(order_ingest_date, item_ingest_date, payment_ingest_date)` and verified row-for-row parity against `--full-refresh`.
- **Disconnected SCD2 & spurious versions:** Switching `snap_customers` from `strategy='timestamp'` to `strategy='check'` prevented unchanged re-emitted customers from opening duplicate versions, and pointing `dim_customers` directly at `snap_customers where dbt_valid_to is null` connected the snapshot into the mart DAG.
- **DuckDB lock & `dbt` `.env` leakage:** Added `max_active_runs=1` to Airflow to prevent DuckDB write-lock collisions, switched S3 auth to DuckDB's native `credential_chain`, and made `sources.yml` / `profiles.yml` target-aware so local `.env` S3 variables never break `--target local`.

---

### Custom SQL Business-Rule Tests (`dbt_project/tests/`)

In addition to schema tests, 5 singular SQL tests guard against silent financial and modeling bugs:

- **`assert_order_payment_reconciliation.sql`:** Fails if a `completed` order's `net_collected_usd` diverges from `order_total_usd` by more than `0.01`, or if `refunded`/`cancelled` orders retain non-zero collected cash.
- **`assert_order_items_match_orders.sql`:** Fails if `fct_orders` has zero items or `net_items_usd` drifts from the sum of `fct_order_items` (catches fan-out joins or missing line items).
- **`assert_no_negative_order_amounts.sql`:** Fails if gross, net, shipping, or total order amounts go negative.
- **`assert_snap_customers_valid_scd2.sql`:** Fails if any `customer_id` lacks exactly 1 active row (`dbt_valid_to is null`), has inverted dates (`dbt_valid_from >= dbt_valid_to`), or has overlapping validity intervals.
- **`assert_cohort_retention_bounds.sql`:** Fails if `mart_monthly_cohorts` has duplicate `(cohort_month, cohort_index)` keys, negative indexes, retention outside `0–100%`, or `active_customers > cohort_size`.

---

## Implemented vs. Intentionally Deferred

| Capability | Status | Notes |
| :--- | :--- | :--- |
| AWS S3 Hive-partitioned Parquet + local fallback | **Implemented** | Atomic writes, SHA-256 skip checks, S3 `_manifests/` |
| Star Schema (`fct_orders`, `fct_order_items`, dims, cohorts) | **Implemented** | `DECIMAL(12, 2)`, incremental `delete+insert`, SCD2 `check` |
| Pre-write validation + 88 dbt tests + integration suite | **Implemented** | Covers 3 batches, idempotency, late data, schema evolution |
| Airflow TaskFlow DAG + Docker + 3-stage GitHub Actions CI | **Implemented** | Validates both `Dockerfile` and `Dockerfile.airflow` `DagBag` |
| DuckDB `meta.pipeline_runs` execution audit & CLI | **Implemented** | `uv run python -m ecommerce_lakehouse.audit` |
| AWS Glue Data Catalog / Spark / Redshift | **Deferred** | Omitted intentionally to stay `$0`/Free Tier (see [ADR-01 & ADR-02](docs/architecture-decisions.md)) |
| Streaming ingestion (Kafka / Kinesis) | **Deferred** | Batch daily SLA; no sub-minute latency requirement |

---

## Documentation

- [docs/data-model.md](docs/data-model.md): Star Schema grains, `DECIMAL(12, 2)` precision, SCD2 rules, and financial reconciliation logic
- [docs/architecture-decisions.md](docs/architecture-decisions.md): ADRs (DuckDB + S3 trade-offs, why Glue/Spark were deferred, incremental and Airflow design)
- [docs/data-quality.md](docs/data-quality.md): Validation rules, 88 dbt tests, integration tests, and execution auditing
- [docs/aws-setup-guide.md](docs/aws-setup-guide.md): Step-by-step AWS S3 Free Tier + prefix-scoped, TLS-only IAM setup and cleanup
- [docs/troubleshooting.md](docs/troubleshooting.md): Practical runbook for DuckDB locks, `.env` isolation, S3 errors, and reprocessing

---

## How to Run

### 1. Local Mode (Zero AWS Account Required)

```bash
uv sync --all-extras

# Unit tests + SQL linting
uv run pytest -v -m "not integration"
uv run sqlfluff lint dbt_project/models dbt_project/tests

# End-to-end integration test suite (3 batches, idempotency, late data, SCD2, schema evolution)
uv run pytest -v -m integration

# Run 3 consecutive batches locally & inspect execution audit
for d in 2026-11-01 2026-11-02 2026-11-03; do
  uv run python -m ecommerce_lakehouse.ingest --mode local --batch-date "$d"
  uv run dbt build --project-dir dbt_project --profiles-dir dbt_project --target local
done

uv run python -m ecommerce_lakehouse.audit --db-path data/warehouse/ecommerce.duckdb
uv run dbt docs generate --project-dir dbt_project --profiles-dir dbt_project --target local
```

### 2. AWS S3 Mode

Follow [docs/aws-setup-guide.md](docs/aws-setup-guide.md) to configure your private S3 bucket, least-privilege IAM policy, and `.env` file, then run with `--mode s3` and `--target s3`.

### 3. Docker & Airflow

```bash
# Run containerized multi-batch pipeline
docker compose up --build lakehouse-pipeline

# Launch local Airflow UI on http://localhost:8080 (metadata persisted in named volume)
docker compose --profile orchestration up --build airflow
```

## Author

Nicolas Romero - [GitHub](https://github.com/nicodatas) | [LinkedIn](https://linkedin.com/in/nicolasromero-data)
