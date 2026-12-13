# Data Quality & Testing Strategy

Data quality is enforced across four defense-in-depth layers: pre-write Python validation, dbt schema and business-rule tests, multi-batch integration tests, and DuckDB execution auditing.

---

## 1. Pre-Write Ingestion Validation (`src/ecommerce_lakehouse/generator.py`)

Before any Parquet file is written locally or uploaded to AWS S3, `validate_batch_detailed()` enforces:
- **Table & column completeness:** All 5 required tables present, non-empty, with all required columns.
- **Additive schema drift detection:** Extra columns are permitted (to support schema evolution with `union_by_name=true`) and logged as explicit warnings.
- **Non-null key checks:** Primary keys, foreign keys, dates, timestamps, and monetary fields cannot be null.
- **ISO date & timestamp parsing:** `signup_date`, `order_date`, `ingest_date`, `updated_at`, and `paid_at` must parse cleanly.
- **Domain enums:** `loyalty_tier`, `orders.status`, and `payments.payment_status` are checked against allowed sets.
- **Business bounds:**
  - `payments.amount_usd >= 0`
  - `orders.shipping_usd >= 0`
  - `order_items.quantity > 0`
  - `0 <= order_items.discount_usd <= (quantity * unit_price_usd) + 0.01`
  - `products.unit_price_usd > 0` and `products.unit_cost_usd >= 0`
- **Duplicate detection:** Counts raw duplicate business keys per table (e.g., 3 intentional stale duplicate `order_id`s in batch 1) and records them in both the JSON manifest and `meta.pipeline_runs`.

---

## 2. dbt Automated Tests (`dbt_project/`)

### Generic Schema & Referential Integrity Tests
- **Staging (`_stg__models.yml`):** `unique` and `not_null` on all primary keys, `accepted_values` on status/tier enums, and `relationships` verifying:
  - `stg_orders.customer_id -> stg_customers.customer_id`
  - `stg_order_items.order_id -> stg_orders.order_id`
  - `stg_order_items.product_id -> stg_products.product_id`
  - `stg_payments.order_id -> stg_orders.order_id`
- **Intermediate (`_int__models.yml`):** `unique`/`not_null` on `order_id`, `not_null` on `effective_ingest_date` and `net_collected_usd`, `accepted_values` on `reconciliation_status`.
- **Marts (`_marts__models.yml`):** `unique`/`not_null` on `fct_orders.order_id`, `fct_order_items.order_item_id`, `dim_customers.customer_sk` & `customer_id`, `dim_products.product_id`, plus `relationships` across the Star Schema.

### Custom Singular SQL Assertions (`dbt_project/tests/`)
| Test File | Invariant Enforced |
| :--- | :--- |
| `assert_no_negative_order_amounts.sql` | No negative gross, net, shipping, or total amounts in `fct_orders`. |
| `assert_order_payment_reconciliation.sql` | Every `completed` order reconciles `net_collected_usd` to `order_total_usd` within `$0.01`, and every `refunded` or `cancelled` order holds `$0.00` net collected cash. |
| `assert_order_items_match_orders.sql` | Every order in `fct_orders` has `item_line_count > 0` and `net_items_usd` matching summed `fct_order_items.net_item_amount_usd` within `$0.01`. |
| `assert_snap_customers_valid_scd2.sql` | Every `customer_id` has exactly 1 active row (`dbt_valid_to is null`), every closed row satisfies `dbt_valid_from < dbt_valid_to`, and no two validity windows overlap. |
| `assert_cohort_retention_bounds.sql` | `(cohort_month, cohort_index)` is unique, `0 <= retention_rate_pct <= 100`, and `active_customers <= cohort_size`. |

---

## 3. Python Unit & Integration Tests (`tests/`)

- **Unit tests (`pytest -m "not integration"`):** Config validation, deterministic batch generation, validation rejection rules, atomic writes, SHA-256 skip-if-unchanged + `--force`, mocked S3 uploads & `_manifests/` persistence, audit logging, and Airflow DAG structure.
- **Integration tests (`tests/test_pipeline_integration.py`):**
  1. Runs 3 consecutive daily batches (`2026-11-01` through `2026-11-03`) with incremental `dbt build` after each batch.
  2. Re-runs `2026-11-02` to verify SHA-256 skip-if-unchanged (`files_written=0, files_skipped=5`) and idempotent warehouse counts.
  3. Verifies the late-arriving order (`2026-10-25`) and late payment settlement (`ORD-000022`) are captured incrementally and that `fct_orders` matches a `--full-refresh` run row-for-row.
  4. Verifies SCD Type 2 closed history count (`20`) and zero phantom versions on unchanged re-emitted customers.
  5. Verifies additive schema evolution (`promo_code` column added to day-2 Parquet partition) builds cleanly via `union_by_name=true`.

---

## 4. Pipeline Execution Observability (`meta.pipeline_runs` & `audit.py`)

Every ingestion run writes a JSON manifest (local `data/manifests/` and S3 `_manifests/` in S3 mode) and inserts an execution row into DuckDB `meta.pipeline_runs` tracking `run_id`, `batch_date`, `mode`, `started_at_utc`, `duration_seconds`, `status`, `total_rows_ingested`, `duplicate_orders_detected`, `files_written`, `files_skipped`, and `error_message`.

Inspect recent runs and current mart metrics at any time:

```bash
uv run python -m ecommerce_lakehouse.audit --db-path data/warehouse/ecommerce.duckdb
```
