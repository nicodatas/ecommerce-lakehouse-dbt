# Data Model & Business Rules

This document describes the analytical data model built in DuckDB by dbt (`dbt_project/`), including table grains, keys, financial reconciliation rules, and SCD Type 2 semantics.

## Layered Architecture

| Layer | Schema | Materialization | Responsibility |
| :--- | :--- | :--- | :--- |
| **Raw** | `raw_ecommerce` (external Parquet) | Hive-partitioned Parquet (`ingest_date=YYYY-MM-DD/*.parquet`) | Immutable daily landing zone in AWS S3 or local disk, read via `read_parquet(..., hive_partitioning=true, union_by_name=true)`. |
| **Staging** | `main_staging` | `view` | Type casting (`DECIMAL(12, 2)` for all currency fields), string normalization, and version-aware deduplication (`ROW_NUMBER()`). |
| **Snapshots** | `snapshots` | `table` (SCD Type 2) | Tracks historical attribute changes for customers (`snap_customers`) using `strategy='check'`. |
| **Intermediate** | `main_intermediate` | `table` | Materialized order-level financial aggregation (`int_order_financials`) joining items and payments so downstream marts and tests avoid repeated S3/Parquet scans. |
| **Marts** | `main_marts` | `table` / `incremental` | Business-ready Star Schema (`fct_orders`, `fct_order_items`, `dim_customers`, `dim_products`, `mart_monthly_cohorts`). |
| **Audit** | `meta` | `table` | Execution observability log (`meta.pipeline_runs`) written by Python ingestion. |

---

## Star Schema Tables & Grains

### `main_marts.fct_orders` (Incremental Fact)
- **Grain:** 1 row per unique `order_id`.
- **Materialization:** `incremental`, `unique_key='order_id'`, `incremental_strategy='delete+insert'`.
- **Incremental Watermark:** Filters on `effective_ingest_date >= max(effective_ingest_date)` where:
  ```sql
  effective_ingest_date = greatest(
      o.ingest_date,
      coalesce(i.max_item_ingest_date, o.ingest_date),
      coalesce(p.max_payment_ingest_date, o.ingest_date)
  )
  ```
  Using `effective_ingest_date` instead of `orders.updated_at` ensures both **late-arriving orders** (historical `order_date` landing in a newer batch) and **late payment settlements** (new payment rows arriving without modifying `orders.updated_at`) are captured automatically.
- **Foreign Keys:** `customer_id -> dim_customers.customer_id`.

### `main_marts.fct_order_items` (Line-Item Fact)
- **Grain:** 1 row per unique `order_item_id`.
- **Purpose:** Enables product, category, discount, COGS, and gross-profit analysis over time without querying staging views.
- **Key Measures:** `quantity`, `unit_price_usd`, `gross_item_amount_usd`, `discount_usd`, `net_item_amount_usd`, `unit_cost_usd`, `estimated_cogs_usd`, `estimated_gross_profit_usd`.
- **Foreign Keys:** `order_id -> fct_orders.order_id`, `customer_id -> dim_customers.customer_id`, `product_id -> dim_products.product_id`.

### `snapshots.snap_customers` (SCD Type 2 History)
- **Grain:** 1 row per `(customer_id, version)` with validity interval `[dbt_valid_from, dbt_valid_to)`.
- **Strategy:** `check` on `['email', 'country', 'city', 'loyalty_tier']`.
- **Why `check` instead of `timestamp`:** Source systems often re-emit unchanged customer records with refreshed `updated_at` timestamps. Checking tracked columns prevents spurious SCD2 versions when no business attribute changed.

### `main_marts.dim_customers` (Current Customer Dimension)
- **Grain:** 1 active row per `customer_id`, sourced directly from `snap_customers where dbt_valid_to is null`.
- **Surrogate Key:** `customer_sk` (inherited from `snap_customers.dbt_scd_id`).
- **Enriched Metrics:** `total_orders`, `completed_orders`, `first_order_date`, `last_order_date`, `lifetime_revenue_usd` (completed orders), and `avg_order_value_usd`.

### `main_marts.dim_products` (Product Dimension)
- **Grain:** 1 row per `product_id`.
- **Enriched Metrics:** `unit_margin_usd`, `gross_margin_pct`, `completed_orders_count`, `total_units_sold`, `total_net_revenue_usd`, and `total_gross_profit_usd` aggregated from `fct_order_items`.

### `main_marts.mart_monthly_cohorts` (Retention Mart)
- **Grain:** 1 row per `(cohort_month, cohort_index)`.
- **Cohort Definition:** Month of a customer's **first completed order** (not `signup_date`, so non-purchasing signups do not dilute purchase retention).
- **Metrics:** `cohort_size`, `active_customers`, `retention_rate_pct`, `cohort_revenue_usd`.

---

## Financial Reconciliation Rules

All monetary columns use exact `DECIMAL(12, 2)` precision (no binary floating-point rounding drift).

Payment ledger events are aggregated per `order_id` by status:
- `captured_amount_usd`: sum of `amount_usd` where `payment_status = 'captured'`
- `authorized_amount_usd`: sum of `amount_usd` where `payment_status = 'authorized'` (pending hold, **not** collected cash)
- `refunded_amount_usd`: sum of `amount_usd` where `payment_status = 'refunded'`
- `net_collected_usd`: `captured_amount_usd - refunded_amount_usd`
- `primary_payment_method` & `latest_payment_status`: computed chronologically via `arg_max(..., paid_at)` (never alphabetical `max()`).
- `payment_diff_usd`: `net_collected_usd - order_total_usd`

`reconciliation_status` classification:
1. `cancelled_voided`: `order_status = 'cancelled'` and `abs(net_collected_usd) <= 0.01`
2. `refunded`: `order_status = 'refunded'` and `abs(net_collected_usd) <= 0.01`
3. `reconciled`: `abs(payment_diff_usd) <= 0.01`
4. `partial_or_pending`: `payment_diff_usd < -0.01`
5. `overpaid`: `payment_diff_usd > 0.01`
