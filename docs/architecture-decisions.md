# Architecture Decision Records (ADRs)

Key technical decisions made in this project, along with trade-offs and the conditions under which a production team would evolve them.

---

## ADR-01: DuckDB + AWS S3 Instead of Redshift, Snowflake, or Spark

- **Context:** The pipeline needs real cloud object storage integration (AWS S3 + least-privilege IAM) while remaining 100% reproducible locally and in GitHub Actions CI at `$0` recurring cost.
- **Decision:** Land partitioned Parquet in AWS S3 (with a local disk fallback) and execute analytical SQL transformations in DuckDB via `dbt-duckdb` (`httpfs` + `aws` extensions).
- **Why not Spark / Redshift / Snowflake:**
  - At batch sizes under tens of millions of rows per day, DuckDB processes columnar Parquet in seconds on a single node without cluster startup overhead or idle cloud warehouse bills.
  - Adding Spark or Kubernetes here would introduce infrastructure complexity without a throughput bottleneck to justify it.
- **When to revisit:** When daily raw volume exceeds single-node memory/disk limits (hundreds of GBs per batch), when concurrent BI users require multi-writer concurrency, or when streaming sub-minute SLAs are introduced.

---

## ADR-02: Intentionally Deferring AWS Glue Data Catalog

- **Context:** Evaluated whether adding an AWS Glue Crawler and Glue Data Catalog on top of the S3 raw layer provides meaningful technical value.
- **Decision:** Do **not** add AWS Glue Data Catalog in the current architecture.
- **Rationale:**
  - AWS Glue Crawlers bill at `$0.44 / DPU-hour` (10-minute minimum per run) and are **outside AWS Free Tier**, breaking the zero/low-cost constraint.
  - DuckDB reads Hive-partitioned Parquet directly from S3 with `read_parquet(..., hive_partitioning=true, union_by_name=true)` and does not require Glue Catalog for plain Parquet files.
  - Schema governance and metadata discovery are already handled by Python pre-write validation (`validate_batch_detailed`), dbt `sources.yml`, and `dbt docs`.
- **When to revisit:** If multiple query engines (e.g., Amazon Athena, EMR/Spark, Redshift Spectrum) need to share a central metastore or if the raw layer migrates to Apache Iceberg tables.

---

## ADR-03: `effective_ingest_date` Watermark Over `orders.updated_at`

- **Context:** Filtering `fct_orders` incrementally on `orders.updated_at >= max(updated_at)` silently drops late-arriving orders with historical timestamps and ignores late payment settlements that do not update the `orders` header.
- **Decision:** Compute `effective_ingest_date = greatest(order_ingest_date, max_item_ingest_date, max_payment_ingest_date)` in `int_order_financials` and drive incremental filtering off `effective_ingest_date`.
- **Trade-off:** Re-running a partition date reprocesses all orders touched by that day's ingestion across all three tables via `delete+insert` on `order_id`, guaranteeing parity with `--full-refresh` at negligible compute cost.

---

## ADR-04: SCD Type 2 `check` Strategy and Snapshot-Backed `dim_customers`

- **Context:** Using `strategy='timestamp'` on `updated_at` caused spurious historical versions whenever unchanged customer records were re-emitted with a newer timestamp. Leaving `dim_customers` pointed at `stg_customers` disconnected `snap_customers` from downstream marts.
- **Decision:** Configure `snap_customers` with `strategy='check'` over `['email', 'country', 'city', 'loyalty_tier']` and source `dim_customers` directly from `snap_customers where dbt_valid_to is null`.

---

## ADR-05: Materializing `intermediate` as a Table + Hive Partitioning

- **Context:** Keeping both `staging` and `intermediate` as views forces DuckDB to re-read every raw Parquet file from S3/disk and re-execute `ROW_NUMBER()` deduplication across every downstream mart and every dbt test.
- **Decision:** Keep `staging` as lightweight views, materialize `int_order_financials` as a `table`, and read raw Parquet via `read_parquet(..., hive_partitioning=true, union_by_name=true)`.
- **Benefit:** Eliminates redundant S3 `GET` requests during mart builds and dbt tests while enabling partition pruning and safe additive schema evolution.

---

## ADR-06: Airflow TaskFlow Python + Explicit dbt CLI Tasks with `max_active_runs=1`

- **Context:** Calling an installed Python package via `BashOperator` loses structured tracebacks and XCom metrics, while allowing concurrent DAG runs against an embedded DuckDB file causes write-lock failures.
- **Decision:** Use Airflow TaskFlow `@task` for `ingest_raw_batch` and `log_audit_summary`, explicit layer-scoped `BashOperator` commands for dbt (`--select staging`, `dbt snapshot`, `--select intermediate marts`, `dbt test`), and enforce `max_active_runs=1`.
- **Why not `astronomer-cosmos`:** Avoids extra dependency weight in local Docker while keeping explicit control over task order (`staging -> snapshot -> marts -> test`).

---

## ADR-07: DuckDB `credential_chain` Secret Instead of Static Profile Keys

- **Context:** Hardcoding `env_var('AWS_ACCESS_KEY_ID', '')` in `profiles.yml` breaks IAM Roles, AWS SSO, and STS temporary session tokens (`AWS_SESSION_TOKEN`).
- **Decision:** Configure `profiles.yml` `s3` target with DuckDB's native `secrets` (`type: s3`, `provider: credential_chain`) using the `httpfs` and `aws` extensions, and enforce target-aware path resolution in `sources.yml` so `.env` S3 variables never leak into `--target local` runs.
