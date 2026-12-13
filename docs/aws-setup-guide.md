# AWS S3 Free Tier & Least-Privilege IAM Setup Guide

This guide walks through connecting the pipeline to a real **AWS S3** bucket using a least-privilege IAM user (`$0` within AWS Free Tier — 3 batches total under 300 KB), running `dbt build --target s3` via DuckDB's `credential_chain`, and cleaning up resources safely afterward.

---

## Step 1: Create a Private S3 Bucket

1. Open the AWS Console -> **S3** -> **Create bucket**.
2. **AWS Region:** Select your preferred region (for example, `us-east-2` US East Ohio) and note the exact region code for `.env`.
3. **Bucket name:** Choose a globally unique lowercase name (e.g., `nicolas-ecommerce-lakehouse-2026`).
4. Keep **Block all public access** enabled and default server-side encryption (SSE-S3) enabled.
5. Click **Create bucket**.

---

## Step 2: Create a Least-Privilege IAM Policy & User

Never use AWS root account credentials. Create a dedicated programmatic IAM user scoped **strictly** to the lakehouse prefixes (`raw/ecommerce/*` and `_manifests/*`) over HTTPS only:

1. Open **IAM** -> **Policies** -> **Create policy** -> **JSON** tab.
2. Paste the policy below, replacing `YOUR-BUCKET-NAME` with your exact bucket name:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListOnlyLakehousePrefixes",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::YOUR-BUCKET-NAME",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["raw/ecommerce/*", "_manifests/*", "test/runs/*"]
        }
      }
    },
    {
      "Sid": "ReadWriteOnlyLakehousePrefixes",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": [
        "arn:aws:s3:::YOUR-BUCKET-NAME/raw/ecommerce/*",
        "arn:aws:s3:::YOUR-BUCKET-NAME/_manifests/*",
        "arn:aws:s3:::YOUR-BUCKET-NAME/test/runs/*"
      ]
    },
    {
      "Sid": "EnforceTLSOnly",
      "Effect": "Deny",
      "Action": "s3:*",
      "Resource": [
        "arn:aws:s3:::YOUR-BUCKET-NAME",
        "arn:aws:s3:::YOUR-BUCKET-NAME/*"
      ],
      "Condition": {
        "Bool": {
          "aws:SecureTransport": "false"
        }
      }
    }
  ]
}
```

> **Security notes:** `s3:DeleteObject` is intentionally omitted so the ingestion user cannot delete historical data. `s3:GetObject` also authorizes `HeadObject` calls used for SHA-256 skip-if-unchanged checks.

3. Save the policy as `EcommerceLakehouseS3Only`.
4. Go to **IAM** -> **Users** -> **Create user** (e.g., `ecommerce-lakehouse-bot`) -> **Attach policies directly** -> select `EcommerceLakehouseS3Only`.
5. Open the user -> **Security credentials** -> **Create access key** -> **Local code** -> copy the `Access key ID` and `Secret access key`.

---

## Step 3: Configure `.env` (Never Commit to Git)

Copy `.env.example` to `.env` (already listed in `.gitignore`) and fill in your values:

```env
PIPELINE_MODE=s3
DBT_TARGET=s3
DATA_DIR=data
DBT_RAW_PATH=s3://your-bucket-name/raw/ecommerce
DUCKDB_PATH=data/warehouse/ecommerce_s3.duckdb
AWS_ACCESS_KEY_ID=AKIA...
AWS_SECRET_ACCESS_KEY=...
AWS_REGION=us-east-2
S3_BUCKET=your-bucket-name
S3_PREFIX=raw/ecommerce
```

> DuckDB's `s3` profile uses `provider: credential_chain` (`httpfs` + `aws` extensions), so it automatically picks up exported environment variables, `~/.aws/credentials`, STS session tokens (`AWS_SESSION_TOKEN`), or IAM Roles without hardcoding static secrets in `profiles.yml`.

---

## Step 4: Run the Pipeline Against AWS S3

### Windows PowerShell

```powershell
# Load .env variables into the current shell session
Get-Content .env | Where-Object { $_ -match '=' -and $_ -notmatch '^#' } | ForEach-Object {
    $k, $v = $_ -split '=', 2
    [Environment]::SetEnvironmentVariable($k.Trim(), $v.Trim(), "Process")
}

# Run 3 consecutive batches (uploads Parquet + _manifests/ to S3; dbt queries S3 via DuckDB httpfs)
foreach ($d in @("2026-11-01", "2026-11-02", "2026-11-03")) {
    uv run python -m ecommerce_lakehouse.ingest --mode s3 --batch-date $d
    uv run dbt build --project-dir dbt_project --profiles-dir dbt_project --target s3
}

# Inspect DuckDB execution audit & warehouse summary
uv run python -m ecommerce_lakehouse.audit --db-path data/warehouse/ecommerce_s3.duckdb
```

### Linux / macOS

```bash
set -a && source .env && set +a

for d in 2026-11-01 2026-11-02 2026-11-03; do
  uv run python -m ecommerce_lakehouse.ingest --mode s3 --batch-date "$d"
  uv run dbt build --project-dir dbt_project --profiles-dir dbt_project --target s3
done

uv run python -m ecommerce_lakehouse.audit --db-path data/warehouse/ecommerce_s3.duckdb
```

---

## Step 5: Isolated S3 Integration Tests & Safe Reset

To validate clean 3-batch runs, idempotency, late-arriving data, and SCD Type 2 history (`20` closed historical rows) against live S3 **without touching `raw/ecommerce/` or `_manifests/`**, run the opt-in S3 integration test:

```powershell
# PowerShell (loads .env automatically inside the test)
$env:RUN_S3_INTEGRATION_TESTS = "1"
uv run pytest -v -m s3_integration
```

Each run writes to a unique prefix (`test/runs/<YYYYMMDDTHHMMSSZ>_<id>/raw/ecommerce` and `test/runs/<.../_manifests>`) and **never deletes existing S3 objects**.

**Safe reset of `test/runs/`:**
- **Recommended (automatic, `$0`):** In AWS S3 Console -> your bucket -> **Management** -> **Create lifecycle rule** -> prefix `test/runs/` -> **Expire current versions of objects** after `1` day.
- **Manual:** In S3 Console, select only the `test/runs/` folder and delete it. Development partitions under `raw/ecommerce/` and `_manifests/` remain completely untouched.

---

## Step 6: Cleanup After Testing (Zero Ongoing Cost)

Before your AWS Free Tier ends:
1. In **S3**: select your bucket -> **Empty** -> **Delete**.
2. In **IAM**: deactivate and delete the access key for `ecommerce-lakehouse-bot`.
3. Local mode (`--mode local` / `--target local`) and GitHub Actions CI continue to run 100% offline and free forever.
