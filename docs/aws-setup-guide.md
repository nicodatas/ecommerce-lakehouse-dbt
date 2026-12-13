# Guía Paso a Paso: Conectar el Proyecto a tu AWS Free Tier ($0 Costo)

Esta guía está diseñada para que conectes este proyecto a tu cuenta de **AWS Free Tier** (solo S3 + IAM con privilegio mínimo), saques capturas reales para tu GitHub/portfolio y luego limpies el bucket antes de que venza tu Free Tier en enero sin generar ningún cargo.

---

## Paso 1: Crear el Bucket de S3 (2 minutos)

1. Entrá a la consola de AWS → buscá **S3** → clic en **Create bucket**.
2. **AWS Region:** elegí `us-east-1` (N. Virginia).
3. **Bucket name:** poné un nombre único en minúsculas, por ejemplo:  
   `nicolas-ecommerce-lakehouse-2026`
4. Dejá **Block all public access** activado (✅ recomendado por seguridad).
5. Clic en **Create bucket**.

*(Costo: $0 dentro del Free Tier de S3 — nuestros 2 batches ocupan menos de 200 KB en total).*

---

## Paso 2: Crear un Usuario IAM con Privilegio Mínimo (3 minutos)

Nunca uses las claves de tu cuenta *root*. Creá un usuario IAM con permiso **solo** para ese bucket:

1. En AWS Console buscá **IAM** → menú izquierdo **Users** → **Create user**.
2. **User name:** `ecommerce-lakehouse-bot` → clic en **Next**.
3. En **Permissions options**, elegí **Attach policies directly** → clic en **Create policy** (se abre en otra pestaña) → pestaña **JSON** y pegá esto (reemplazando `TU-BUCKET-AQUI` por el nombre exacto de tu bucket):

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
          "s3:prefix": ["raw/ecommerce/*", "_manifests/*"]
        }
      }
    },
    {
      "Sid": "ReadWriteOnlyLakehousePrefixes",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": [
        "arn:aws:s3:::YOUR-BUCKET-NAME/raw/ecommerce/*",
        "arn:aws:s3:::YOUR-BUCKET-NAME/_manifests/*"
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

4. Guardá la política como `EcommerceLakehouseS3Only`, volvé a la pestaña del usuario, refrescá las políticas, marcá `EcommerceLakehouseS3Only` y finalizá **Create user**.
5. Entrá al usuario `ecommerce-lakehouse-bot` → pestaña **Security credentials** → **Access keys** → **Create access key** → elegí **Local code** → creá y copiá tu `Access key` y `Secret access key`.

---

## Paso 3: Configurar `.env` (nunca se sube a GitHub)

1. En la raíz del proyecto, copiá `.env.example` a `.env`.
2. Completá tus valores reales en `.env`:

```env
PIPELINE_MODE=s3
DBT_TARGET=s3
DATA_DIR=data
DBT_RAW_PATH=s3://nicolas-ecommerce-lakehouse-2026/raw/ecommerce
DUCKDB_PATH=data/warehouse/ecommerce_s3.duckdb
AWS_ACCESS_KEY_ID=AKIA...
AWS_SECRET_ACCESS_KEY=...
AWS_REGION=us-east-1
S3_BUCKET=nicolas-ecommerce-lakehouse-2026
S3_PREFIX=raw/ecommerce
```

> Verificá que `.env` figura en `.gitignore` para que jamás se suban claves a GitHub.

---

## Paso 4: Correr el Pipeline contra AWS S3 (Windows PowerShell)

```powershell
# Cargar variables del .env en tu sesión actual de PowerShell
Get-Content .env | Where-Object { $_ -match '=' -and $_ -notmatch '^#' } | ForEach-Object {
    $k, $v = $_ -split '=', 2
    [Environment]::SetEnvironmentVariable($k.Trim(), $v.Trim(), "Process")
}
$env:DBT_TARGET = "s3"
$env:DBT_RAW_PATH = "s3://$env:S3_BUCKET/$env:S3_PREFIX"

# Batch 1 (carga inicial -> sube Parquet a S3 y dbt lee directo desde S3 vía DuckDB httpfs)
uv run python -m ecommerce_lakehouse.ingest --mode s3 --batch-date 2026-11-01
uv run dbt build --project-dir dbt_project --profiles-dir dbt_project --target s3

# Batch 2 (incremental + SCD Type 2 -> sube nuevo partition a S3 y dbt actualiza marts y snapshot)
uv run python -m ecommerce_lakehouse.ingest --mode s3 --batch-date 2026-11-02
uv run dbt build --project-dir dbt_project --profiles-dir dbt_project --target s3
```

---

## Paso 5: Evidencia para tu GitHub y Limpieza antes de Enero

1. **Capturas recomendadas para guardar en `assets/` del repo:**
   - Consola de AWS S3 mostrando las particiones `raw/ecommerce/orders/ingest_date=2026-11-01/` y `2026-11-02/`.
   - El grafo de linaje de `dbt docs` (corré primero `uv run dbt docs generate --project-dir dbt_project --profiles-dir dbt_project --target s3` y luego `uv run dbt docs serve --project-dir dbt_project --profiles-dir dbt_project --target s3` para sacar captura del DAG `raw → stg → int → marts + snap_customers`).
2. **Limpieza antes de que venza el Free Tier en enero:**
   - En AWS S3: seleccioná el bucket → **Empty** → **Delete**.
   - En AWS IAM: desactivá/borrá el Access Key de `ecommerce-lakehouse-bot`.
   - **El repositorio y GitHub Actions CI seguirán funcionando 100% gratis en modo `--mode local` para siempre.**
