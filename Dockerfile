FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_SYSTEM_PYTHON=1 \
    DBT_RAW_PATH=data/raw/ecommerce \
    DUCKDB_PATH=data/warehouse/ecommerce.duckdb

WORKDIR /app

RUN pip install --no-cache-dir uv

COPY pyproject.toml README.md ./
COPY src ./src
COPY dbt_project ./dbt_project
COPY dags ./dags

RUN uv pip install --no-cache .

CMD ["sh", "-c", "mkdir -p data/warehouse && python -m ecommerce_lakehouse.ingest --mode ${PIPELINE_MODE:-local} --batch-date 2026-11-01 && dbt build --project-dir dbt_project --profiles-dir dbt_project --target ${DBT_TARGET:-local} && python -m ecommerce_lakehouse.ingest --mode ${PIPELINE_MODE:-local} --batch-date 2026-11-02 && dbt build --project-dir dbt_project --profiles-dir dbt_project --target ${DBT_TARGET:-local}"]
