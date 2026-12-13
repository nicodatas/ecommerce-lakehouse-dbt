import ast
from pathlib import Path


def test_airflow_dag_file_has_valid_syntax_and_expected_tasks() -> None:
    dag_path = Path("dags/ecommerce_pipeline_dag.py")
    assert dag_path.exists(), "Expected Airflow DAG at dags/ecommerce_pipeline_dag.py"

    source = dag_path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None

    assert "ecommerce_lakehouse_daily" in source
    assert "@dag(" in source
    assert "@task(" in source
    assert "@daily" in source
    assert "catchup=False" in source
    assert "max_active_runs=1" in source
    assert "execution_timeout" in source
    assert "on_failure_callback" in source
    assert "--select intermediate marts" in source
    for task_id in (
        "ingest_raw_batch",
        "dbt_run_staging",
        "dbt_snapshot",
        "dbt_run_marts",
        "dbt_test",
        "log_audit_summary",
    ):
        assert task_id in source, f"Missing expected Airflow task_id: {task_id}"
    assert (
        "ingest_metrics >> dbt_run_staging >> dbt_snapshot >> dbt_run_marts >> dbt_test >> audit_task"
        in source
    )
