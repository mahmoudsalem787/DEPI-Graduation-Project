"""DAG ساعي: dbt run (بناء Gold) ثم dbt test (جودة البيانات)."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT = "/opt/airflow/dbt_venv/bin/dbt"
ARGS = "--project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"

with DAG(
    dag_id="netobs_gold_batch",
    start_date=datetime(2026, 11, 1),
    schedule="@hourly",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["netobs"],
) as dag:
    run = BashOperator(task_id="dbt_run", bash_command=f"{DBT} run {ARGS}")
    test = BashOperator(task_id="dbt_test", bash_command=f"{DBT} test {ARGS}")
    run >> test
