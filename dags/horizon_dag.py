from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="horizon_elt_pipeline",
    description="Ежедневный ELT-пайплайн сети Горизонт",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["horizon", "elt"],
) as dag:
    load_sources = BashOperator(
        task_id="load_sources_and_build_core",
        bash_command="python /opt/airflow/src/pipeline.py {{ (logical_date - macros.timedelta(days=1)).strftime('%Y-%m-%d') }}",
    )
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt && dbt run",
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt && dbt test",
    )
    load_sources >> dbt_run >> dbt_test
