from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROYECTO = "/mnt/c/Users/user/proyecto_dbt_calidad/dbt-medallion-peru-compras"
DBT = "/home/erick/airflow_peru_compras/venv_airflow/bin/dbt"

with DAG(
    dag_id="peru_compras_dbt",
    description="Ejecuta el pipeline Medallion de PERU COMPRAS con dbt",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["peru-compras", "dbt"],
) as dag:

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {PROYECTO} && {DBT} run --no-partial-parse --profiles-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {PROYECTO} && {DBT} test --no-partial-parse --profiles-dir .",
    )

    dbt_run >> dbt_test
