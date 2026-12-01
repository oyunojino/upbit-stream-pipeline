import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

DBT = "/home/airflow/dbt_venv/bin/dbt"
DBT_DIR = "/opt/dbt"

with DAG(
    dag_id="upbit_dbt_daily",
    start_date=pendulum.datetime(2026, 11, 20, tz="Asia/Seoul"),
    schedule="0 1 * * *",   # 매일 01:00 (한국 시간)
    catchup=False,
) as dag:
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && {DBT} run --profiles-dir {DBT_DIR}",
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && {DBT} test --profiles-dir {DBT_DIR}",
    )

    dbt_run >> dbt_test