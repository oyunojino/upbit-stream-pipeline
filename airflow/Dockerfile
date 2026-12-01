FROM apache/airflow:3.2.1

RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir \
    dbt-core==1.12.7 dbt-clickhouse==1.10.4