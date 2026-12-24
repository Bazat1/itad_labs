from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

with DAG(
    dag_id="build_owid_energy",
    description="Обновляет staging, карантин, витрину и метрики OWID Energy.",
    start_date=datetime(2026, 10, 2),
    end_date=datetime(2026, 10, 2),
    schedule="@daily",
    catchup=True,
    tags=["dbt", "owid-energy"],
    max_active_runs=1,
    params={
        "period_start": 2000,
        "period_end": 2025,
    },
) as dag:
    wait_for_raw = ExternalTaskSensor(
        task_id="wait_for_raw",
        external_dag_id="ingest_raw",
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=5,
        timeout=600,
    )

    build = BashOperator(
        task_id="dbt_build",
        cwd="/opt/airflow/project/dbt",
        bash_command=(
            "dbt build --vars '{"
            '"source_ingested_on": "{{ ds }}", '
            '"period_start": {{ params.period_start }}, '
            '"period_end": {{ params.period_end }}'
            "}'"
        ),
    )

    wait_for_raw >> build