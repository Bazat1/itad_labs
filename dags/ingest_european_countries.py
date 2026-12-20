"""DAG ЛР № 4: загрузить справочник европейских стран из репозитория проекта в raw."""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from ingestion.load_reference import load_local_file_to_raw

# Справочник лежит в репозитории (data/source) и монтируется в контейнер только для чтения.
LOCAL_PATH = "/opt/airflow/project/data/source/european_countries.csv"
SOURCE_FILENAME = "european_countries.csv"
DATASET_SLUG = "european_countries"
S3_CONN_ID = "s3_conn"

with DAG(
    dag_id="ingest_european_countries",
    description="Записывает справочник европейских стран (периметр витрины) в raw-слой.",
    # Один запуск с логической датой 2026-10-02 - как дата загрузки основного датасета.
    start_date=datetime(2026, 10, 2),
    schedule="@once",
    catchup=True,
    max_active_runs=1,
    tags=["itad", "lab-04", "raw", "reference-data"],
) as dag:
    load_reference_to_raw = PythonOperator(
        task_id="load_reference_to_raw",
        python_callable=load_local_file_to_raw,
        op_kwargs={
            "local_path": LOCAL_PATH,
            "source_filename": SOURCE_FILENAME,
            "dataset_slug": DATASET_SLUG,
            "s3_conn_id": S3_CONN_ID,
        },
    )
