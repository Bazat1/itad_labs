"""Сохранить небольшой справочник из файла проекта без изменений в raw."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

RAW_BUCKET = "raw"


def load_local_file_to_raw(
    *,
    local_path: str,
    source_filename: str,
    dataset_slug: str,
    s3_conn_id: str,
    **context: Any,
) -> None:
    """Загрузить локальный файл справочника или оставить уже созданный raw-объект."""
    path = Path(local_path)
    if not path.is_file():
        raise FileNotFoundError(
            f"Файл справочника не найден: {path}. Проверьте, что в docker-compose.yml "
            "смонтирован каталог data/source, и пересоздайте сервисы Airflow: docker compose up -d."
        )

    key = f"{dataset_slug}/ingested_on={context['ds']}/{source_filename}"
    s3_hook = S3Hook(aws_conn_id=s3_conn_id)

    if not s3_hook.check_for_bucket(bucket_name=RAW_BUCKET):
        s3_hook.create_bucket(bucket_name=RAW_BUCKET)
        logging.info("Created raw bucket: s3://%s", RAW_BUCKET)

    if s3_hook.check_for_key(key=key, bucket_name=RAW_BUCKET):
        logging.info(
            "Raw object already exists and will not be modified: s3://%s/%s",
            RAW_BUCKET,
            key,
        )
        return

    s3_hook.load_bytes(
        bytes_data=path.read_bytes(),
        key=key,
        bucket_name=RAW_BUCKET,
        replace=False,
    )
    logging.info("Loaded reference file %s to s3://%s/%s", path, RAW_BUCKET, key)
