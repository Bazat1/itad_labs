"""Запасной способ загрузки справочника в raw без Airflow (то же имя объекта, что у DAG)."""

import argparse
import os
from pathlib import Path

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

parser = argparse.ArgumentParser(description="Загрузить european_countries.csv в raw SeaweedFS")
parser.add_argument("--ingested-on", default="2026-10-02", help="Логическая дата загрузки YYYY-MM-DD")
args = parser.parse_args()

endpoint = os.environ["S3_ENDPOINT"]
client = boto3.client(
    "s3",
    endpoint_url=endpoint if endpoint.startswith("http") else f"http://{endpoint}",
    aws_access_key_id=os.environ["S3_ACCESS_KEY"],
    aws_secret_access_key=os.environ["S3_SECRET_KEY"],
    region_name="us-east-1",
)
key = f"european_countries/ingested_on={args.ingested_on}/european_countries.csv"
try:
    client.head_object(Bucket="raw", Key=key)
    print(f"Объект уже существует и не изменяется: s3://raw/{key}")
except ClientError:
    body = (PROJECT_ROOT / "data/source/european_countries.csv").read_bytes()
    client.put_object(Bucket="raw", Key=key, Body=body)
    print(f"Загружено {len(body)} байт: s3://raw/{key}")
