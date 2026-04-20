import datetime
import os
import io
from datetime import datetime

import boto3
import pandas as pd
import requests
from dagster import asset, get_dagster_logger

BASE_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
BRONZE_BUCKET = os.getenv("S3_BRONZE_BUCKET", "nyc-311-bronze")

def fetch_311_record(limit : int = 1000, offset : int = 0) -> pd.DataFrame:
    params = {
        "$limit": limit,
        "$offset": offset,
        "$order": "created_date DESC",
    }
    response = requests.get(BASE_URL, params=params)
    response.raise_for_status()
    return response.json()

def upload_parquet_to_s3(df : pd.DataFrame, bucket : str, key : str) -> None:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)

    s3 = boto3.client("s3")
    s3.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())

@asset(
    group_name='bronze',
    description="Fetch raw 311 records from Socrata API and store as Parquet in S3",
)
def bronze_311_raw() -> None:
    logger = get_dagster_logger()

    today = datetime.now()
    partition_key = f"{today.year}/{today.month:02d}/{today.day:02d}"
    
    logger.info("Fetching 311 records from Socrata API...")
    records = fetch_311_record(limit=1000)

    if not records:
        logger.warning("No records fetched — check API connection")
        return

    df = pd.DataFrame(records)
    logger.info(f"Fetched {len(df)} records, columns: {list(df.columns)}")

    s3_key = f"{partition_key}/raw_311.parquet"
    upload_parquet_to_s3(df, BRONZE_BUCKET, s3_key)
    logger.info(f"✓ Uploaded to s3://{BRONZE_BUCKET}/{s3_key}")
