import os
import io
from datetime import datetime

import boto3
import pandas as pd
from dagster import asset, get_dagster_logger

BRONZE_BUCKET = os.getenv("S3_BRONZE_BUCKET", "nyc-311-bronze-nyc-311")
SILVER_BUCKET = os.getenv("S3_SILVER_BUCKET", "nyc-311-silver-nyc-311")

# 空值 > 90%，直接丢弃
DROP_COLS = [
    "descriptor_2",
    "vehicle_type",
    "facility_type",
    "taxi_pick_up_location",
    "taxi_company_borough",
    "bridge_highway_segment",
    "bridge_highway_name",
    "bridge_highway_direction",
    "road_ramp",
]

# 最终保留的字段
KEEP_COLS = [
    "unique_key",
    "created_date",
    "closed_date",
    "resolution_action_updated_date",
    "agency",
    "agency_name",
    "complaint_type",
    "descriptor",
    "location_type",
    "status",
    "borough",
    "city",
    "incident_zip",
    "incident_address",
    "street_name",
    "cross_street_1",
    "cross_street_2",
    "community_board",
    "council_district",
    "police_precinct",
    "open_data_channel_type",
    "park_facility_name",
    "park_borough",
    "latitude",
    "longitude",
    "resolution_description",
    "resolution_hours",   # 我们计算的新字段
]


def read_parquet_from_s3(bucket: str, key: str) -> pd.DataFrame:
    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=bucket, Key=key)
    return pd.read_parquet(io.BytesIO(response["Body"].read()))


def upload_parquet_to_s3(df: pd.DataFrame, bucket: str, key: str) -> None:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)
    s3 = boto3.client("s3")
    s3.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())


def clean_311_data(df: pd.DataFrame, logger) -> pd.DataFrame:

    # 1. 丢弃高空值列
    df = df.drop(columns=[c for c in DROP_COLS if c in df.columns])
    logger.info(f"After dropping high-null cols: {df.shape}")

    # 2. 日期字段转换
    for col in ["created_date", "closed_date", "resolution_action_updated_date"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    # 3. 计算解决时长（小时）
    if "created_date" in df.columns and "closed_date" in df.columns:
        df["resolution_hours"] = (
            df["closed_date"] - df["created_date"]
        ).dt.total_seconds() / 3600
        # 只对已关闭的ticket有意义，负数和超过1年的视为异常
        invalid = (df["resolution_hours"] < 0) | (df["resolution_hours"] > 8760)
        df.loc[invalid, "resolution_hours"] = None
        logger.info(f"resolution_hours: {df['resolution_hours'].notna().sum()} valid rows")

    # 4. 字符串标准化 — strip空格，统一大写
    str_cols = ["borough", "complaint_type", "descriptor",
                "agency", "status", "city", "location_type"]
    for col in str_cols:
        if col in df.columns:
            df[col] = df[col].str.strip().str.upper()

    # 5. 标准化 borough — Unspecified 保留但统一写法
    if "borough" in df.columns:
        df["borough"] = df["borough"].replace({
            "UNSPECIFIED": "UNSPECIFIED",  # 明确保留，不丢弃
        })

    # 6. 坐标转换为 float
    for col in ["latitude", "longitude"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # 7. incident_zip 只保留5位数字
    if "incident_zip" in df.columns:
        df["incident_zip"] = (
            df["incident_zip"]
            .str.extract(r"(\d{5})", expand=False)
        )

    # 8. 去重
    before = len(df)
    df = df.drop_duplicates(subset=["unique_key"])
    dupes = before - len(df)
    if dupes > 0:
        logger.warning(f"Removed {dupes} duplicate unique_keys")

    # 9. 只保留目标字段（过滤掉不在df里的）
    final_cols = [c for c in KEEP_COLS if c in df.columns]
    df = df[final_cols]

    return df


@asset(
    group_name="silver",
    deps=["bronze_311_raw"],
    description="Clean and validate bronze 311 data, store as Parquet in silver S3",
)
def silver_311_cleaned() -> None:
    logger = get_dagster_logger()

    today = datetime.utcnow()
    partition_path = f"{today.year}/{today.month:02d}/{today.day:02d}"

    bronze_key = f"bronze/{partition_path}/raw_311.parquet"
    logger.info(f"Reading from s3://{BRONZE_BUCKET}/{bronze_key}")

    df_raw = read_parquet_from_s3(BRONZE_BUCKET, bronze_key)
    logger.info(f"Bronze records: {len(df_raw)}, columns: {len(df_raw.columns)}")

    df_clean = clean_311_data(df_raw, logger)
    logger.info(f"Silver records: {len(df_clean)}, columns: {len(df_clean.columns)}")

    # 简单数据质量报告
    logger.info(f"Null rate - latitude: {df_clean['latitude'].isna().mean():.2%}")
    logger.info(f"Null rate - closed_date: {df_clean['closed_date'].isna().mean():.2%}")
    logger.info(f"Borough distribution:\n{df_clean['borough'].value_counts()}")
    logger.info(f"Status distribution:\n{df_clean['status'].value_counts()}")

    silver_key = f"silver/{partition_path}/cleaned_311.parquet"
    upload_parquet_to_s3(df_clean, SILVER_BUCKET, silver_key)
    logger.info(f"✓ Uploaded to s3://{SILVER_BUCKET}/{silver_key}")