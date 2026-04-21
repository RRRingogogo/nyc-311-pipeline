import pandas as pd
import requests
from dagster import asset, get_dagster_logger

BASE_URL = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"


def fetch_311_record(limit: int = 1000, offset: int = 0) -> list[dict]:
    params = {
        "$limit": limit,
        "$offset": offset,
        "$order": "created_date DESC",
    }
    response = requests.get(BASE_URL, params=params)
    response.raise_for_status()
    return response.json()


@asset(
    group_name="bronze",
    io_manager_key="bronze_io_manager",
    description="Fetch raw 311 records from Socrata API; persisted by the IO manager as Parquet in S3.",
)
def bronze_311_raw() -> pd.DataFrame:
    logger = get_dagster_logger()

    logger.info("Fetching 311 records from Socrata API...")
    records = fetch_311_record(limit=1000)

    if not records:
        logger.warning("No records fetched — check API connection")
        return pd.DataFrame()

    df = pd.DataFrame(records)
    logger.info(f"Fetched {len(df)} records, columns: {list(df.columns)}")
    return df
