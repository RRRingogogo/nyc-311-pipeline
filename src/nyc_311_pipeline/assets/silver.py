import pandas as pd
from dagster import asset, get_dagster_logger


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
    "resolution_hours",
]


def clean_311_data(df: pd.DataFrame, logger) -> pd.DataFrame:
    df = df.drop(columns=[c for c in DROP_COLS if c in df.columns])
    logger.info(f"After dropping high-null cols: {df.shape}")

    for col in ["created_date", "closed_date", "resolution_action_updated_date"]:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")

    if "created_date" in df.columns and "closed_date" in df.columns:
        df["resolution_hours"] = (
            df["closed_date"] - df["created_date"]
        ).dt.total_seconds() / 3600
        invalid = (df["resolution_hours"] < 0) | (df["resolution_hours"] > 8760)
        df.loc[invalid, "resolution_hours"] = None
        logger.info(
            f"resolution_hours: {df['resolution_hours'].notna().sum()} valid rows"
        )

    str_cols = [
        "borough",
        "complaint_type",
        "descriptor",
        "agency",
        "status",
        "city",
        "location_type",
    ]
    for col in str_cols:
        if col in df.columns:
            df[col] = df[col].str.strip().str.upper()

    if "borough" in df.columns:
        df["borough"] = df["borough"].replace(
            {
                "UNSPECIFIED": "UNSPECIFIED",
            }
        )

    for col in ["latitude", "longitude"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    if "incident_zip" in df.columns:
        df["incident_zip"] = df["incident_zip"].str.extract(r"(\d{5})", expand=False)

    before = len(df)
    df = df.drop_duplicates(subset=["unique_key"])
    dupes = before - len(df)
    if dupes > 0:
        logger.warning(f"Removed {dupes} duplicate unique_keys")

    final_cols = [c for c in KEEP_COLS if c in df.columns]
    df = df[final_cols]

    return df


@asset(
    group_name="silver",
    io_manager_key="silver_io_manager",
    description="Clean and validate bronze 311 data; persisted by the IO manager as Parquet in silver S3.",
)
def silver_311_cleaned(bronze_311_raw: pd.DataFrame) -> pd.DataFrame:
    logger = get_dagster_logger()

    logger.info(f"Bronze records: {len(bronze_311_raw)}, columns: {len(bronze_311_raw.columns)}")

    df_clean = clean_311_data(bronze_311_raw, logger)
    logger.info(
        f"Silver records: {len(df_clean)}, columns: {len(df_clean.columns)}"
    )

    if "latitude" in df_clean.columns:
        logger.info(f"Null rate - latitude: {df_clean['latitude'].isna().mean():.2%}")
    if "closed_date" in df_clean.columns:
        logger.info(
            f"Null rate - closed_date: {df_clean['closed_date'].isna().mean():.2%}"
        )
    if "borough" in df_clean.columns:
        logger.info(f"Borough distribution:\n{df_clean['borough'].value_counts()}")
    if "status" in df_clean.columns:
        logger.info(f"Status distribution:\n{df_clean['status'].value_counts()}")

    return df_clean
