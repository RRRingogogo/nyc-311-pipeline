import pandas as pd
from dagster import asset, get_dagster_logger


@asset(
    group_name="gold",
    io_manager_key="gold_io_manager",
    description="Aggregated complaint statistics by borough and complaint type.",
)
def gold_complaint_summary(silver_311_cleaned: pd.DataFrame) -> pd.DataFrame:
    logger = get_dagster_logger()
    df = silver_311_cleaned
    logger.info(f"Silver records loaded: {len(df)}")

    summary = (
        df.groupby(["borough", "complaint_type"])
        .agg(
            total_complaints=("unique_key", "count"),
            avg_resolution_hours=("resolution_hours", "mean"),
            median_resolution_hours=("resolution_hours", "median"),
            pct_closed=(
                "status",
                lambda x: (x == "CLOSED").sum() / len(x) * 100,
            ),
            pct_in_progress=(
                "status",
                lambda x: (x == "IN PROGRESS").sum() / len(x) * 100,
            ),
        )
        .reset_index()
        .round(2)
    )

    summary = summary.sort_values("total_complaints", ascending=False)

    logger.info(f"Gold summary rows: {len(summary)}")
    logger.info(
        "Top 5 complaint types:\n"
        f"{summary[['borough', 'complaint_type', 'total_complaints']].head()}"
    )

    return summary


@asset(
    group_name="gold",
    io_manager_key="gold_io_manager",
    description="Feature table for resolution time prediction model.",
)
def gold_resolution_features(silver_311_cleaned: pd.DataFrame) -> pd.DataFrame:
    logger = get_dagster_logger()
    df = silver_311_cleaned

    df_closed = df[df["resolution_hours"].notna()].copy()
    logger.info(f"Closed tickets for features: {len(df_closed)}")

    df_closed["hour_of_day"] = df_closed["created_date"].dt.hour
    df_closed["day_of_week"] = df_closed["created_date"].dt.dayofweek  # 0=Monday
    df_closed["is_weekend"] = df_closed["day_of_week"].isin([5, 6]).astype(int)
    df_closed["month"] = df_closed["created_date"].dt.month

    df_closed["borough_encoded"] = (
        df_closed["borough"].astype("category").cat.codes
    )
    df_closed["complaint_type_encoded"] = (
        df_closed["complaint_type"].astype("category").cat.codes
    )
    df_closed["channel_encoded"] = (
        df_closed["open_data_channel_type"].astype("category").cat.codes
    )

    feature_cols = [
        "unique_key",
        "resolution_hours",  # target variable
        "borough",
        "borough_encoded",
        "complaint_type",
        "complaint_type_encoded",
        "open_data_channel_type",
        "channel_encoded",
        "hour_of_day",
        "day_of_week",
        "is_weekend",
        "month",
        "latitude",
        "longitude",
        "agency",
    ]
    existing_cols = [c for c in feature_cols if c in df_closed.columns]
    df_features = df_closed[existing_cols]

    logger.info(f"Feature table shape: {df_features.shape}")
    logger.info(
        "Target stats - resolution_hours:\n"
        f"{df_features['resolution_hours'].describe()}"
    )

    return df_features
