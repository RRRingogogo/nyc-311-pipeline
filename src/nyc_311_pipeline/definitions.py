import os

from dagster import Definitions
from dotenv import load_dotenv

from nyc_311_pipeline.assets.bronze import bronze_311_raw
from nyc_311_pipeline.assets.silver import silver_311_cleaned
from nyc_311_pipeline.assets.gold import (
    gold_complaint_summary,
    gold_resolution_features,
)
from nyc_311_pipeline.resources import S3ParquetIOManager

load_dotenv()

SILVER_BUCKET = os.getenv("S3_SILVER_BUCKET", "nyc-311-silver-nyc-311")

defs = Definitions(
    assets=[
        bronze_311_raw,
        silver_311_cleaned,
        gold_complaint_summary,
        gold_resolution_features,
    ],
    resources={
        "bronze_io_manager": S3ParquetIOManager(
            bucket=os.getenv("S3_BRONZE_BUCKET", "nyc-311-bronze-nyc-311"),
        ),
        "silver_io_manager": S3ParquetIOManager(
            bucket=SILVER_BUCKET,
        ),
        "gold_io_manager": S3ParquetIOManager(
            bucket=os.getenv("S3_GOLD_BUCKET", SILVER_BUCKET),
        ),
    },
)
