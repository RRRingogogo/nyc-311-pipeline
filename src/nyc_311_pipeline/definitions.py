from dagster import Definitions
from dotenv import load_dotenv

from nyc_311_pipeline.assets.bronze import bronze_311_raw

load_dotenv()

defs = Definitions(
    assets=[bronze_311_raw],
)