import io
from typing import Optional

import boto3
import pandas as pd
from dagster import ConfigurableIOManager, InputContext, OutputContext


class S3ParquetIOManager(ConfigurableIOManager):
    """Serialize pandas DataFrames to Parquet files in S3.

    Each asset is stored at ``s3://{bucket}/{prefix}/{asset_key}.parquet``.
    Runs overwrite the previous snapshot, so downstream assets always
    consume the latest output without needing to coordinate date partitions.
    """

    bucket: str
    prefix: str = ""

    def _get_key(self, asset_key_path: list[str]) -> str:
        name = "/".join(asset_key_path)
        if self.prefix:
            return f"{self.prefix.strip('/')}/{name}.parquet"
        return f"{name}.parquet"

    def handle_output(
        self, context: OutputContext, obj: Optional[pd.DataFrame]
    ) -> None:
        if obj is None:
            context.log.warning(
                f"{context.asset_key} produced None; skipping S3 write."
            )
            return

        key = self._get_key(list(context.asset_key.path))
        buffer = io.BytesIO()
        obj.to_parquet(buffer, index=False)
        buffer.seek(0)

        s3 = boto3.client("s3")
        s3.put_object(Bucket=self.bucket, Key=key, Body=buffer.getvalue())

        context.log.info(
            f"Wrote {len(obj)} rows x {len(obj.columns)} cols to "
            f"s3://{self.bucket}/{key}"
        )
        context.add_output_metadata(
            {
                "bucket": self.bucket,
                "key": key,
                "num_rows": len(obj),
                "num_cols": len(obj.columns),
            }
        )

    def load_input(self, context: InputContext) -> pd.DataFrame:
        key = self._get_key(list(context.asset_key.path))
        s3 = boto3.client("s3")
        response = s3.get_object(Bucket=self.bucket, Key=key)
        df = pd.read_parquet(io.BytesIO(response["Body"].read()))
        context.log.info(
            f"Read {len(df)} rows from s3://{self.bucket}/{key}"
        )
        return df
