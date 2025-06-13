"""operator for pulling census data and stashing into s3"""

from collections.abc import Sequence
import io
import json
import os
import polars as pl

from airflow.models import BaseOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.decorators import apply_defaults
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from dags.common.hooks.census_hook import CensusHook
from dags.common.utils.helper_functions import compress, get_safe_value


class CensusOperator(BaseOperator):
    template_fields: Sequence[str] = "s3_key"

    @apply_defaults
    def __init__(
        self,
        aws_conn_id,
        s3_key,
        census_token,
        dataset_ids,
        geo_level,
        geo_limit="*",
        year=None,
        *args,
        **kwargs,
    ):
        super(CensusOperator, self).__init__(*args, **kwargs)
        self.aws_conn_id = aws_conn_id
        self.s3_key = s3_key
        self.census_token = census_token
        self.dataset_ids = dataset_ids
        self.geo_level = geo_level
        self.geo_limit = geo_limit
        self.year = year

    def save_data(self, data):
        compressed_bytes_data = compress(data)

        s3_bucket = os.getenv("AWS_S3_BUCKET")
        if not s3_bucket:
            msg = "AWS_S3_BUCKET environment variable is not set"
            self.log.error(msg)
            raise ValueError(msg)

        s3_hook = S3Hook(aws_conn_id=self.aws_conn_id)
        s3_hook.load_bytes(compressed_bytes_data, self.s3_key, bucket_name=s3_bucket, replace=True)
        self.log.info("Successfully saved raw data to S3")

    def execute(self, context):
        # Pull data from Census API into list of (year,data) tuples,
        # each dict is a row, each key - value pair is column name - value
        hook = CensusHook(census_token=self.census_token)
        full_list = hook.get_acs5_data(self.dataset_ids, self.geo_level, self.geo_limit, self.year)

        # Stash
        self.save_data(full_list)
