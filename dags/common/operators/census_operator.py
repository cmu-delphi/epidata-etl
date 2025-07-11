"""operator for pulling census data and stashing into s3"""

import os
from collections.abc import Sequence

from airflow.models import BaseOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.utils.decorators import apply_defaults

from dags.common.hooks.census_hook import CensusHook
from dags.common.utils.data_loading import compress_json


class CensusOperator(BaseOperator):
    template_fields: Sequence[str] = ("s3_key",)

    @apply_defaults
    def __init__(
        self,
        aws_conn_id,
        s3_key,
        census_conn_id,
        dataset_ids,
        geo_level,
        year,
        s3_bucket: str | None = None,
        geo_limit="*",
        *args,
        **kwargs,
    ):
        super(CensusOperator, self).__init__(*args, **kwargs)
        self.aws_conn_id = aws_conn_id
        self.s3_key = s3_key
        self.census_conn_id = census_conn_id
        self.dataset_ids = dataset_ids
        self.geo_level = geo_level
        self.geo_limit = geo_limit
        self.year = year
        self.s3_bucket = s3_bucket

    def save_data(self, data):
        compressed_bytes_data = compress_json(data)

        s3_bucket = self.s3_bucket or os.getenv("AWS_S3_BUCKET")
        if not s3_bucket:
            msg = "AWS_S3_BUCKET environment variable is not set"
            self.log.error(msg)
            raise ValueError(msg)

        s3_hook = S3Hook(aws_conn_id=self.aws_conn_id)
        s3_hook.load_bytes(compressed_bytes_data, self.s3_key, bucket_name=s3_bucket, replace=True)
        self.log.info("Successfully saved raw data to S3")

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        # Pull data from Census API into list of (year,data) tuples,
        # each dict is a row, each key - value pair is column name - value
        hook = CensusHook(conn_id=self.census_conn_id)
        full_list = hook.get_acs5_data(self.dataset_ids, self.geo_level, self.year, self.geo_limit)

        # Stash
        self.save_data(full_list)
