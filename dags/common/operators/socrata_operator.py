"""operator for pulling socrata data and stashing into s3"""

import os

from collections.abc import Sequence

from airflow.models import BaseOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.decorators import apply_defaults

from common.hooks.socrata_hook import SocrataHook
from common.utils.helper_functions import compress, get_safe_value


class SocrataOperator(BaseOperator):
    template_fields: Sequence[str] = "s3_key"

    @apply_defaults
    def __init__(
        self,
        aws_conn_id,
        s3_key,
        socrata_token,
        dataset_id,
        chunk_size=100000,
        *args,
        **kwargs,
    ):
        super(SocrataOperator, self).__init__(*args, **kwargs)
        self.aws_conn_id = aws_conn_id
        self.s3_key = s3_key
        self.socrata_token = socrata_token
        self.dataset_id = dataset_id
        self.chunk_size = chunk_size

    def save_raw_data(self, data):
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
        # Pull data from Socrata API into list of dicts data,
        # each dict is a row, each key - value pair is column name - value
        hook = SocrataHook(dataset_id=self.dataset_id)
        data = hook.get_data()

        if len(data) == 0:
            self.log.info("No data to save")
            return
        # Write the data to a parquet file
        # Stash raw json data to S3
        self.save_raw_data(data)
