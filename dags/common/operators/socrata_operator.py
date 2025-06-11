"""operator for pulling socrata data and stashing into s3"""

import os

from airflow.models import BaseOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.decorators import apply_defaults

from common.hooks.socrata_hook import SocrataHook
from common.utils.helper_functions import compress, get_safe_value


class SocrataOperator(BaseOperator):
    @apply_defaults
    def __init__(
        self,
        db_conn_id,
        aws_conn_id,
        schema,
        table,
        dataset_id,
        column_dict,
        columns_to_rename=None,
        chunk_size=100000,
        *args,
        **kwargs,
    ):
        super(SocrataOperator, self).__init__(*args, **kwargs)
        self.db_conn_id = db_conn_id
        self.aws_conn_id = aws_conn_id
        self.schema = schema
        self.table = table
        self.dataset_id = dataset_id
        self.chunk_size = chunk_size
        self.columns_to_rename = columns_to_rename
        self.column_dict = column_dict

    def save_raw_data(self, data, execution_date_str):
        compressed_bytes_data = compress(data)

        indicator_name = self.schema
        source_name = self.table
        s3_key = f"{indicator_name}/{source_name}_{execution_date_str}.json.gz"

        s3_bucket = os.getenv("AWS_S3_BUCKET")
        if not s3_bucket:
            msg = "AWS_S3_BUCKET environment variable is not set"
            self.log.error(msg)
            raise ValueError(msg)

        s3_hook = S3Hook(aws_conn_id=self.aws_conn_id)
        s3_hook.load_bytes(compressed_bytes_data, s3_key, bucket_name=s3_bucket, replace=True)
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
        execution_date_str = context["ds_nodash"]
        self.save_raw_data(data, execution_date_str)

        # Extract rows and columns from json object
        cols = list(self.column_dict.keys())
        rows = [tuple(get_safe_value(record, col) for col in cols) for record in data]

        # Write the data to a postgres table
        full_table_name = f"{self.schema}.{self.table}_{execution_date_str}"
        self.log.info("Inserting rows into Postgres table")
        pg_hook = PostgresHook(self.db_conn_id)
        for i in range(0, len(rows), self.chunk_size):
            rows_to_insert = rows[i : i + self.chunk_size]
            pg_hook.insert_rows(
                table=full_table_name,
                rows=rows_to_insert,
                target_fields=cols,
                commit_every=self.chunk_size,
                executemany=True,
                fast_executemany=True,
            )
