"""operator for pulling socrata data and stashing into s3"""

import io
import os

from airflow.models import BaseOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.decorators import apply_defaults

from common.hooks.socrata_hook import SocrataHook
from common.utils.helper_functions import process_data


class SocrataOperator(BaseOperator):
    @apply_defaults
    def __init__(
        self,
        conn_id,
        schema,
        table,
        socrata_token,
        dataset_id,
        column_dict=None,
        columns_to_rename=None,
        chunk_size=100000,
        *args,
        **kwargs,
    ):
        super(SocrataOperator, self).__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.schema = schema
        self.table = table
        self.socrata_token = socrata_token
        self.dataset_id = dataset_id
        self.chunk_size = chunk_size
        self.columns_to_rename = columns_to_rename
        self.column_dict = column_dict

    def save_raw_data(self, df, execution_date_str):
        indicator_name = self.schema
        source_name = self.table
        s3_key = f"{indicator_name}/{source_name}_{execution_date_str}.parquet"
        s3_hook = S3Hook(aws_conn_id="aws_default")
        with io.BytesIO() as buffer:
            df.to_parquet(buffer, index=False)
            buffer.seek(0)
            s3_hook.load_file_obj(buffer, s3_key, bucket_name=os.getenv("AWS_S3_BUCKET", "localdev"), replace=True)
        self.log.info("Successfully saved raw data to S3")

    def execute(self, context):
        hook = SocrataHook(socrata_token=self.socrata_token)
        df = hook.get_data(dataset_id=self.dataset_id)

        # Write the data to a parquet file
        execution_date_str = context["ds_nodash"]
        self.save_raw_data(df, execution_date_str)
        processed_df = process_data(df, self.column_dict, self.columns_to_rename)
        rows = processed_df.values.tolist()
        pg_hook = PostgresHook(self.conn_id)

        full_table_name = f"{self.schema}.{self.table}_{execution_date_str}"

        self.log.info("Inserting rows into Postgres table")
        for i in range(0, len(rows), self.chunk_size):
            rows_to_insert = rows[i : i + self.chunk_size]
            pg_hook.insert_rows(
                table=full_table_name,
                rows=rows_to_insert,
                target_fields=list(processed_df.columns),
                commit_every=self.chunk_size,
                executemany=True,
                fast_executemany=True,
            )
