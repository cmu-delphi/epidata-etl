import io
import pandas as pd
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import os

class BulkPostgresInsertOperator(BaseOperator):
    @apply_defaults
    def __init__(self, conn_id, table_name, data_path, *args, **kwargs):
        super(BulkPostgresInsertOperator, self).__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.table_name = table_name
        self.data_path = data_path
        self.chunk_size = 100000

    def execute(self, context):
        execution_date_str = context['ds_nodash']
        indicator_name = self.table_name.split(".")[0]
        source_name = self.table_name.split(".")[1]
        filename = f"{source_name}_{execution_date_str}.parquet"

        self.log.info(f"reading into {filename}")
        s3_hook = S3Hook(aws_conn_id='aws_default')
        s3_key = f"{indicator_name}/{filename}"
        s3_bucket = os.getenv('AWS_S3_BUCKET', 'localdev')
        self.log.info(f"s3_key: {s3_key}, s3_bucket: {s3_bucket}")
        file_obj = s3_hook.get_key(s3_key, bucket_name=s3_bucket)
        with io.BytesIO(file_obj.get()['Body'].read()) as buffer:
            df = pd.read_parquet(buffer)

        rows = df.values.tolist()
        pg_hook = PostgresHook(self.conn_id)
        for i in range(0,len(rows), self.chunk_size):
            rows_to_insert = rows[i:i+self.chunk_size]
            pg_hook.insert_rows(
                table=f"{self.table_name}_{execution_date_str}",
                rows=rows_to_insert,
                target_fields=list(df.columns),
                commit_every=self.chunk_size,
                executemany=True,
                fast_executemany=True
            )


