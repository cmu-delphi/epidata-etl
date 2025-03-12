import os
import io
import boto3

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from common.hooks.socrata_hook import SocrataHook

class SocrataOperator(BaseOperator):

    @apply_defaults
    def __init__(self, conn_id, table_name, socrata_token, dataset_id, *args, **kwargs):
        super(SocrataOperator, self).__init__(*args, **kwargs)
        self.conn_id = conn_id
        self.table_name = table_name
        self.socrata_token = socrata_token
        self.dataset_id = dataset_id
        self.chunk_size = 100000

    def execute(self, context):
        hook = SocrataHook(socrata_token=self.socrata_token)
        df = hook.get_data(dataset_id=self.dataset_id)

        # Write the data to a parquet file
        execution_date_str = context['ds_nodash']
        indicator_name = self.table_name.split(".")[0]
        source_name = self.table_name.split(".")[1]
        s3_key = f"{indicator_name}/{source_name}_{execution_date_str}.parquet"
        s3_hook = S3Hook(aws_conn_id='aws_default')
        with io.BytesIO() as buffer:
            df.to_parquet(buffer, index=False)
            buffer.seek(0)
            s3_hook.load_file_obj(buffer, s3_key, bucket_name=os.getenv('AWS_S3_BUCKET', 'localdev'))

        # Write source data to postgres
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