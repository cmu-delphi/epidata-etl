"""operator for pulling socrata data and stashing into s3"""

from typing import Sequence

from airflow.exceptions import AirflowFailException
from airflow.models import BaseOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.utils.decorators import apply_defaults

from dags.common.utils.data_loading import compress_json


class BigQueryToS3Operator(BaseOperator):
    template_fields = (
        "bigquery_sql",
        "s3_key",
    )
    template_ext: Sequence[str] = ".sql"

    @apply_defaults
    def __init__(
        self,
        gcp_conn_id,
        aws_conn_id,
        bigquery_sql,
        s3_bucket,
        s3_key,
        *args,
        **kwargs,
    ):
        super(BigQueryToS3Operator, self).__init__(*args, **kwargs)
        self.gcp_conn_id = gcp_conn_id
        self.bigquery_sql = bigquery_sql
        self.aws_conn_id = aws_conn_id
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        bg_hook = BigQueryHook(gcp_conn_id=self.gcp_conn_id, use_legacy_sql=False)
        df = bg_hook.get_pandas_df(sql=self.bigquery_sql)
        if df.empty:
            raise AirflowFailException("Skipping task because dataframe is empty")

        data = df.to_dict(orient="records")

        compressed_bytes_data = compress_json(data)
        s3_hook = S3Hook(aws_conn_id=self.aws_conn_id)
        s3_hook.load_bytes(bytes_data=compressed_bytes_data, key=self.s3_key, bucket_name=self.s3_bucket, replace=True)
        self.log.info(f"Successfully saved data to S3: {self.s3_key}")

        self.log.info("Processed properly")
