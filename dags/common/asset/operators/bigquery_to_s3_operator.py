"""operator for pulling data from bigquery and stashing into s3"""

from typing import Collection, Sequence

from airflow.models import BaseOperator

from dags.common.asset.utils.data_loading import load_from_bigquery_to_s3


class BigQueryToS3Operator(BaseOperator):
    template_fields: Collection[str] = (
        "bigquery_sql",
        "s3_key",
    )
    template_ext: Sequence[str] = ".sql"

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
        self.aws_conn_id = aws_conn_id
        self.bigquery_sql = bigquery_sql
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        load_from_bigquery_to_s3(
            aws_conn_id=self.aws_conn_id,
            gcp_conn_id=self.gcp_conn_id,
            bigquery_sql=self.bigquery_sql,
            s3_bucket=self.s3_bucket,
            s3_key=self.s3_key,
        )
