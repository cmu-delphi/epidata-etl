"""operator for pulling socrata data and stashing into s3"""

from typing import Collection, Sequence

from airflow.exceptions import AirflowFailException
from airflow.models import BaseOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

from dags.common.hooks.s3_hook_delphi import S3HookDelphi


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

        s3_hook = S3HookDelphi(aws_conn_id=self.aws_conn_id)
        s3_hook.dict_iterator_to_s3_csv_gz(data, self.s3_key, self.s3_bucket)

        self.log.info(f"Successfully saved data to S3: {self.s3_key}")

        self.log.info("Processed properly")
