"""operator for pulling data from bigquery and stashing into s3"""

from typing import Collection, List, Sequence

from airflow.exceptions import AirflowFailException

from dags.common.operators.delphi_s3_transfer_operator import DelphiS3TransferOperator


class BigQueryToS3Operator(DelphiS3TransferOperator):
    template_fields: Collection[str] = (
        "bigquery_sql",
        "s3_key",
    )
    template_ext: Sequence[str] = ".sql"

    def __init__(
        self,
        gcp_conn_id,
        bigquery_sql,
        *args,
        **kwargs,
    ):
        super(BigQueryToS3Operator, self).__init__(*args, **kwargs)
        self.gcp_conn_id = gcp_conn_id
        self.bigquery_sql = bigquery_sql

    def get_data_or_path(self, context) -> List[List]:  # Airflow requires `context` # noqa: ARG002
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

        bg_hook = BigQueryHook(gcp_conn_id=self.gcp_conn_id, use_legacy_sql=False)
        df = bg_hook.get_pandas_df(sql=self.bigquery_sql)
        if df.empty:
            raise AirflowFailException("Skipping task because dataframe is empty")

        headers = df.columns.tolist()
        data_rows = df.values.tolist()
        # Combine headers and data rows
        list_of_lists_with_headers = [headers] + data_rows

        return list_of_lists_with_headers
