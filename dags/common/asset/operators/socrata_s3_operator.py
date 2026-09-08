"""operator for pulling socrata data and stashing into s3"""

from collections.abc import Collection
from typing import Literal

import structlog
from airflow.models import BaseOperator

from dags.common.asset.utils.data_loading import load_from_socrata_to_s3, load_from_socrata_to_s3_parquet
from dags.common.core import http_retry


class SocrataToS3Operator(BaseOperator):
    template_fields: Collection[str] = ("s3_key", "dataset_id")

    def __init__(
        self,
        socrata_conn_id: str,
        aws_conn_id: str,
        dataset_id: str,
        s3_bucket: str,
        s3_key: str,
        output_format: Literal["csv.gz", "parquet"] = "csv.gz",
        *args,
        **kwargs,
    ):
        kwargs = {**http_retry.TASK_RETRY_ARGS, **kwargs}
        super(SocrataToS3Operator, self).__init__(*args, **kwargs)
        self.socrata_conn_id = socrata_conn_id
        self.aws_conn_id = aws_conn_id
        self.dataset_id = dataset_id
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.output_format = output_format
        self.logger = structlog.get_logger("socrata_s3_operator")

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        loader = load_from_socrata_to_s3_parquet if self.output_format == "parquet" else load_from_socrata_to_s3
        loader(self.aws_conn_id, self.socrata_conn_id, self.dataset_id, self.s3_bucket, self.s3_key)
