"""operator for pulling data from REST API and stashing into s3"""

from typing import Collection

from airflow.models import BaseOperator

from dags.common.asset.utils.data_loading import load_from_http_to_s3
from dags.common.core import http_retry


class HttpToS3Operator(BaseOperator):
    # url is templated so callers can build it from XCom/run params
    template_fields: Collection[str] = ("s3_key", "url")

    def __init__(
        self,
        aws_conn_id: str,
        url: str,
        s3_bucket: str,
        s3_key: str,
        gzip_content: bool = False,
        *args,
        **kwargs,
    ):
        """
        Parameters
        ----------
        url: full url to download from
        gzip_content: if True, gzip the downloaded content before uploading

        Returns
        -------
        None
            Saves the data to S3.
        """
        kwargs = {**http_retry.TASK_RETRY_ARGS, **kwargs}
        super(HttpToS3Operator, self).__init__(*args, **kwargs)
        self.aws_conn_id = aws_conn_id
        self.url = url
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.gzip_content = gzip_content

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        load_from_http_to_s3(self.aws_conn_id, self.url, self.s3_bucket, self.s3_key, self.gzip_content)
