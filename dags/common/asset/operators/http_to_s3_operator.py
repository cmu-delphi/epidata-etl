"""operator for pulling data from REST API and stashing into s3"""

from typing import Collection

from airflow.models import BaseOperator

from dags.common.asset.utils.data_loading import load_from_http_to_s3


class HttpToS3Operator(BaseOperator):
    # templating endpoint for generated filename in va endpoint
    template_fields: Collection[str] = ("s3_key", "endpoint")

    def __init__(
        self,
        http_conn_id: str,
        aws_conn_id: str,
        endpoint: str,
        s3_bucket: str,
        s3_key: str,
        gzip_content: bool = False,
        *args,
        **kwargs,
    ):
        """
        Parameters
        ----------
        http_conn_id: airflow connection id
        endpoint: rest api endpoint
        gzip_content: if True, gzip the downloaded content before uploading

        Returns
        -------
        None
            Saves the data to S3.
        """
        super(HttpToS3Operator, self).__init__(*args, **kwargs)
        self.http_conn_id = http_conn_id
        self.aws_conn_id = aws_conn_id
        self.endpoint = endpoint
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.gzip_content = gzip_content

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        load_from_http_to_s3(
            self.http_conn_id, self.aws_conn_id, self.endpoint, self.s3_bucket, self.s3_key, self.gzip_content
        )
