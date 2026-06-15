"""operator for pulling data from remote server and stashing into s3"""

from pathlib import Path
from typing import Collection

import structlog
from airflow.models import BaseOperator

from dags.common.asset.utils.data_loading import load_from_sftp_to_s3


class SFTPToS3Operator(BaseOperator):
    template_fields: Collection[str] = [
        "src_path",
        "s3_key",
        "s3_bucket",
    ]

    def __init__(
        self,
        ssh_conn_id,
        aws_conn_id,
        src_path,
        s3_bucket,
        s3_key,
        gzip_content=False,
        *args,
        **kwargs,
    ):
        super(SFTPToS3Operator, self).__init__(*args, **kwargs)
        self.logger = structlog.get_logger("sftp_s3_operator")
        self.ssh_conn_id = ssh_conn_id
        self.aws_conn_id = aws_conn_id
        self.src_path = src_path
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.gzip_content = gzip_content

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        full_path = Path(self.src_path)
        file_name = full_path.name
        root_dir = str(full_path.parent)
        load_from_sftp_to_s3(
            sftp_conn_id=self.ssh_conn_id,
            aws_conn_id=self.aws_conn_id,
            remote_rootdir=root_dir,
            remote_filename=file_name,
            s3_bucket=self.s3_bucket,
            s3_key=self.s3_key,
            gzip_content=self.gzip_content,
        )
