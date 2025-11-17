"""operator for pulling data from remote server and stashing into s3"""

from pathlib import Path
from typing import Collection

import structlog
from airflow.providers.sftp.hooks.sftp import SFTPHook

from dags.common.operators.delphi_s3_transfer_operator import DelphiS3TransferOperator


class SFTPToS3Operator(DelphiS3TransferOperator):
    template_fields: Collection[str] = ["src_path", "temp_path", "s3_key", "s3_bucket", "aws_conn_id", "src_path"]

    def __init__(
        self,
        ssh_conn_id,
        src_path,
        temp_path,
        create_intermediate_dirs=False,
        *args,
        **kwargs,
    ):
        super(SFTPToS3Operator, self).__init__(*args, **kwargs)
        self.logger = structlog.get_logger("sftp_s3_operator")
        self.ssh_conn_id = ssh_conn_id
        self.src_path = src_path
        self.temp_path = temp_path
        self.create_intermediate_dirs = create_intermediate_dirs
        self.is_file = True

    def get_data_or_path(self, context):  # Airflow requires `context` # noqa: ARG002
        sftp_hook = SFTPHook(ssh_conn_id=self.ssh_conn_id)
        if self.create_intermediate_dirs:
            dest_path = Path(self.temp_path).parent
            dest_path.mkdir(parents=True, exist_ok=True)

        sftp_hook.retrieve_file(self.src_path, self.temp_path)
        return Path(self.temp_path)
