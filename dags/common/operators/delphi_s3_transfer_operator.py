"""operator base operator to transfer source data into s3"""

import os
from abc import ABC, abstractmethod
from collections.abc import Collection
from pathlib import Path

from airflow.models import BaseOperator


class DelphiS3TransferOperator(BaseOperator, ABC):
    """Base Operator for loading data to S3.

    Only provides the methods of compression and streaming to write the data into S3. Any specific operator, such as `BigQueryToS3Operator` needs to provide a `get_data` method that provides the data as a (streaming) `csv` or `json`

    Parameters
    ----------
    s3_key: str
        Name of the S3 file "path". The ending specifies the method used
    s3_bucket: str
        Name of the bucket
    aws_conn_id: str
        Name of the aws connection to use (likely just "aws_default")
    """

    template_fields: Collection[str] = ["s3_key", "s3_bucket", "aws_conn_id"]

    def __init__(
        self,
        s3_key,
        s3_bucket,
        aws_conn_id,
        is_file=False,
        *args,
        **kwargs,
    ):
        super(DelphiS3TransferOperator, self).__init__(*args, **kwargs)
        self.s3_key = s3_key
        self.s3_bucket = s3_bucket
        self.aws_conn_id = aws_conn_id
        self.is_file = is_file

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        """
        Parameters
        ----------
        context: Context
            The Airflow context.

        Returns
        -------
        None
            Saves the data to S3.
        """
        from dags.common.hooks.s3_hook_delphi import S3HookDelphi

        # TODO currently self.file_extension used in socrata_s3_transfer; fix scorata_s3_transfer to directly use s3_key
        if self.s3_key.endswith(".csv") or self.s3_key.endswith(".csv.gz"):
            self.file_extension = "csv"
        elif self.s3_key.endswith(".json") or self.s3_key.endswith(".json.gz"):
            self.file_extension = "json"
        elif self.s3_key.endswith(".parquet"):
            self.file_extension = "parquet"
        else:
            raise ValueError(
                f"File extension {self.s3_key} is not supported. Must be csv, csv.gz, json, json.gz, or parquet."
            )

        result = self.get_data_or_path(context)

        s3_hook = S3HookDelphi(aws_conn_id=self.aws_conn_id)
        if isinstance(result, Path):
            s3_hook.load_file(filename=result, key=self.s3_key, bucket_name=self.s3_bucket)
            os.remove(result)
        else:
            if self.file_extension == "csv":
                s3_hook.list_iterator_to_s3_csv_gz(result, self.s3_key, self.s3_bucket)
            elif self.file_extension == "json":
                s3_hook.list_of_dicts_to_s3_json(result, self.s3_key, self.s3_bucket)

    @abstractmethod
    def get_data_or_path(self, context):
        """
        method that needs to be implemented in child class.

        for data that's being stored as a csv file (specified by s3_key parameter)
        The return value must include headers
        """
        raise NotImplementedError("Need to impliment in sub class")
