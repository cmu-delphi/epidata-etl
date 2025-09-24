"""operator for pulling socrata data and stashing into s3"""

import re
from collections.abc import Collection
from pathlib import Path

from airflow.models import BaseOperator

from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.common.hooks.socrata_hook import SocrataHook


class SocrataToS3Operator(BaseOperator):
    template_fields: Collection[str] = ("s3_key",)

    def __init__(
        self,
        dataset_id,
        s3_key,
        s3_bucket,
        aws_conn_id,
        chunk_size=500_000,
        *args,
        **kwargs,
    ):
        super(SocrataToS3Operator, self).__init__(*args, **kwargs)
        self.dataset_id = dataset_id
        self.s3_key = s3_key
        self.s3_bucket = s3_bucket
        self.aws_conn_id = aws_conn_id
        self.chunk_size = chunk_size

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        """Pull data from Socrata API.

        This operator handles both regular data pulls and chunked data pulls.
        This is determined by the s3_key argument. If the s3_key has the format
        `prefix_YYYYMMDD_<total_chunks>_<current_chunk>.suffix`, then we are in
        chunked mode (and we pull the current chunk, determined by chunk_size).
        If the s3_key has the format `prefix_YYYYMMDD.suffix`, then we are in
        regular mode (and we pull the full dataset).

        Parameters
        ----------
        context: Context
            The Airflow context.

        Returns
        -------
        None
            Saves the data to S3.
        """
        # Pull data from Socrata API into list of dicts data, each dict is a
        # row, each key - value pair is column name - value
        socrata_hook = SocrataHook(dataset_id=self.dataset_id)
        filename = Path(self.s3_key).name
        if self.s3_key.endswith(".csv") or self.s3_key.endswith(".csv.gz"):
            file_extension = "csv"
        elif self.s3_key.endswith(".json") or self.s3_key.endswith(".json.gz"):
            file_extension = "json"
        else:
            raise ValueError(f"File extension {self.s3_key} is not supported. Must be csv, csv.gz, json, or json.gz.")

        # Determine if we're in chunked mode or not.
        # Chunked files: `prefix_YYYYMMDD_<total_chunks>_<current_chunk>.suffix`
        # note that `current_chunk` is 0-indexed, `total_chunks` is count
        chunked_pattern = r".*_(\d{8})_(\d+)_(\d+)\..*"
        chunked_match = re.match(chunked_pattern, filename)
        if chunked_match:
            chunk_count_total = int(chunked_match.group(2))
            chunk_current = int(chunked_match.group(3))
        # Regular files: `prefix_YYYYMMDD.suffix`
        full_pattern = r".*_(\d{8})\..*"
        full_match = re.match(full_pattern, filename)

        if full_match or (chunked_match and chunk_count_total == 1 and chunk_current == 0):
            # Regular data pull.
            self.log.info(f"Pulling full data from Socrata API in {file_extension} format.")
            data = socrata_hook.get_data(content_type=file_extension)
        elif chunked_match:
            # Chunked data pull.
            self.log.info(
                f"Pulling chunk index {chunk_current} of {chunk_count_total} total chunks from Socrata API in {file_extension} format."
            )
            offset = chunk_current * self.chunk_size
            data = socrata_hook.get_chunk(
                offset=offset,
                chunk_size=self.chunk_size,
                content_type=file_extension,
            )
        else:
            raise ValueError(f"Filename {filename} does not match expected patterns")

        s3_hook = S3HookDelphi(aws_conn_id=self.aws_conn_id)

        if file_extension == "csv":
            s3_hook.list_iterator_to_s3_csv_gz(data, self.s3_key, self.s3_bucket)
        elif file_extension == "json":
            s3_hook.list_of_dicts_to_s3_json(data, self.s3_key, self.s3_bucket)
        else:
            raise ValueError(f"File extension {file_extension} is not supported. Must be csv or json.")
