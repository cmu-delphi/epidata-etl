"""operator for pulling socrata data and stashing into s3"""

import re
from pathlib import Path
from collections.abc import Sequence
from datetime import datetime

from airflow.models import BaseOperator

from common.hooks.s3_hook_delphi import S3HookDelphi
from common.hooks.socrata_hook import SocrataHook


class SocrataToS3Operator(BaseOperator):
    template_fields: Sequence[str] = ("s3_key",)

    def __init__(
        self,
        dataset_id,
        s3_key,
        s3_bucket,
        aws_conn_id,
        chunk_size=500000,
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
        # Pull data from Socrata API into list of dicts data, each dict is a
        # row, each key - value pair is column name - value
        socrata_hook = SocrataHook(dataset_id=self.dataset_id)

        filename = Path(self.s3_key).name

        # Determine if we're in chunked mode or not.
        # Chunked files: `prefix_YYYYMMDD_<total_chunks>_<current_chunk>.suffix`
        # note that `current_chunk` is 0-indexed, `total_chunks` is count
        # Regular files: `prefix_YYYYMMDD.suffix`
        chunked_pattern = r".*_(\d{8})_(\d+)_(\d+)\..*"
        chunked_match = re.match(chunked_pattern, filename)

        full_pattern = r".*_(\d{8})\..*"
        full_match = re.match(full_pattern, filename)

        if chunked_match:
            chunk_count_total = int(chunked_match.group(2))
            chunk_current = int(chunked_match.group(3))

        if full_match or (chunked_match and chunk_count_total == 1 and chunk_current == 0):
            self.log.info("Pulling full data from Socrata API")
            data = socrata_hook.get_data()
        elif chunked_match:
            self.log.info(f"Pulling chunk index {chunk_current} of {chunk_count_total} total chunks from Socrata API")
            offset = chunk_current * self.chunk_size
            data = socrata_hook.get_chunk(
                offset=offset,
                chunk_size=self.chunk_size,
            )
        else:
            raise ValueError(f"Filename {filename} does not match expected patterns")

        if len(data) == 0:
            self.log.info("No data to save")
            return
        s3_hook = S3HookDelphi(aws_conn_id=self.aws_conn_id)
        s3_hook.list_of_dicts_to_s3_json(data, self.s3_key, self.s3_bucket)
