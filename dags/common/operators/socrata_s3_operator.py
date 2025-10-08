"""operator for pulling socrata data and stashing into s3"""

import re
from collections.abc import Collection
from pathlib import Path

from dags.common.hooks.socrata_hook import SocrataHook
from dags.common.operators.delphi_s3_transfer_operator import DelphiS3TransferOperator


class SocrataToS3Operator(DelphiS3TransferOperator):
    template_fields: Collection[str] = ("s3_key",)

    def __init__(
        self,
        dataset_id,
        chunk_size=500_000,
        *args,
        **kwargs,
    ):
        super(SocrataToS3Operator, self).__init__(*args, **kwargs)
        self.dataset_id = dataset_id
        self.chunk_size = chunk_size

    def get_data(self, context):  # Airflow requires `context` # noqa: ARG002
        """Pull data from Socrata API.

        This operator handles both regular data pulls and chunked data pulls.
        This is determined by the s3_key argument. If the s3_key has the format
        `prefix_YYYYMMDD_chunk_<total_chunks>_<current_chunk>.suffix`, then we are in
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

        # Determine if we're in chunked mode or not.
        # Chunked files: `prefix_chunk_<total_chunks>_<current_chunk>.suffix`
        # note that `current_chunk` is 0-indexed, `total_chunks` is count
        chunked_pattern = r".*_chunk_(\d+)_(\d+)\..*"
        chunked_match = re.match(chunked_pattern, filename)
        if chunked_match:
            chunk_count_total = int(chunked_match.group(1))
            chunk_current = int(chunked_match.group(2))
            chunked = True
        else:
            chunked = False

        if not chunked or (chunk_count_total == 1 and chunk_current == 0):
            # Regular data pull.
            self.log.info(f"Pulling full data from Socrata API in {self.file_extension} format.")
            return socrata_hook.get_data(content_type=self.file_extension)
        elif chunked_match:
            # Chunked data pull.
            self.log.info(
                f"Pulling chunk index {chunk_current} of {chunk_count_total} total chunks from Socrata API in {self.file_extension} format."
            )
            offset = chunk_current * self.chunk_size
            return socrata_hook.get_chunk(
                offset=offset,
                chunk_size=self.chunk_size,
                content_type=self.file_extension,
            )
        else:
            raise ValueError(f"Filename {filename} does not match expected patterns")
