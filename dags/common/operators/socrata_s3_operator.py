"""operator for pulling socrata data and stashing into s3"""

import re
from collections.abc import Collection
from pathlib import Path

import structlog

from dags.common.hooks.socrata_hook import SocrataHook
from dags.common.operators.delphi_s3_transfer_operator import DelphiS3TransferOperator


class SocrataToS3Operator(DelphiS3TransferOperator):
    template_fields: Collection[str] = ("s3_key", "dataset_id")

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
        self.logger = structlog.get_logger("socrata_s3_operator")

    def get_data(self, context):  # Airflow requires `context` # noqa: ARG002
        """Pull data from Socrata API.

        This operator handles both regular data pulls and chunked data pulls.
        This is determined by the s3_key argument. If the s3_key has the format
        `[dag_id]/[ds_nodash]/[prefix]__[run_timestamp]_chunk_[n_chunks]_[chunk].[ext]`, then we are in
        chunked mode (and we pull the current chunk, determined by chunk_size).
        If the s3_key has the format `[dag_id]/[ds_nodash]/[prefix]__[run_timestamp].[ext]`, then we are in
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
        # Chunked files: `[dag_id]/[ds_nodash]/[prefix]__[run_timestamp]_chunk_[n_chunks]_[chunk].[ext]`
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
            self.logger.info(
                "Pulling full data from Socrata API.", file_extension=self.file_extension, dataset_id=self.dataset_id
            )
            return socrata_hook.get_data(content_type=self.file_extension)
        elif chunked_match:
            # Chunked data pull.
            self.logger.info(
                "Pulling chunks from Socrata API.",
                chunk_current=chunk_current,
                chunk_count_total=chunk_count_total,
                file_extension=self.file_extension,
                dataset_id=self.dataset_id,
            )
            offset = chunk_current * self.chunk_size
            return socrata_hook.get_chunk(
                offset=offset,
                chunk_size=self.chunk_size,
                content_type=self.file_extension,
            )
        else:
            raise ValueError(f"Filename {filename} does not match expected patterns")
