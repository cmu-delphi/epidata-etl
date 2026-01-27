"""hook for socrata api"""

from collections.abc import Generator
from typing import Any, Literal

import structlog
from airflow.sdk.bases.hook import BaseHook
from sodapy import Socrata


class SocrataHook(BaseHook):
    # 50,000 is the max limit for sodapy 2.2.0
    # Note that Socrata API latest version does not have this limit
    # but sodapy hasn't been updated to use it yet.
    SOCRATA_MAX_LIMIT = 50_000

    def __init__(self, dataset_id, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.logger = structlog.get_logger("socrata_hook")
        self.dataset_id = dataset_id
        token = self.get_connection("socrata_conn_id").password
        if token and token != "REPLACE_THIS_FILLER_TEXT":
            self.logger.info("Using Socrata token from connection.")
        else:
            self.logger.info("No Socrata token found in connection.")
            token = None
        self.client = Socrata(
            domain="data.cdc.gov",
            app_token=token,
            timeout=50,  # Default is 10. Increased to avoid timeouts on large datasets.
        )

    def get_data(self, content_type: Literal["csv", "json"] = "csv") -> Generator[list[Any] | dict[str, Any]]:
        """Get all the data from the dataset.

        It will hold at most SOCRATA_MAX_LIMIT (50,000) rows in memory at a
        time.

        Parameters
        ----------
        content_type: Literal["csv", "json"]
            The format to request from Socrata. Note that CSV is the default
            since it is more memory efficient.

        Returns
        -------
        Generator[list[Any] | dict[str, Any]]
            A generator with each entry representing a row in the dataset.
            If `content_type` is "csv", then each entry is a list of values, e.g.

                ["week_end", "fips", "value"]
                ["2025-01-01", "1234567890", "value"]

            If `content_type` is "json", then each entry is a dictionary, e.g.

                {"week_end": "2025-01-01", "fips": "1234567890", "value": "value"}

            Also note that the CSV format keeps returning the header row, every
            time it calls for a new page. See:
            https://github.com/afeld/sodapy/issues/107
        """
        # This function pages through the dataset `limit`-many rows at a time.
        # This is handy for processing the rows in chunks and for memory
        # efficiency. Default limit is 1000, which is very slow on large
        # datasets, so we increase the limit.
        return self.client.get_all(self.dataset_id, content_type=content_type, limit=self.SOCRATA_MAX_LIMIT)

    def get_row_count(self):
        """
        Get the total number of rows in the dataset using metadata.
        """
        metadata = self.get_metadata()
        # In theory, this should never happen, but we've had reliability issues
        # with Socrata metadata.
        try:
            count = metadata.get("columns", [{}])[0].get("cachedContents", {}).get("count", None)
            return int(count)
        except (AttributeError, IndexError, ValueError, TypeError) as e:
            raise ValueError(
                f"Failed to retrieve row count for dataset {self.dataset_id}. Check for field changes in metadata. Error: {str(e)}"
            )

    def get_chunk(
        self, offset, chunk_size, limit=SOCRATA_MAX_LIMIT, content_type: Literal["csv", "json"] = "csv"
    ) -> Generator[list[Any] | dict[str, Any]]:
        """
        Get a chunk of data from the dataset using pagination.

        TODO: This needs good unit test.

        Parameters
        ----------
        chunk_size: int
            Number of rows to fetch in total.
        offset: int
            Starting point for fetching rows (first number of rows in dataset to
            skip before starting to fetch).
        limit: int
            Number of rows to fetch per page (max 50,000 for socrata api).
        content_type: Literal["csv", "json"]
            The format to request from Socrata. Note that CSV is the default
            since it is more memory efficient.

        Returns
        -------
        Generator[list[Any] | dict[str, Any]]
            A generator with each entry representing a row in the dataset. See
            `get_data` for examples and details.
        """

        # Threshold number of rows to fetch per page by Socrata API max limit.
        if limit > self.SOCRATA_MAX_LIMIT:
            limit = self.SOCRATA_MAX_LIMIT
        # If chunk_size is less than limit, then we can just fetch the chunk_size
        # number of rows.
        if chunk_size < limit:
            limit = chunk_size
        row_count = 0

        self.logger.info(f"Fetching chunk with offset: {offset} and chunk size: {chunk_size} and limit: {limit}")

        # Keep grabbing pages of size limit until we have the chunk_size number
        # of rows.
        while row_count < chunk_size:
            # Since get() returns a generator, we can just yield from it. This
            # avoids loading all the data into memory at once.
            yield from self.client.get(self.dataset_id, limit=limit, offset=offset, content_type=content_type)
            row_count += limit
            offset += limit
            if (chunk_size - row_count) < limit:
                limit = chunk_size - row_count

    def get_metadata(self):
        return self.client.get_metadata(self.dataset_id)
