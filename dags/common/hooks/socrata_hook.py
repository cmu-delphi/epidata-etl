"""hook for socrata api"""

from airflow.hooks.base import BaseHook
from sodapy import Socrata


class SocrataHook(BaseHook):
    def __init__(self, dataset_id, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.dataset_id = dataset_id
        self.client = Socrata(
            domain="data.cdc.gov",
            app_token=self.get_connection("socrata_conn_id").get_password(),
            timeout=30,  # default is 10. Increased to avoid timeouts on large datasets
        )

    # 50,000 is the max limit for sodapy 2.2.0
    # Note that Socrata API latest version does not have this limit
    # but sodapy hasn't been updated to use it yet.
    SOCRATA_MAX_LIMIT = 50000

    def get_data(self):
        # This function pages through the dataset `limit`-many rows at a time.
        # Default is 1000, which is very slow on large datasets.
        return list(self.client.get_all(self.dataset_id, limit=self.SOCRATA_MAX_LIMIT))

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

    def get_chunk(self, offset, chunk_size, limit=SOCRATA_MAX_LIMIT):
        """
        Get a chunk of data from the dataset using pagination.
        chunk_size: number of rows to fetch in total
        offset: starting point for fetching rows (first number of rows in dataset to skip before starting to fetch)
        limit: number of rows to fetch per page (max 50,000 for socrata api)

        TODO: This needs good unit test
        """

        results = []
        if limit > self.SOCRATA_MAX_LIMIT:
            limit = self.SOCRATA_MAX_LIMIT
        if chunk_size < limit:
            limit = chunk_size
        row_count = 0

        self.log.info(f"Fetching chunk with offset: {offset} and chunk size: {chunk_size} and limit: {limit}")

        while row_count < chunk_size:
            page = self.client.get(self.dataset_id, limit=limit, offset=offset)
            row_count += limit
            results.extend(page)
            offset += limit
            if (chunk_size - row_count) < limit:
                limit = chunk_size - row_count
        return results

    def get_metadata(self):
        response = self.client.get_metadata(self.dataset_id)
        return response
