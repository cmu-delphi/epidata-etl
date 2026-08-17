"""hook for socrata api"""

import requests
import structlog
from airflow.sdk.bases.hook import BaseHook


class SocrataHook(BaseHook):
    def __init__(self, socrata_conn_id: str = "socrata_default", *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.socrata_conn_id = socrata_conn_id
        self.slogger = structlog.get_logger("socrata_hook")

    def get_data(self, dataset_id, limit=10_000_000) -> requests.Response:  # pragma: no cover
        # Get Socrata token.
        token = self.get_connection(self.socrata_conn_id).password
        if token and token != "REPLACE_THIS_FILLER_TEXT":
            self.slogger.info("Using Socrata token from connection")
            headers = {"X-App-Token": token}
        else:
            self.slogger.info("No Socrata token found in connection.")
            headers = {}

        # Setup a streaming request for a file from Socrata.
        r = requests.get(
            f"https://data.cdc.gov/resource/{dataset_id}.csv?$limit={limit}",
            headers=headers,
            stream=True,
            timeout=30,
        )
        r.raise_for_status()
        return r

    def get_metadata(self, dataset_id):  # pragma: no cover
        r = requests.get(f"https://data.cdc.gov/api/views/{dataset_id}.json", timeout=30)
        r.raise_for_status()
        return r.json()
