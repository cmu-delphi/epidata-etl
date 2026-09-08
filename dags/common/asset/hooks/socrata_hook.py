"""hook for socrata api"""

import requests
import structlog
from airflow.sdk.bases.hook import BaseHook

from dags.common.core import http_retry


class SocrataHook(BaseHook):
    def __init__(self, socrata_conn_id: str = "socrata_default", *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.socrata_conn_id = socrata_conn_id
        self.slogger = structlog.get_logger("socrata_hook")

    def get_data(self, dataset_id, limit=10_000_000) -> requests.Response:  # pragma: no cover
        token = self.get_connection(self.socrata_conn_id).password
        if token and token != "REPLACE_THIS_FILLER_TEXT":
            self.slogger.info("Using Socrata token from connection")
            headers = {"X-App-Token": token}
        else:
            self.slogger.info("No Socrata token found in connection.")
            headers = {}

        # Streaming: retries cover opening the connection, not a failure mid-stream.
        return http_retry.request(
            "GET",
            f"https://data.cdc.gov/resource/{dataset_id}.csv?$limit={limit}",
            headers=headers,
            stream=True,
            timeout=30,
        )

    def get_metadata(self, dataset_id):  # pragma: no cover
        return http_retry.request("GET", f"https://data.cdc.gov/api/views/{dataset_id}.json", timeout=30).json()
