"""hook for socrata api"""

import requests
import structlog
from airflow.sdk.bases.hook import BaseHook


class SocrataHook(BaseHook):
    def __init__(self, socrata_conn_id: str = "socrata_default", *, retry: bool = True, **kwargs):
        super().__init__(**kwargs)
        self.socrata_conn_id = socrata_conn_id
        self.slogger = structlog.get_logger("socrata_hook")
        self._retry = retry

    def _get(self, url: str, **kwargs) -> requests.Response:
        def _do() -> requests.Response:
            r = requests.get(url, **kwargs)
            r.raise_for_status()
            return r

        if self._retry:
            from dags.common.asset.utils.helper_functions import retry_transient_http

            return retry_transient_http(_do)()
        return _do()

    def get_data(self, dataset_id, limit=10_000_000) -> requests.Response:  # pragma: no cover
        token = self.get_connection(self.socrata_conn_id).password
        if token and token != "REPLACE_THIS_FILLER_TEXT":
            self.slogger.info("Using Socrata token from connection")
            headers = {"X-App-Token": token}
        else:
            self.slogger.info("No Socrata token found in connection.")
            headers = {}

        return self._get(
            f"https://data.cdc.gov/resource/{dataset_id}.csv?$limit={limit}",
            headers=headers,
            stream=True,
            timeout=30,
        )

    def get_metadata(self, dataset_id):  # pragma: no cover
        return self._get(f"https://data.cdc.gov/api/views/{dataset_id}.json", timeout=30).json()
