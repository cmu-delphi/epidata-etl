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

    def get_data(self):
        return list(self.client.get_all(self.dataset_id))

    def get_metadata(self):
        response = self.client.get_metadata(self.dataset_id)
        return response
