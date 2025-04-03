"""hook for socrata api"""

import pandas as pd
from airflow.hooks.base import BaseHook
from sodapy import Socrata


class SocrataHook(BaseHook):
    def __init__(self, socrata_token):
        self.socrata_token = socrata_token

    def get_data(self, dataset_id, limit=50000):
        client = Socrata("data.cdc.gov", self.socrata_token)
        results = []
        offset = 0
        while True:
            page = client.get(dataset_id, limit=limit, offset=offset)
            if not page:
                break  # exit the loop if no more results
            results.extend(page)
            offset += limit
        df = pd.DataFrame.from_records(results)
        return df
