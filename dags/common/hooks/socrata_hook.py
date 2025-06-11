"""hook for socrata api"""

from airflow.providers.http.hooks.http import HttpHook


class SocrataHook(HttpHook):
    def __init__(self, dataset_id, http_conn_id="socrata_conn_id", *args, **kwargs):
        super().__init__(http_conn_id=http_conn_id, *args, **kwargs)
        self.dataset_id = dataset_id
        self.method = "GET"

    def get_data(self, limit=50000):
        results = []
        offset = 0
        while True:
            response = self.run(endpoint=f"/resource/{self.dataset_id}.json?$limit={limit}&$offset={offset}")
            page = response.json()
            if not page:
                break  # exit the loop if no more results
            results.extend(page)
            offset += limit
        return results
