"""
test dag to test bigquery connection
"""

from airflow.sdk import dag, task
from pendulum import datetime, duration


@dag(
    start_date=datetime(2023, 4, 18),
    schedule=None,
    catchup=False,
    tags=["dev", "tests"],
    default_args={
        "retries": 1,
        "retry_delay": duration(seconds=10),
        "retry_exponential_backoff": True,
        "max_retry_delay": duration(hours=2),
        "sla": duration(seconds=2),
    },
)
def test_bigquery():
    @task
    def ping_bigquery():
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

        bg_hook = BigQueryHook(gcp_conn_id="gcp_conn_default", use_legacy_sql=False)
        query = f"""
        select
            max(date)
        from `bigquery-public-data.covid19_symptom_search.symptom_search_sub_region_1_daily`
            where country_region_code = "US";
        """
        results = bg_hook.get_pandas_df(query)
        return results

    ping_bigquery()


test_bigquery()

if __name__ == "__main__":
    test_bigquery().test()
