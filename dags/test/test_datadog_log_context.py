"""Manual probe DAG for Datadog Airflow task log context injection."""

import logging
import os

from airflow.sdk import dag, task
from pendulum import datetime


@dag(
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dev", "tests", "datadog"],
)
def test_datadog_log_context():
    @task
    def probe_log_context():
        logging.getLogger("dd_probe").warning(
            "af3-probe dag_id=%s run_id=%s task_id=%s try=%s factory=%s",
            os.environ.get("AIRFLOW_CTX_DAG_ID", "MISSING"),
            os.environ.get("AIRFLOW_CTX_RUN_ID", "MISSING"),
            os.environ.get("AIRFLOW_CTX_TASK_ID", "MISSING"),
            os.environ.get("AIRFLOW_CTX_TRY_NUMBER", "MISSING"),
            logging.getLogRecordFactory().__name__,
        )

    probe_log_context()


test_datadog_log_context()


if __name__ == "__main__":
    test_datadog_log_context().test()