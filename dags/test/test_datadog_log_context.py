"""Manual probe DAG for Datadog Airflow task log context injection."""

import importlib.util
import logging
import os
import sys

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
        ctx = {k: v for k, v in os.environ.items() if k.startswith("AIRFLOW_CTX_")}
        logger = logging.getLogger("dd_probe")

        logging.getLogger("dd_probe").warning(
            "af3-probe dag_id=%s run_id=%s task_id=%s try=%s factory=%s",
            os.environ.get("AIRFLOW_CTX_DAG_ID", "MISSING"),
            os.environ.get("AIRFLOW_CTX_RUN_ID", "MISSING"),
            os.environ.get("AIRFLOW_CTX_TASK_ID", "MISSING"),
            os.environ.get("AIRFLOW_CTX_TRY_NUMBER", "MISSING"),
            logging.getLogRecordFactory().__name__,
        )

        logger.warning("af3-probe airflow_ctx=%s", dict(sorted(ctx.items())))
        logger.warning("af3-probe sys_path=%s", sys.path)
        logger.warning(
            "af3-probe module_specs sitecustomize=%s dd_airflow_log_context=%s",
            bool(importlib.util.find_spec("sitecustomize")),
            bool(importlib.util.find_spec("dd_airflow_log_context")),
        )
        logger.warning(
            "af3-probe modules_loaded sitecustomize=%s dd_airflow_log_context=%s",
            "sitecustomize" in sys.modules,
            "dd_airflow_log_context" in sys.modules,
        )

    probe_log_context()


test_datadog_log_context()


if __name__ == "__main__":
    test_datadog_log_context().test()