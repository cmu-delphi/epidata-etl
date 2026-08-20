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
        plugins_dir = "/usr/local/airflow/plugins"
        sitecustomize_path = f"{plugins_dir}/sitecustomize.py"
        dd_context_path = f"{plugins_dir}/dd_airflow_log_context.py"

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

        logger.warning(
            "af3-probe plugin_files sitecustomize_exists=%s dd_context_exists=%s",
            os.path.exists(sitecustomize_path),
            os.path.exists(dd_context_path),
        )

        try:
            plugin_entries = sorted(os.listdir(plugins_dir))
        except Exception as err:
            plugin_entries = [f"ERROR: {type(err).__name__}: {err}"]
        logger.warning("af3-probe plugins_dir_entries=%s", plugin_entries)

        for module_name in ("sitecustomize", "dd_airflow_log_context"):
            try:
                __import__(module_name)
                logger.warning("af3-probe import_attempt %s=ok", module_name)
            except Exception as err:
                logger.warning(
                    "af3-probe import_attempt %s=error %s: %s",
                    module_name,
                    type(err).__name__,
                    err,
                )

    probe_log_context()


test_datadog_log_context()


if __name__ == "__main__":
    test_datadog_log_context().test()