"""pipline to initialize audit tables for nwss_wastewater"""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from dotenv import load_dotenv

from common.utils.helper_functions import get_dag_params

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
sql_path = f"{AIRFLOW_HOME}/include/sql/nwss_wastewater/"

# Default parameters for when Variable doesn't exist.
# Chosen arbitrarily.
DEFAULT_PARAMS = {
    "start_date": "2020-02-01",
}

ALL_SOCRATA_COLUMNS = []
params = get_dag_params("delphi_nwss_wastewater", DEFAULT_PARAMS)


@dag(
    dag_id="nwss_wastewater_init",
    schedule=None,
    # Note change the start date to first offical run?
    start_date=datetime(2025, 6, 25),
    tags=["dev_env_init"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=sql_path,
    catchup=False,
)
def sample_dag():
    init_nwss_sql_metric_pipeline = SQLExecuteQueryOperator(
        task_id="init_nwss_sql_metric_pipeline",
        conn_id="postgres_default",
        sql="metric_pipeline_init.sql",
        params={"source": "nwss_wastewater"},
    )

    init_nwss_sql_concentration_pipeline = SQLExecuteQueryOperator(
        task_id="init_nwss_sql_concetration_pipeline",
        conn_id="postgres_default",
        sql="concentration_pipeline_init.sql",
        params={"source": "nwss_wastewater"},
    )

    [init_nwss_sql_metric_pipeline, init_nwss_sql_concentration_pipeline]


sample_dag()
