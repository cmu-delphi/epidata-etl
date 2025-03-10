"""Starter code for future dags."""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import BranchPythonOperator
from dotenv import load_dotenv

from airflow.decorators import dag
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from common.operators.socrata_operator import SocrataOperator
from common.operators.BulkPostgresInsertOperator import BulkPostgresInsertOperator
from delphi_nwss_wastewater.utils.constants import METRIC_ALL_COLUMNS, CONCENTRATION_ALL_COLUMNS

load_dotenv()

AIRFLOW_HOME = os.environ['AIRFLOW_HOME']
sql_path = f"{AIRFLOW_HOME}/include/sql/nwss_wastewater/"
params = Variable.get('delphi_nwss_wastewater', deserialize_json=True)
ALL_COLUMNS = []

@dag(
    dag_id="nwss_wastewater_init",
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    tags=["dev_env_init"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=sql_path
)
def sample_dag():
    init_nwss_sql_pipeline = SQLExecuteQueryOperator(
        task_id="init_nwss_sql_pipeline",
        conn_id="postgres_default",
        sql="pipeline_init.sql"
    )

    init_nwss_sql_pipeline

sample_dag()
