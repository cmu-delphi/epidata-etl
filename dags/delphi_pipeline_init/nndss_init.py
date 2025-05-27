"""pipline to initialize audit tables for nndss"""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from dotenv import load_dotenv

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
sql_path = f"{AIRFLOW_HOME}/include/sql/nndss/"
params = Variable.get("delphi_nndss", deserialize_json=True)
ALL_SOCRATA_COLUMNS = []


@dag(
    dag_id="nndss_init",
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    tags=["dev_env_init"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=sql_path,
    catchup=False,
)
def nndss_init():
    init_nndss_sql_pipeline = SQLExecuteQueryOperator(
        task_id="init_nndss_sql_pipeline",
        conn_id="postgres_default",
        sql="pipeline_init.sql",
        params={"source": "nndss"},
    )

    init_nndss_sql_pipeline


nndss_init()
