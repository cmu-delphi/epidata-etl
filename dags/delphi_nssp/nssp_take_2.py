import os
from datetime import datetime, timedelta
from pathlib import Path
import json
from dotenv import load_dotenv

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from common.operators.socrata_operator import SocrataOperator

load_dotenv()

AIRFLOW_HOME = os.environ['AIRFLOW_HOME']
params_str = Variable.get('delphi_nssp')
params = json.loads(params_str)
sql_path = f"{AIRFLOW_HOME}/include/sql/nssp/"

@dag(
    dag_id="nssp_take_2",
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=sql_path
)
def nssp_take_2():
    create_nssp_table = SQLExecuteQueryOperator(
        task_id="create_nssp_table",
        conn_id="postgres_default",
        sql="create_nssp_table.sql",
    )

    # pull_nssp_data = SocrataOperator(
    #     task_id="pull_nssp_data",
    #     conn_id="tutorial_pg_conn",
    # )
    create_nssp_table

nssp_take_2()

