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
sql_path = f"{AIRFLOW_HOME}/include/sql/nssp/"

params = Variable.get('delphi_nssp', deserialize_json=True)
signals_dict = params.get("signals")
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
        sql="create_nssp_tables.sql",
        params={
            "table_name": "nssp.pull_data"
        }
    )

    pull_nssp_data = SocrataOperator(
        task_id="pull_nssp_data",
        conn_id="postgres_default",
        table_name="nssp.pull_data",
        socrata_token=params["socrata_token"],
        dataset_id=params["dataset_id"],
        data_path=params["raw_backup_path"],
    )

    for col_name, signal_name in signals_dict.items():
        chunk_to_signal = SQLExecuteQueryOperator(
            task_id=f"{signal_name}_data",
            conn_id="postgres_default",
            sql="signal_data.sql",
            params={"result_table_name": f"nssp.{signal_name}",

                    "col_name": col_name,
                    "source_table": "nssp.pull_data"},
        )

        pull_nssp_data >> chunk_to_signal


    create_nssp_table >> pull_nssp_data

nssp_take_2()

