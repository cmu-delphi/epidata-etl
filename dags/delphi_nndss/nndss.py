"""indicator pipeline for nndss (notifiable diease)"""

import os
from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from dotenv import load_dotenv

from common.notifiers.slack_notifier import SlackNotifier
from common.operators.socrata_operator import SocrataOperator
from common.utils.helper_functions import determine_pull_source, process_data
from delphi_nndss.utils.constants import ALL_COLUMNS, ALL_COLUMNS_PANDAS, COLUMNS_TO_RENAME

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
params = Variable.get("delphi_nndss", deserialize_json=True)
DAG_ID = "nndss"


@dag(
    dag_id=DAG_ID,
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[f"{BASE_SQL_PATH}/nndss", f"{BASE_SQL_PATH}/common"],
)
def nndss():
    create_source_table = SQLExecuteQueryOperator(
        task_id="create_source_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={"table_name": "pull_data", "columns": ALL_COLUMNS, "source": DAG_ID},
    )

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        provide_context=True,
        op_kwargs={"source": DAG_ID, "bucket_name": "localdev", "key_prefix": f"{DAG_ID}/pull_data"},
    )

    pull_from_api = SocrataOperator(
        task_id=f"pull_{DAG_ID}_from_api",
        conn_id="postgres_default",
        schema=DAG_ID,
        table="pull_data",
        dataset_id=params["dataset_id"],
        socrata_token=params["socrata_token"],
        column_dict=ALL_COLUMNS_PANDAS,
    )

    pull_from_file = S3ToSqlOperator(
        task_id=f"pull_{DAG_ID}_from_file",
        s3_bucket="localdev",
        table=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
        s3_key=f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}.parquet",
        column_list=list(ALL_COLUMNS.keys()),
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        parser=lambda filepath: process_data(
            pd.read_parquet(filepath), ALL_COLUMNS_PANDAS, COLUMNS_TO_RENAME
        ).values.tolist(),
    )
    nndss_sql_pipeline = SQLExecuteQueryOperator(
        task_id="nndss_sql_pipeline",
        conn_id="postgres_default",
        sql="pipeline_run.sql",
        trigger_rule="one_success",
        params={"source": DAG_ID},
    )
    create_source_table >> determine_pull_method >> [pull_from_api, pull_from_file]

    [pull_from_api, pull_from_file] >> nndss_sql_pipeline


nndss()

if __name__ == "__main__":
    nndss().test()
