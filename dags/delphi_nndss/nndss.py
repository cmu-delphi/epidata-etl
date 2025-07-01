"""indicator pipeline for nndss (notifiable diease)"""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sensors.python import PythonSensor
from dotenv import load_dotenv

from common.notifiers.slack_notifier import SlackNotifier
from common.operators.socrata_s3_operator import SocrataToS3Operator
from common.utils.data_loading import parse_json_gz_file
from common.utils.helper_functions import check_updates_socrata, determine_pull_source
from delphi_nndss.utils.constants import ALL_SOCRATA_COLUMNS

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
params = Variable.get("delphi_nndss", deserialize_json=True)
DAG_ID = "nndss"


@dag(
    dag_id=DAG_ID,
    schedule=params["schedule"],
    # TODO need to replace with source start date
    start_date=datetime(2025, 7, 1),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[f"{BASE_SQL_PATH}/nndss", f"{BASE_SQL_PATH}/common"],
)
def nndss():
    # TODO this solution does not account for race conditions
    check_nndss_updates = PythonSensor(
        task_id=f"check_{DAG_ID}_updates",
        python_callable=check_updates_socrata,
        op_kwargs={"dataset_id": params["dataset_id"]},
        mode="reschedule",
        timeout=60 * 10,
    )

    create_source_table = SQLExecuteQueryOperator(
        task_id="create_source_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={"table_name": "pull_data", "columns": ALL_SOCRATA_COLUMNS, "source": DAG_ID},
    )

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        provide_context=True,
        op_kwargs={"source": DAG_ID, "bucket": os.getenv("AWS_S3_BUCKET"), "key_prefix": f"{DAG_ID}/pull_data"},
    )

    s3_key = f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}.json.gz"
    pull_from_api = SocrataToS3Operator(
        task_id=f"pull_{DAG_ID}_from_api",
        aws_conn_id="aws_default",
        s3_key=s3_key,
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        dataset_id=params["dataset_id"],
    )

    pull_from_file = S3ToSqlOperator(
        task_id=f"pull_{DAG_ID}_from_file",
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        table=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
        s3_key=s3_key,
        column_list=list(ALL_SOCRATA_COLUMNS.keys()),
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        parser=lambda filepath: parse_json_gz_file(filepath, ALL_SOCRATA_COLUMNS),
        trigger_rule="none_failed_min_one_success",
    )

    nndss_sql_pipeline = SQLExecuteQueryOperator(
        task_id="nndss_sql_pipeline",
        conn_id="postgres_default",
        sql="pipeline_run.sql",
        params={"source": DAG_ID},
    )

    check_nndss_updates >> create_source_table >> determine_pull_method >> [pull_from_api, pull_from_file]
    pull_from_api >> pull_from_file
    pull_from_file >> nndss_sql_pipeline


nndss()

if __name__ == "__main__":
    nndss().test()
