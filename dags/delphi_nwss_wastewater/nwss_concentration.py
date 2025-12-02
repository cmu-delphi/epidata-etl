"""indicator pipeline for nwss_wastewater."""

import os
from datetime import datetime, timedelta

from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import dag
from airflow.task.trigger_rule import TriggerRule
from dotenv import load_dotenv

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nwss_wastewater.utils.constants as CONST
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.data_loading import read_csv_gz_to_list_iterator
from dags.common.utils.helper_functions import check_updates_socrata, determine_pull_source

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")

# connection ids
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

# unique-ish per dag (some may share constants)
DATASET_PREFIX = "nwss_wastewater"
DAG_ID = f"{DATASET_PREFIX}_concentration"
DATASET = "g653-rqe2"
S3_KEY = f"{DATASET_PREFIX}/{'{{ ds_nodash }}'}/concentration_{'{{ data_interval_start | ts_nodash }}'}.csv.gz"


@dag(
    dag_id=DAG_ID,
    schedule=CONST.SCHEDULE_DICT[DAG_ID],
    start_date=datetime(2024, 7, 11),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
        "nwss",
    ],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=[f"{BASE_SQL_PATH}/{DATASET_PREFIX}", f"{BASE_SQL_PATH}/common"],
    max_active_runs=1,
)
def nwss_wastewater():
    check_updates = PythonSensor(
        task_id=f"check_{DAG_ID}_updates",
        python_callable=check_updates_socrata,
        op_kwargs={"dataset_id": DATASET},
        mode="reschedule",
        timeout=60 * 10,
    )

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "concentration",
            "columns": CONST.CONCENTRATION_ALL_SOCRATA_COLUMNS,
            "source": DATASET_PREFIX,
            "runtime_environment": CONST.RUNTIME_ENVIRONMENT,
        },
    )

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        op_kwargs={
            "aws_conn_id": AWS_CONN_ID,
            "bucket": os.getenv("AWS_S3_BUCKET"),
            "source": DAG_ID,
            "key_prefix": f"{DATASET_PREFIX}/concentration_{'{{ ds_nodash }}'}",
            "pull_old_task_id": "pull_from_file",
            "pull_fresh_task_id": "pull_from_api",
        },
    )

    pull_from_api = SocrataToS3Operator(
        task_id="pull_from_api",
        dataset_id=DATASET,
        s3_key=S3_KEY,
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        aws_conn_id=AWS_CONN_ID,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    pull_from_file = S3ToSqlOperator(
        task_id="pull_from_file",
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        table=f"{DATASET_PREFIX}.concentration_{'{{ ds_nodash }}'}",
        s3_key=S3_KEY,
        column_list=list(CONST.CONCENTRATION_ALL_SOCRATA_COLUMNS.keys()),
        sql_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
        parser=lambda filepath: read_csv_gz_to_list_iterator(filepath, skip_header=True),
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    sql_init = SQLExecuteQueryOperator(
        task_id="nwss_sql_metric_init",
        conn_id="postgres_default",
        sql="concentration_pipeline_init.sql",
        params={"source": "nwss_wastewater"},
    )

    nwss_sql_pipeline = SQLExecuteQueryOperator(
        task_id="nwss_sql_pipeline",
        conn_id=PG_CONN_ID,
        sql="concentration_pipeline_run.sql",
        params={"source": DATASET_PREFIX},
    )

    create_table >> determine_pull_method
    determine_pull_method >> [pull_from_api, pull_from_file, check_updates]
    check_updates >> pull_from_api
    pull_from_api >> pull_from_file
    pull_from_file >> sql_init >> nwss_sql_pipeline


nwss_wastewater()
