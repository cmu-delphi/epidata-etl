"""indicator pipeline for nwss_wastewater."""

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
from common.utils.helper_functions import determine_pull_source, parse_data

from delphi_nwss_wastewater.utils.constants import CONCENTRATION_ALL_SOCRATA_COLUMNS, METRIC_ALL_SOCRATA_COLUMNS

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
params = Variable.get("delphi_nwss_wastewater", deserialize_json=True)
DAG_ID = "nwss_wastewater"


def check_run_type(metric_key, conc_key, bucket, **context):
    """Checks if the current DAG run is a backfill or not.
    Handle pull data accordingly.
    """
    conc_pull_type = determine_pull_source("concentration", conc_key, bucket, **context)
    metric_pull_type = determine_pull_source("metric", metric_key, bucket, **context)
    return metric_pull_type, conc_pull_type


@dag(
    dag_id=DAG_ID,
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[f"{BASE_SQL_PATH}/nwss_wastewater", f"{BASE_SQL_PATH}/common"],
)
def nwss_wastewater():
    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=check_run_type,
        op_kwargs={
            "bucket": os.getenv("AWS_S3_BUCKET"),
            "metric_key": f"{DAG_ID}/metric",
            "conc_key": f"{DAG_ID}/concentration",
        },
    )

    create_concentration_table = SQLExecuteQueryOperator(
        task_id="create_concentration_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "concentration",
            "columns": CONCENTRATION_ALL_SOCRATA_COLUMNS,
            "source": "nwss_wastewater",
        },
    )

    create_metric_table = SQLExecuteQueryOperator(
        task_id="create_metric_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={"table_name": "metric", "columns": METRIC_ALL_SOCRATA_COLUMNS, "source": "nwss_wastewater"},
    )

    pull_metric_from_api = SocrataOperator(
        task_id="pull_metric_from_api",
        aws_conn_id="aws_default",
        s3_key=f"{DAG_ID}/metric_{'{{ ds_nodash }}'}.json.gz",
        dataset_id=params["dataset_id"]["metric"],
        socrata_token=params["socrata_token"],
    )

    pull_concentration_from_api = SocrataOperator(
        task_id="pull_concentration_from_api",
        aws_conn_id="aws_default",
        s3_key=f"{DAG_ID}/concentration_{'{{ ds_nodash }}'}.json.gz",
        socrata_token=params["socrata_token"],
        dataset_id=params["dataset_id"]["concentration"],
    )

    pull_metric_from_file = S3ToSqlOperator(
        task_id="pull_metric_from_file",
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        table=f"{DAG_ID}.metric_{'{{ ds_nodash }}'}",
        s3_key=f"{DAG_ID}/metric_{'{{ ds_nodash }}'}.json.gz",
        column_list=list(METRIC_ALL_SOCRATA_COLUMNS.keys()),
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        parser=lambda filepath: parse_data(filepath, METRIC_ALL_SOCRATA_COLUMNS),
        trigger_rule="none_failed_min_one_success",
    )

    pull_concentration_from_file = S3ToSqlOperator(
        task_id="pull_concentration_from_file",
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        table=f"{DAG_ID}.concentration_{'{{ ds_nodash }}'}",
        s3_key=f"{DAG_ID}/concentration_{'{{ ds_nodash }}'}.json.gz",
        column_list=list(CONCENTRATION_ALL_SOCRATA_COLUMNS.keys()),
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        parser=lambda filepath: parse_data(filepath, CONCENTRATION_ALL_SOCRATA_COLUMNS),
        trigger_rule="none_failed_min_one_success",
    )

    nwss_sql_metric_pipeline = SQLExecuteQueryOperator(
        task_id="nwss_sql_metric_pipeline",
        conn_id="postgres_default",
        sql="metric_pipeline_run.sql",
        params={"source": "nwss_wastewater"},
    )

    nwss_sql_concentration_pipeline = SQLExecuteQueryOperator(
        task_id="nwss_sql_concentration_pipeline",
        conn_id="postgres_default",
        sql="concentration_pipeline_run.sql",
        params={"source": "nwss_wastewater"},
    )

    create_metric_table >> determine_pull_method >> [pull_metric_from_api, pull_metric_from_file]
    pull_metric_from_api >> pull_metric_from_file
    pull_metric_from_file >> nwss_sql_metric_pipeline

    (create_concentration_table >> determine_pull_method >> [pull_concentration_from_api, pull_concentration_from_file])
    pull_concentration_from_api >> pull_concentration_from_file
    pull_concentration_from_file >> nwss_sql_concentration_pipeline


nwss_wastewater()
