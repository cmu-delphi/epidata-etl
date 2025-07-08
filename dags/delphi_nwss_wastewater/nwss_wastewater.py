"""indicator pipeline for nwss_wastewater."""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sensors.python import PythonSensor
from dotenv import load_dotenv

from common.notifiers.slack_notifier import SlackNotifier
from common.operators.socrata_s3_operator import SocrataToS3Operator
from common.utils.data_loading import parse_json_gz_file
from common.utils.helper_functions import check_updates_socrata, determine_pull_source, get_dag_params
from delphi_nwss_wastewater.utils.constants import CONCENTRATION_ALL_SOCRATA_COLUMNS, METRIC_ALL_SOCRATA_COLUMNS

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"

# Default parameters for when Variable doesn't exist.
# Chosen arbitrarily.
DEFAULT_PARAMS = {
    "geos": ["nation", "state", "hhs", "hrr", "msa", "county"],
    "export_path": "/opt/airflow/stash/receiving",
    "schedule": "0 19 * * 5",
    "start_date": "2020-02-01",
    "dataset_id": {"concentration": "f4he-ku4r", "metric": "2ew6-ywp6"},
}

DAG_ID = "nwss_wastewater"
params = get_dag_params("delphi_nwss_wastewater", DEFAULT_PARAMS)


def check_run_type(metric_key, conc_key, bucket, **context):
    """Checks if the current DAG run is a backfill or not.
    Handle pull data accordingly.
    """
    conc_pull_type = determine_pull_source(conc_key, "concentration", bucket, **context)
    metric_pull_type = determine_pull_source(metric_key, "metric", bucket, **context)
    return metric_pull_type, conc_pull_type


@dag(
    dag_id=DAG_ID,
    schedule=params["schedule"],
    start_date=datetime(2024, 7, 11),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[f"{BASE_SQL_PATH}/nwss_wastewater", f"{BASE_SQL_PATH}/common"],
)
def nwss_wastewater():
    check_concentration_updates = PythonSensor(
        task_id="check_concentration_updates",
        python_callable=check_updates_socrata,
        op_kwargs={"dataset_id": params["dataset_id"]["concentration"]},
        mode="reschedule",
        timeout=60 * 10,
    )
    check_metric_updates = PythonSensor(
        task_id="check_metric_updates",
        python_callable=check_updates_socrata,
        op_kwargs={"dataset_id": params["dataset_id"]["metric"]},
        mode="reschedule",
        timeout=60 * 10,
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

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=check_run_type,
        op_kwargs={
            "bucket": os.getenv("AWS_S3_BUCKET"),
            "metric_key": f"{DAG_ID}/metric",
            "conc_key": f"{DAG_ID}/concentration",
        },
    )

    s3_metric_key = f"{DAG_ID}/metric_{'{{ ds_nodash }}'}.json.gz"
    pull_metric_from_api = SocrataToS3Operator(
        task_id="pull_metric_from_api",
        dataset_id=params["dataset_id"]["metric"],
        s3_key=s3_metric_key,
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        aws_conn_id="aws_default",
    )

    s3_concentration_key = f"{DAG_ID}/concentration_{'{{ ds_nodash }}'}.json.gz"
    pull_concentration_from_api = SocrataToS3Operator(
        task_id="pull_concentration_from_api",
        dataset_id=params["dataset_id"]["concentration"],
        s3_key=s3_concentration_key,
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        aws_conn_id="aws_default",
    )

    pull_metric_from_file = S3ToSqlOperator(
        task_id="pull_metric_from_file",
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        table=f"{DAG_ID}.metric_{'{{ ds_nodash }}'}",
        s3_key=s3_metric_key,
        column_list=list(METRIC_ALL_SOCRATA_COLUMNS.keys()),
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        parser=lambda filepath: parse_json_gz_file(filepath, METRIC_ALL_SOCRATA_COLUMNS),
        trigger_rule="none_failed_min_one_success",
    )

    pull_concentration_from_file = S3ToSqlOperator(
        task_id="pull_concentration_from_file",
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        table=f"{DAG_ID}.concentration_{'{{ ds_nodash }}'}",
        s3_key=s3_concentration_key,
        column_list=list(CONCENTRATION_ALL_SOCRATA_COLUMNS.keys()),
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        parser=lambda filepath: parse_json_gz_file(filepath, CONCENTRATION_ALL_SOCRATA_COLUMNS),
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

    check_concentration_updates >> create_concentration_table
    check_metric_updates >> create_metric_table
    (create_metric_table >> determine_pull_method >> [pull_metric_from_api, pull_metric_from_file])
    pull_metric_from_api >> pull_metric_from_file
    pull_metric_from_file >> nwss_sql_metric_pipeline

    (create_concentration_table >> determine_pull_method >> [pull_concentration_from_api, pull_concentration_from_file])
    pull_concentration_from_api >> pull_concentration_from_file
    pull_concentration_from_file >> nwss_sql_concentration_pipeline


nwss_wastewater()
