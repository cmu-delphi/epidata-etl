"""indicator pipeline for nwss_wastewater."""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from dotenv import load_dotenv

from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.data_loading import parse_json_gz_file
from dags.common.utils.helper_functions import check_updates_socrata, determine_pull_source
from dags.delphi_nwss_wastewater.utils.constants import CONCENTRATION_ALL_SOCRATA_COLUMNS, METRIC_ALL_SOCRATA_COLUMNS

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

# unique-ish per dag (some may share constants)
DAG_ID = "nwss_wastewater"

# TODO need to split the datasets into 2
params = {"dataset_id": {"concentration": "g653-rqe2", "metric": "2ew6-ywp6"}}


def check_run_type(metric_key, conc_key, bucket, **context):
    """Checks if the current DAG run is a backfill or not.
    Handle pull data accordingly.
    """
    conc_pull_type = determine_pull_source(conc_key, "concentration", bucket, **context)
    metric_pull_type = determine_pull_source(metric_key, "metric", bucket, **context)
    return metric_pull_type, conc_pull_type


@dag(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2024, 7, 11),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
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
        conn_id=PG_CONN_ID,
        sql="create_source_tables.sql",
        params={
            "table_name": "concentration",
            "columns": CONCENTRATION_ALL_SOCRATA_COLUMNS,
            "source": DAG_ID,
        },
    )

    create_metric_table = SQLExecuteQueryOperator(
        task_id="create_metric_table",
        conn_id=PG_CONN_ID,
        sql="create_source_tables.sql",
        params={"table_name": "metric", "columns": METRIC_ALL_SOCRATA_COLUMNS, "source": DAG_ID},
    )

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=check_run_type,
        op_kwargs={
            "bucket": AWS_S3_BUCKET,
            "metric_key": f"{DAG_ID}/metric_{'{{ ds_nodash }}'}",
            "conc_key": f"{DAG_ID}/concentration_{'{{ ds_nodash }}'}",
        },
    )

    s3_metric_key = f"{DAG_ID}/metric_{'{{ ds_nodash }}'}.json.gz"
    pull_metric_from_api = SocrataToS3Operator(
        task_id="pull_metric_from_api",
        dataset_id=params["dataset_id"]["metric"],
        s3_key=s3_metric_key,
        s3_bucket=AWS_S3_BUCKET,
        aws_conn_id=AWS_CONN_ID,
    )

    s3_concentration_key = f"{DAG_ID}/concentration_{'{{ ds_nodash }}'}.json.gz"
    pull_concentration_from_api = SocrataToS3Operator(
        task_id="pull_concentration_from_api",
        dataset_id=params["dataset_id"]["concentration"],
        s3_key=s3_concentration_key,
        s3_bucket=AWS_S3_BUCKET,
        aws_conn_id=AWS_CONN_ID,
    )

    pull_metric_from_file = S3ToSqlOperator(
        task_id="pull_metric_from_file",
        s3_bucket=AWS_S3_BUCKET,
        table=f"{DAG_ID}.metric_{'{{ ds_nodash }}'}",
        s3_key=s3_metric_key,
        column_list=list(METRIC_ALL_SOCRATA_COLUMNS.keys()),
        sql_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
        parser=lambda filepath: parse_json_gz_file(filepath, METRIC_ALL_SOCRATA_COLUMNS),
        trigger_rule="none_failed_min_one_success",
    )

    pull_concentration_from_file = S3ToSqlOperator(
        task_id="pull_concentration_from_file",
        s3_bucket=AWS_S3_BUCKET,
        table=f"{DAG_ID}.concentration_{'{{ ds_nodash }}'}",
        s3_key=s3_concentration_key,
        column_list=list(CONCENTRATION_ALL_SOCRATA_COLUMNS.keys()),
        sql_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
        parser=lambda filepath: parse_json_gz_file(filepath, CONCENTRATION_ALL_SOCRATA_COLUMNS),
        trigger_rule="none_failed_min_one_success",
    )

    nwss_sql_metric_pipeline = SQLExecuteQueryOperator(
        task_id="nwss_sql_metric_pipeline",
        conn_id=PG_CONN_ID,
        sql="metric_pipeline_run.sql",
        params={"source": DAG_ID},
    )

    nwss_sql_concentration_pipeline = SQLExecuteQueryOperator(
        task_id="nwss_sql_concentration_pipeline",
        conn_id=PG_CONN_ID,
        sql="concentration_pipeline_run.sql",
        params={"source": DAG_ID},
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
