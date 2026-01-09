"""Pophive (Github) indicator pipeline."""

import copy
import os
from datetime import datetime, timedelta

import pendulum
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import Asset, dag, task, task_group
from dotenv import load_dotenv

import dags.delphi_pophive.utils.constants as CONST
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.http_to_s3_operator import HttpToS3Operator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.constants import VERSIONING_DAG_RUN_PARAMS
from dags.common.utils.helper_functions import (
    determine_pull_source,
    generate_s3_key,
    get_report_ts_actual,
    get_report_ts_nominal,
)

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

# unique-ish per dag (some may share constants)
DAG_ID = "pophive"
S3_KEY = "{{ ti.xcom_pull(task_ids='generate_s3_key') }}"
GEOS = os.getenv("POPHIVE_GEOS", "state").split(",")
LONG_TABLE_NAME = "pophive_long_{{ ds_nodash }}"
SOURCE_TABLE_NAME = "pull_data_{{ ds_nodash }}"
POKE_INTERVAL_MINUTES = 15
# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
DAG_REPORT_CADENCE = "week"


@dag(
    dag_id=DAG_ID,
    schedule="0 0 * * *",
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(hours=24),
    # TODO: So on deploy, we run into memory issues when all the geo tasks run
    # together. Using max_active_tis_per_dag=1 on GeomapOperator doesn't do
    # enough, since they still run in parallel. This is a blunt way to limit
    # task concurrency. If your local machine has plenty of memory, you may
    # comment this out to speed up DAG execution.
    max_active_tasks=20,
    template_searchpath=[
        f"{BASE_SQL_PATH}/pophive",
        f"{BASE_SQL_PATH}/common",
        f"{BASE_SQL_PATH}/common/versioning",
        f"{BASE_SQL_PATH}/common/geomap",
    ],
    params={**VERSIONING_DAG_RUN_PARAMS},
    # TODO: Lower to 1 after env-based scheduling is implemented
    max_active_runs=2,
)
def pophive():
    def check_updates(conn_id, owner, repo, path):
        """
        hits github api for checking latest file update from cdc github repo
        """
        http_hook = HttpHook(http_conn_id=conn_id, method="GET")
        endpoint = f"repos/{owner}/{repo}/commits?path={path}&per_page=1"

        response = http_hook.run(endpoint)
        if response.status_code == 200:
            data = response.json()[0]
            commiter_update_str = data["commit"]["author"]["date"]
            updated_ts = pendulum.parse(commiter_update_str)
            return updated_ts.diff(pendulum.now()).in_minutes() < POKE_INTERVAL_MINUTES
        else:
            return False

    # TODO this solution does not account for race conditions
    check_pophive_updates = PythonSensor(
        task_id=f"check_{DAG_ID}_updates",
        python_callable=check_updates,
        op_kwargs={
            "conn_id": "github_api_default",
            "owner": "PopHIVE",
            "repo": "Ingest",
            "path": "data/epic/standard/weekly.csv.gz",
        },
        mode="reschedule",
        poke_interval=60 * POKE_INTERVAL_MINUTES,
        timeout=60 * 60 * 24,
    )

    create_pophive_table = SQLExecuteQueryDoubleOperator(
        task_id="create_pull_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": DAG_ID,
            "table_name": SOURCE_TABLE_NAME,
            "columns": CONST.COMMON_SOURCE_COLUMNS,
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    create_long_table = SQLExecuteQueryDoubleOperator(
        task_id="create_long_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": DAG_ID,
            "table_name": LONG_TABLE_NAME,
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "time_value": "DATE",
                "val": "DOUBLE PRECISION",
            },
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    s3_key = generate_s3_key(DAG_ID, AWS_CONN_ID, AWS_S3_BUCKET)

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        op_kwargs={
            "source": DAG_ID,
            "bucket": AWS_S3_BUCKET,
            "aws_conn_id": AWS_CONN_ID,
            "pull_old_task_id": f"pull_{DAG_ID}_from_s3",
        },
        do_xcom_push=False,
    )

    # This task is only used to cleanup empty tables during backfill, if we
    # encounter a day without an S3 file.
    cleanup_unused_tables = SQLExecuteQueryDoubleOperator(
        task_id="cleanup_unused_tables",
        conn_id=PG_CONN_ID,
        sql=f"""
            DROP TABLE IF EXISTS {DAG_ID}.{LONG_TABLE_NAME};
            DROP TABLE IF EXISTS {DAG_ID}.pull_data_{{{{ ds_nodash }}}};
        """,
    )

    owner = "PopHIVE"
    repo = "Ingest"
    path = "data/epic/standard/weekly.csv.gz"
    pull_pophive_from_api = HttpToS3Operator(
        task_id=f"pull_{DAG_ID}_from_api",
        http_conn_id="github_raw_content_default",
        endpoint=f"/{owner}/{repo}/refs/heads/main/{path}",
        response_type="csv.gz",
        s3_bucket=AWS_S3_BUCKET,
        s3_key=S3_KEY,
        aws_conn_id="aws_default",
        trigger_rule="none_failed_min_one_success",
    )
    pull_pophive_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{DAG_ID}_from_s3",
        s3_bucket=AWS_S3_BUCKET,
        s3_key=S3_KEY,
        postgres_table_name=f"{DAG_ID}.{SOURCE_TABLE_NAME}",
        schema_types=CONST.COMMON_SOURCE_COLUMNS,
        postgres_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
        # week_end comes in the format "2022-10-01T00:00:00.000"
        datetime_formats={"%Y-%m-%d": "time"},
        mode="truncate",
        truncate_ragged_lines=True,
        trigger_rule="none_failed_min_one_success",
    )

    # TODO: Standardize this across DAGs?
    table_name_normalized = "pull_data_normalized_{{ ds_nodash }}"
    normalize_pophive_table = SQLExecuteQueryDoubleOperator(
        task_id="normalize_pophive_table",
        conn_id=PG_CONN_ID,
        sql="normalize_pophive_table.sql",
        params={
            "source": DAG_ID,
            "from_table_name": SOURCE_TABLE_NAME,
            "to_table_name": table_name_normalized,
            "columns_to_check": list(CONST.SIGNAL_COLUMNS.keys()),
            "key_columns": CONST.NORMALIZED_KEY_COLUMNS,
            "rename_column_mapping": list(CONST.COMMON_SIGNALS_MAP.items()),
            "all_columns": list(CONST.COMMON_SOURCE_COLUMNS.keys()),
            "int_columns": CONST.INT_COLUMNS,
            "float_columns": CONST.FLOAT_COLUMNS,
        },
    )

    extract_pophive_long_table = SQLExecuteQueryDoubleOperator(
        task_id="extract_pophive_long_table",
        conn_id=PG_CONN_ID,
        sql="signal_data.sql",
        params={
            "source": DAG_ID,
            "source_table_name": table_name_normalized,
            "long_table_name": LONG_TABLE_NAME,
            "columns_to_check": list(CONST.SIGNAL_COLUMNS.keys()),
        },
    )
 
    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=PG_CONN_ID,
        ssh_conn_id="acquisition_ssh_default",
        cronicle_conn_id="cronicle_default",
        time_type="week",
    )

    # Versioning MVP.
    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
    versioning_tasks = make_versioning_tasks(
        PG_CONN_ID,
        DAG_ID,
        column_types={
            "signal": "VARCHAR(255)",
            "geo_type": "VARCHAR(255)",
            "geo_value": "VARCHAR(255)",
            "fill_method": "VARCHAR(255)",
            "time_value": "DATE",
            "val": "DOUBLE PRECISION",
        },
        primary_keys=["signal", "geo_type", "geo_value", "fill_method", "time_value"],
        source_table_name=LONG_TABLE_NAME,
        report_ts_nominal=get_report_ts_nominal(DAG_REPORT_CADENCE),
        report_ts_actual=get_report_ts_actual(),
        raw_file_name=s3_key,
        value_column="val",
    )

    (
        s3_key
        >> create_pophive_table
        >> create_long_table
        >> determine_pull_method
        >> [
            pull_pophive_from_api,
            pull_pophive_from_s3,
            check_pophive_updates,
            cleanup_unused_tables,
        ]
    )
    (check_pophive_updates >> pull_pophive_from_api >> pull_pophive_from_s3 >> normalize_pophive_table >> extract_pophive_long_table >> versioning_tasks["before"] >> acquisition_task)


pophive()

if __name__ == "__main__":
    pophive().test()
