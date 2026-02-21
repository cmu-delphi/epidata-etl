"""indicator pipeline for nndss (notifiable diease)"""

import os
from datetime import datetime

import pendulum
import structlog
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import dag, task, task_group
from airflow.task.trigger_rule import TriggerRule
from airflow.timetables.events import EventsTimetable

import dags.common.utils.constants as GLOBAL_CONST
from dags.common.hooks.socrata_hook import SocrataHook
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.data_loading import read_csv_gz_to_list_iterator
from dags.common.utils.helper_functions import check_updates_socrata, determine_pull_source
from dags.delphi_nndss.utils.constants import ALL_SOCRATA_COLUMNS

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

# unique-ish per dag (some may share constants)
DAG_ID = "nndss"
DATASET = "x9gk-5huc"
S3_KEY = f"{DAG_ID}/{'{{ ds_nodash }}'}/nndss_{'{{ data_interval_start | ts_nodash }}'}"
CHUNK_SIZE = 500_000
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("NNDSS_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "0 0 * * 5"
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or EventsTimetable(
            event_dates=[pendulum.from_format("2024-09-13T12:00:00", "YYYY-MM-DDTHH:mm:ss")]
        )


@dag(
    dag_id=DAG_ID,
    schedule=SCHEDULE,
    start_date=datetime(2025, 2, 13),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
    ],
    template_searchpath=[f"{GLOBAL_CONST.BASE_SQL_PATH}/nndss", f"{GLOBAL_CONST.BASE_SQL_PATH}/common"],
    max_active_runs=1,
)
def nndss():
    # Static variable for current date (YYYYMMDD) to prevent day change in between tasks.
    now = pendulum.now("UTC").format("YYYYMMDD")

    # TODO: test and adjust chunk_size accordingly.
    # point is to make chunk_size big enought to be worthy of spawning another worker,
    # but small enough that we're minimizing time spent pulling in total
    task_logger = structlog.get_logger("airflow.task")

    # TODO this solution does not account for race conditions
    check_nndss_updates = PythonSensor(
        task_id=f"check_{DAG_ID}_updates",
        python_callable=check_updates_socrata,
        op_kwargs={"dataset_id": DATASET},
        mode="reschedule",
        timeout=60 * 10,
    )

    create_source_table = SQLExecuteQueryOperator(
        task_id="create_source_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "pull_data",
            "columns": ALL_SOCRATA_COLUMNS,
            "source": DAG_ID,
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        op_kwargs={
            "aws_conn_id": AWS_CONN_ID,
            "source": DAG_ID,
            "bucket": AWS_S3_BUCKET,
            "pull_fresh_task_id": "api.determine_S3_keys_from_api",
            "pull_old_task_id": "S3.determine_S3_keys_from_S3",
        },
    )

    @task(task_id="determine_S3_keys_from_api", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def determine_S3_keys_from_api():
        """
        Determine how many chunks we need to split the data into
        based on the row count and chunk size.
        """
        # TODO: Need to rework NNDSS.
        hook = SocrataHook()
        row_count = hook.get_row_count(dataset_id=DATASET)
        chunk_total = (row_count // CHUNK_SIZE) + 1

        keys = []
        for chunk in range(chunk_total):
            keys.append(f"{DAG_ID}/pull_data_{now}_chunk_{chunk_total}_{chunk}.csv.gz")

        task_logger.info(f"S3 keys to be used: {keys}")
        return keys

    @task(task_id="determine_S3_keys_from_S3", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def determine_S3_keys_from_S3():
        """
        Determine S3 keys representing data chunks, from existing files in S3.
        """
        prefix = f"{DAG_ID}/pull_data_{now}"
        task_logger.info("Determining S3 keys from bucket:", AWS_S3_BUCKET, "with prefix:", prefix)
        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        keys = s3_hook.list_keys(bucket_name=AWS_S3_BUCKET, prefix=prefix, delimiter="/")

        # TODO: validate keys (correct chunk count based on naming, etc)
        task_logger.info(f"S3 keys found: {keys}")
        return keys

    @task_group(group_id="api")
    def api():
        S3_keys_from_api = determine_S3_keys_from_api()
        pull_from_api = SocrataToS3Operator.partial(
            task_id=f"pull_{DAG_ID}_from_api",
            aws_conn_id=AWS_CONN_ID,
            s3_bucket=AWS_S3_BUCKET,
            dataset_id=DATASET,
            chunk_size=CHUNK_SIZE,
            retries=5,
            retry_delay=pendulum.duration(seconds=20),
            retry_exponential_backoff=True,
        ).expand(
            s3_key=S3_keys_from_api,
        )
        S3_keys_from_api >> pull_from_api

    api = api()

    @task_group(group_id="S3")
    def S3():
        S3_keys_from_S3 = determine_S3_keys_from_S3()
        pull_from_S3 = S3ToSqlOperator.partial(
            task_id=f"pull_{DAG_ID}_from_S3",
            s3_bucket=AWS_S3_BUCKET,
            table=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
            column_list=list(ALL_SOCRATA_COLUMNS.keys()),
            sql_conn_id=PG_CONN_ID,
            aws_conn_id=AWS_CONN_ID,
            parser=lambda filepath: read_csv_gz_to_list_iterator(filepath, ALL_SOCRATA_COLUMNS),
            trigger_rule="all_done",
            commit_every=CHUNK_SIZE,
            retries=5,
            retry_delay=pendulum.duration(seconds=10),
            retry_exponential_backoff=True,
            queue="s3-to-sql",
        ).expand(
            s3_key=S3_keys_from_S3,
        )
        S3_keys_from_S3 >> pull_from_S3

    S3 = S3()

    nndss_sql_pipeline = SQLExecuteQueryOperator(
        task_id="nndss_sql_pipeline",
        conn_id=PG_CONN_ID,
        sql="pipeline_run.sql",
        params={"source": DAG_ID},
    )

    create_source_table >> determine_pull_method >> [check_nndss_updates, api, S3]
    check_nndss_updates >> api
    api >> S3 >> nndss_sql_pipeline


nndss()

if __name__ == "__main__":
    nndss().test()
