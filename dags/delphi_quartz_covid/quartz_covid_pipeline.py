"""Ingest quartz data into postgres."""

import os

import pendulum
import structlog
from airflow.exceptions import AirflowFailException
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag, task
from airflow.timetables.events import EventsTimetable

import dags.common.core.constants as GLOBAL_CONST
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.utils.helper_functions import make_create_schema_task
from dags.delphi_quartz_covid.utils.constants import ALL_SOURCE_COLUMNS

DAG_ID = "quartz_covid"
QUARTZ_STASH_S3_BUCKET = os.getenv("QUARTZ_STASH_S3_BUCKET", "localdev")
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("QUARTZ_COVID_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or None
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or EventsTimetable(
            event_dates=[pendulum.from_format("2024-09-13T12:00:00", "YYYY-MM-DDTHH:mm:ss")]
        )


@dag(
    dag_id=DAG_ID,
    schedule=SCHEDULE,
    start_date=pendulum.DateTime(2020, 5, 26),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
        "quartz",
    ],
    template_searchpath=[f"{GLOBAL_CONST.BASE_SQL_PATH}/{DAG_ID}", f"{GLOBAL_CONST.BASE_SQL_PATH}/common"],
    max_active_runs=1,
)
def quartz_covid():
    overwrite_flag = RUNTIME_ENVIRONMENT in ["local", "development"]

    create_source_table = SQLExecuteQueryOperator(
        task_id="create_source_table",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "pull_data",
            "columns": ALL_SOURCE_COLUMNS,
            "source": DAG_ID,
            "overwrite": overwrite_flag,
        },
    )

    @task
    def get_s3_key(**context):
        # grab first csv given prefix
        logger = structlog.get_logger("get_s3_key")

        s3_hook = S3Hook(aws_conn_id="quartz_stash")
        prefix = f"""quartz-sars/{context["ds"].replace("-", "_")}"""
        keys = s3_hook.list_keys(bucket_name=QUARTZ_STASH_S3_BUCKET, prefix=prefix)
        if keys:
            if len(keys) == 1 and keys[0].endswith(".csv"):
                logger.info("Found single CSV file: ", keys[0])
                return keys[0]
            else:
                raise AirflowFailException(
                    f"Unexpected files found in S3 bucket {QUARTZ_STASH_S3_BUCKET} and prefix {prefix}: {keys}"
                )
        else:
            raise AirflowFailException(
                f"No files found in the specified S3 bucket name {QUARTZ_STASH_S3_BUCKET} and prefix {prefix}."
            )

    s3_key = get_s3_key()

    pull_data_from_file = S3ToPostgresOperator(
        task_id=f"pull_{DAG_ID}_from_file",
        aws_conn_id="quartz_stash",
        postgres_conn_id="postgres_default",
        s3_bucket=QUARTZ_STASH_S3_BUCKET,
        s3_key=s3_key,
        postgres_table_name=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
        schema_types=ALL_SOURCE_COLUMNS,
        mode="drop-create" if overwrite_flag else "create",
    )

    create_schemas = make_create_schema_task(DAG_ID, versioning_schema=None)
    create_schemas >> create_source_table >> s3_key >> pull_data_from_file


quartz_covid()

if __name__ == "__main__":
    quartz_covid().test()
