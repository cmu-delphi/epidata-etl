"""Ingest quartz data into postgres."""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from dotenv import load_dotenv

from common.notifiers.slack_notifier import SlackNotifier
from common.operators.s3_postgres_operator import S3ToPostgresOperator
from common.utils.constants import DEFAULT_PARAMS
from common.utils.helper_functions import get_dag_params
from delphi_quartz_covid.utils.constants import ALL_SOURCE_COLUMNS

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
DAG_ID = "quartz_covid"

# Priority order for params:
# 1. Airflow Variables (if exists)
# 2. DAG-specific modifications to DEFAULT_PARAMS
# 3. DEFAULT_PARAMS
DEFAULT_PARAMS |= {"quartz_stash_bucket_name": "localdev"}
params = get_dag_params(f"delphi_{DAG_ID}", DEFAULT_PARAMS)


@dag(
    dag_id=DAG_ID,
    schedule=params["schedule"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[f"{BASE_SQL_PATH}/{DAG_ID}", f"{BASE_SQL_PATH}/common"],
)
def quartz_covid():
    create_source_table = SQLExecuteQueryOperator(
        task_id="create_source_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={"table_name": "pull_data", "columns": ALL_SOURCE_COLUMNS, "source": DAG_ID},
    )

    @task
    def get_s3_key(**context):
        # grab first csv given prefix
        bucket_name = params["quartz_stash_bucket_name"]
        s3_hook = S3Hook(aws_conn_id="quartz_stash")
        prefix = f"""quartz-sars/{context["ds"].replace("-", "_")}"""
        keys = s3_hook.list_keys(bucket_name=bucket_name, prefix=prefix)
        if keys:
            if len(keys) == 1 and keys[0].endswith(".csv"):
                print(f"Found single CSV file: {keys[0]}")
                return keys[0]
            else:
                raise AirflowFailException(
                    f"Unexpected files found in S3 bucket {bucket_name} and prefix {prefix}: {keys}"
                )
        else:
            raise AirflowFailException(
                f"No files found in the specified S3 bucket name {bucket_name} and prefix {prefix}."
            )

    s3_key = get_s3_key()
    pull_data_from_file = S3ToPostgresOperator(
        task_id=f"pull_{DAG_ID}_from_file",
        s3_key=s3_key,
        s3_bucket=params["quartz_stash_bucket_name"],
        aws_conn_id="quartz_stash",
        postgres_table_name=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
        postgres_conn_id="postgres_default",
        schema_types=ALL_SOURCE_COLUMNS,
        mode="truncate",
    )

    create_source_table >> s3_key >> pull_data_from_file


quartz_covid()

if __name__ == "__main__":
    quartz_covid().test()
