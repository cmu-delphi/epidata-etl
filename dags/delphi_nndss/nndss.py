"""indicator pipeline for nndss (notifiable diease)"""

import logging
import os
from datetime import datetime, timedelta

import pendulum
from airflow.decorators import dag, task, task_group
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.trigger_rule import TriggerRule
from dotenv import load_dotenv

from common.hooks.socrata_hook import SocrataHook
from common.notifiers.slack_notifier import SlackNotifier
from common.operators.socrata_s3_operator import SocrataToS3Operator
from common.utils.constants import DEFAULT_PARAMS
from common.utils.data_loading import parse_json_gz_file
from common.utils.helper_functions import check_updates_socrata, determine_pull_source, get_dag_params
from delphi_nndss.utils.constants import ALL_SOCRATA_COLUMNS

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
DAG_ID = "nndss"
params = get_dag_params("delphi_nndss", DEFAULT_PARAMS)


@dag(
    dag_id=DAG_ID,
    schedule=params["schedule"],
    start_date=datetime(2025, 2, 13),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[f"{BASE_SQL_PATH}/nndss", f"{BASE_SQL_PATH}/common"],
)
def nndss():
    # Static variable for current date (YYYYMMDD) to prevent day change in between tasks.
    now = pendulum.now("UTC").format("YYYYMMDD")

    # TODO: test and adjust chunk_size accordingly.
    # point is to make chunk_size big enought to be worthy of spawning another worker,
    # but small enough that we're minimizing time spent pulling in total
    chunk_size = params.get("chunk_size", 500000)

    task_logger = logging.getLogger("airflow.task")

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
        op_kwargs={
            "source": DAG_ID,
            "bucket": os.getenv("AWS_S3_BUCKET"),
            "key_prefix": f"{DAG_ID}/pull_data_{now}",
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
        hook = SocrataHook(dataset_id=params["dataset_id"])
        row_count = hook.get_row_count()
        chunk_total = (row_count // chunk_size) + 1

        keys = []
        for chunk in range(chunk_total):
            keys.append(f"{DAG_ID}/pull_data_{now}_{chunk_total}_{chunk}.json.gz")

        task_logger.info(f"S3 keys to be used: {keys}")
        return keys

    @task(task_id="determine_S3_keys_from_S3", trigger_rule="none_failed_min_one_success")
    def determine_S3_keys_from_S3():
        """
        Determine S3 keys representing data chunks, from existing files in S3.
        """
        bucket = os.getenv("AWS_S3_BUCKET")
        prefix = f"{DAG_ID}/pull_data_{now}"
        task_logger.info("Determining S3 keys from bucket:", bucket, "with prefix:", prefix)
        s3_hook = S3Hook(aws_conn_id="aws_default")
        keys = s3_hook.list_keys(bucket_name=bucket, prefix=prefix, delimiter="/")

        # TODO: validate keys (correct chunk count based on naming, etc)
        task_logger.info(f"S3 keys found: {keys}")
        return keys

    @task_group(group_id="api")
    def api():
        S3_keys_from_api = determine_S3_keys_from_api()
        pull_from_api = SocrataToS3Operator.partial(
            task_id=f"pull_{DAG_ID}_from_api",
            aws_conn_id="aws_default",
            s3_bucket=os.getenv("AWS_S3_BUCKET"),
            dataset_id=params["dataset_id"],
            chunk_size=chunk_size,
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
            s3_bucket=os.getenv("AWS_S3_BUCKET"),
            table=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
            column_list=list(ALL_SOCRATA_COLUMNS.keys()),
            sql_conn_id="postgres_default",
            aws_conn_id="aws_default",
            parser=lambda filepath: parse_json_gz_file(filepath, ALL_SOCRATA_COLUMNS),
            trigger_rule="all_done",
            commit_every=chunk_size,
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
        conn_id="postgres_default",
        sql="pipeline_run.sql",
        params={"source": DAG_ID},
    )

    create_source_table >> determine_pull_method >> [check_nndss_updates, api, S3]
    check_nndss_updates >> api
    api >> S3 >> nndss_sql_pipeline


nndss()

if __name__ == "__main__":
    nndss().test()
