"""Starter code for future dags."""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from dotenv import load_dotenv

from common.notifiers.slack_notifier import SlackNotifier
from common.utils.data_loading import parse_json_gz_file
from common.utils.helper_functions import determine_pull_source


load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
DAG_ID = "source"

# airflow variables are used for variables that benefits from being able to change on the fly
# eg) geos when we want to get a subset of geo resolution
params = Variable.set({
    "delphi_source": {
        "geos": ["nation", "state", "hhs", "hrr", "msa", "county"],
        "schedule": "0 19 * * 5", # subject to change
    }
})
params_get = Variable.get(f"delphi_{DAG_ID}", deserialize_json=True)

ALL_SOURCE_COLUMNS = []
DAG_ID = "source"


@dag(
    dag_id=DAG_ID,
    schedule=params["schedule"],
    # the start date is when the source data is first available
    start_date=datetime.strptime("2025-06-18", "%Y-%m-%d"),
    # this flag prevents automatically backfilling when first initializing / deploying the dat
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    # the convention for the search path is source specific sql files which needs to be created under the base sql path
    # and the directory named as the source name / dag id
    template_searchpath=[f"{BASE_SQL_PATH}/{DAG_ID}", f"{BASE_SQL_PATH}/common"],
)
def source():
    create_source_table = SQLExecuteQueryOperator(
        task_id=f"create_{DAG_ID}_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "source.pull_data",
            "columns": ALL_SOURCE_COLUMNS,
            "source": DAG_ID,
        },
    )

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        op_kwargs={
            "source": DAG_ID,
            "bucket": os.getenv("AWS_S3_BUCKET"),
            "key_prefix": f"{DAG_ID}/pull_data",
        },
    )

    # pull operator needs to be defined in:
    # common/operator (if potential multiple source)
    # in the source dir _template if unique
    # or use existing Operator if applicable (eg socrata operator)

    pull_data_from_source = EmptyOperator(
        task_id=f"pull_{DAG_ID}_from_api", # the task id needs match the format as specified in determine_pull_source
        conn_id="postgres_default",
        table_name="source.pull_data",
    )

    pull_data_from_file = S3ToSqlOperator(
        task_id=f"pull_{DAG_ID}_from_file",
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        table=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
        s3_key=f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}.json.gz",
        column_list=list(ALL_SOURCE_COLUMNS.keys()),
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        parser=lambda filepath: parse_json_gz_file(filepath, ALL_SOURCE_COLUMNS),
    )

    (create_source_table >> determine_pull_method >> [pull_data_from_source, pull_data_from_file])


source()

if __name__ == "__main__":
    source().test()
