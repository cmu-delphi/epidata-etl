"""
'''
Starter code for future dags.

This file also serves as high level documentation of how our pipeline works.

Any changes that would impact the pipeline (eg: pipeline design, changes in common)
should reflect the changes in this file.
'''
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import dag

from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.utils.data_loading import read_csv_gz_to_list_iterator
from dags.common.utils.helper_functions import determine_pull_source

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")

# connection ids
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

# unique-ish per dag
DAG_ID = "source"
ALL_SOURCE_COLUMNS = dict() # usually moved to a seperate constant file if too long
DATASET_ID = "test" # dataset identifier used for socrata / cdc sources

@dag(
    dag_id=DAG_ID,
    schedule=None,
    # the start date is when the source data is first available
    start_date=datetime.strptime("2025-06-18", "%Y-%m-%d"),
    # this flag prevents automatically backfilling when first initializing / deploying the dat
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR],
    # the convention for the search path is source specific sql files which needs to be created under the base sql path
    # and the directory named as the source name / dag id
    template_searchpath=[f"{BASE_SQL_PATH}/{DAG_ID}", f"{BASE_SQL_PATH}/common"],
    max_active_runs=1,
)
def source():
    overwrite_flag = RUNTIME_ENVIRONMENT in ["local", "development"]

    # TODO this solution does not account for race conditions
    check_updates = PythonSensor(
        task_id=f"check_{DAG_ID}_updates",
        python_callable=lambda x: True, # need to create a custom function
        op_kwargs={"dataset_id": DATASET_ID},
        mode="reschedule",
        timeout=60 * 10,
    )

    create_source_table = SQLExecuteQueryOperator(
        task_id=f"create_{DAG_ID}_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "source.pull_data",
            "columns": ALL_SOURCE_COLUMNS,
            "source": DAG_ID,
            "overwrite": overwrite_flag,
        },
    )

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        op_kwargs={
            "source": DAG_ID,
            "bucket": AWS_S3_BUCKET,
            "key_prefix": f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}",
            # if the task_id can't conform to the default task_id naming paradigm
            # "pull_fresh_task_id": "pull_socrata_to_s3",
            # "pull_old_task_id": "upload_s3_to_postgres",
        },
    )

    '''
    pull operator needs to be defined in:
    - common/operator (if potential multiple source)
    - in the source dir if unique
    - or use existing Operator if applicable (eg socrata operator)
    '''

    pull_data_from_source = EmptyOperator(
        # the default behavior is the task id needs match the format as specified in determine_pull_source
        # or the task_id must be defined under the op_kwargs of determine_pull_method 'pull_fresh_task'
        task_id=f"pull_{DAG_ID}_from_api",
        s3_key=f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}.json.gz",
        # if using a custom operator, you need to make sure that the s3_key parameter set as a template field
        s3_bucket=AWS_S3_BUCKET,
        aws_conn_id=AWS_CONN_ID,
        # this will ensure for manual runs that it will skip sensor and just pull from source
        trigger_rule="none_failed_min_one_success"
    )

    '''
    There are two ways of pulling from s3:
    - S3ToSqlOperator from the providers package
    - S3ToPostgresOperator defined under common/operator
    '''

    pull_data_from_file = S3ToSqlOperator(
        # the default behavior is the task id needs match the format as specified in determine_pull_source
        # or the task_id must be defined under the op_kwargs of determine_pull_method 'pull_old_task'
        task_id=f"pull_{DAG_ID}_from_file",
        s3_bucket=AWS_S3_BUCKET,
        table=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
        s3_key=f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}.csv.gz",
        column_list=list(ALL_SOURCE_COLUMNS.keys()),
        sql_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
        parser=lambda filepath: read_csv_gz_to_list_iterator(filepath, skip_header=True)
    )

    pull_data_from_file2 = S3ToPostgresOperator(
        task_id=f"pull_{DAG_ID}_from_file2",
        s3_key=f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}.json.gz",
        aws_conn_id=AWS_CONN_ID,
        postgres_table_name=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
        postgres_conn_id=PG_CONN_ID,
        schema_types=ALL_SOURCE_COLUMNS,
        s3_bucket=AWS_S3_BUCKET,
        mode="drop-create" if overwrite_flag else "create",
        trigger_rule="none_failed_min_one_success",
    )


    (create_source_table >> determine_pull_method >> [pull_data_from_source, pull_data_from_file, check_updates])
    check_updates >> pull_data_from_source
    pull_data_from_source >> pull_data_from_file
    '''
    Same dag dependencies, but with using the custom s3 to postgres operator

    (create_source_table >> determine_pull_method >> [pull_data_from_source, pull_data_from_file2, check_updates])
    check_updates >> pull_data_from_source
    pull_data_from_source >> pull_data_from_file2

    '''



source()

if __name__ == "__main__":
    source().test()
"""