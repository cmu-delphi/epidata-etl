"""Starter code for future dags."""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import BranchPythonOperator
from dotenv import load_dotenv

from airflow.decorators import dag
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from common.operators.stash_pull_operator import StashPullOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

load_dotenv()

AIRFLOW_HOME = os.environ['AIRFLOW_HOME']
sql_path = f"{AIRFLOW_HOME}/include/sql/source/"

params = Variable.set({'delphi_source':
                             {
                                 "geos": [
                                     "nation",
                                     "state",
                                     "hhs",
                                     "hrr",
                                     "msa",
                                     "county"
                                 ],
                                 "raw_backup_path": "/opt/airflow/stash/raw_data_backups",
                                 "export_path": "/opt/airflow/stash/receiving",
                                 "schedule_interval": "0 19 * * 5",
                                 "start_date": "2020-02-01"
                             }})
params_get = Variable.get('delphi_source', deserialize_json=True)
ALL_COLUMNS = []

def check_run_type(key, bucket, **context):
    """
    Checks if the current DAG run is a backfill or not.
    Handle pull data accordingly.
    """
    # Access the current DAG run and its run type
    dag_run = context['dag_run']

    # Check the run type (manual, backfill, or scheduled)
    run_type = dag_run.run_type

    # Check if the key is in S3
    s3_hook = S3Hook(aws_conn_id="aws_default")
    try:
        good_key = s3_hook.head_object(key=key, bucket_name=bucket)
    except Exception:
        good_key = False

    if run_type == 'backfill':
        # Pull from file if possible, else stop backfill for that nwss type
        return "pull_nssp_data_from_file" if good_key else None
    else:
        # Pull from file if possible, else pull from API
        return "pull_nssp_data_from_file" if good_key else "pull_nssp_data_from_api"
@dag(
    dag_id="sample_dag",
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=sql_path
)
def sample_dag():
    create_source_table = SQLExecuteQueryOperator(
        task_id="create_source_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "source.pull_data",
            "columns": ALL_COLUMNS,
            "source": "source"
        }
    )

    determine_pull_method = BranchPythonOperator(
        task_id='determine_pull_method',
        python_callable=check_run_type,
        op_kwargs={
            "bucket": "localdev",
            "key": f"nssp/pull_data_{params['start_date']}.parquet",
        }
    )

    # pull operator needs to be defined in:
    # common/operator (if potential multiple source)
    # in the source dir _template if unique
    # or use existing Operator if applicable (eg socrata operator)

    pull_data_from_source = EmptyOperator(
        task_id="pull_data_from_source",
        conn_id="postgres_default",
        table_name="source.pull_data"
    )

    pull_nssp_data_from_file = StashPullOperator(
        task_id="pull_source_data_from_file",
        conn_id="postgres_default",
        table_name="source.pull_data"
    )

    create_source_table >> determine_pull_method >> [pull_data_from_source, pull_data_from_file]

sample_dag()

if __name__ == "__main__":
    sample_dag().test()