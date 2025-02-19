"""Starter code for future dags."""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import BranchPythonOperator
from dotenv import load_dotenv

from airflow.decorators import dag
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.empty import EmptyOperator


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

def check_backfill(**context):
    """
    Checks if the current DAG run is a backfill.
    """
    # Access the current DAG run and its run type
    dag_run = context['dag_run']

    # Check the run type (manual, backfill, or scheduled)
    run_type = dag_run.run_type

    # Determine if it's a backfill based on the run type
    backfill_file =  Path(f"{params['raw_backup_path']}/{context['ds_nodash']}.csv")
    if run_type != 'backfill' and backfill_file.is_file() and backfill_file.exists():
        return "pull_data_from_file"
    else:
        return "pull_data"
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
        python_callable=check_backfill,
        provide_context=True
    )

    # pull operator needs to be defined in:
    # common/operator (if potential multiple source)
    # in the source dir _template if unique
    # or use existing Operator if applicable (eg socrata operator)

    pull_data_from_source = EmptyOperator(
        task_id="pull_data_from_source",
        conn_id="postgres_default",
        table_name="source.pull_data",
        data_path=params["raw_backup_path"],
    )

    pull_data_from_file = SQLExecuteQueryOperator(
        task_id="pull_source_data_from_file",
        conn_id="postgres_default",
        sql="pull_source_data_from_file.sql",
        params={"table_name": "source.pull_data",
                "data_path": f"{params["raw_backup_path"]}",
                "columns": ", ".join(ALL_COLUMNS.keys())
                }
    )

    create_source_table >> determine_pull_method >> [pull_data_from_source, pull_data_from_file]

sample_dag()

if __name__ == "__main__":
    sample_dag().test()