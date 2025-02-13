"""Starter code for future dags."""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import BranchPythonOperator
from dotenv import load_dotenv

from airflow.decorators import dag
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from common.operators.socrata_operator import SocrataOperator
from delphi_nwss_wastewater.utils.constants import METRIC_ALL_COLUMNS, CONCENTRATION_ALL_COLUMNS

load_dotenv()

AIRFLOW_HOME = os.environ['AIRFLOW_HOME']
sql_path = f"{AIRFLOW_HOME}/include/sql/nwss_wastewater/"
params = Variable.get('delphi_nwss_wastewater', deserialize_json=True)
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
    # if run_type != 'backfill' and backfill_file.is_file() and backfill_file.exists():
    #     return "pull_data_from_file"
    # else:
    #     return "pull_data"
    return "pull_metric_from_api", "pull_concentration_from_api"
@dag(
    dag_id="nwss_wastewater",
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=sql_path
)
def sample_dag():
    create_concentration_table = SQLExecuteQueryOperator(
        task_id="create_concentration_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "concentration",
            "columns": CONCENTRATION_ALL_COLUMNS,
            "source": "nwss_wastewater"
        }
    )

    create_metric_table = SQLExecuteQueryOperator(
        task_id="create_metric_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "metric",
            "columns": METRIC_ALL_COLUMNS,
            "source": "nwss_wastewater"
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

    # pull_data_from_source = SocrataOperator(
    #     task_id="pull_data_from_source",
    #     conn_id="postgres_default",
    #     table_name="nwss_wastewater.pull_data",
    #     data_path=params["raw_backup_path"],
    # )

    pull_metric_from_api = SocrataOperator(
        task_id="pull_metric_from_api",
        conn_id="postgres_default",
        table_name="nwss_wastewater.metric",
        dataset_id=params["dataset_id"]["metric"],
        socrata_token=params["socrata_token"],
        data_path=params["raw_backup_path"],
    )

    pull_concentration_from_api = SocrataOperator(
        task_id="pull_concentration_from_api",
        conn_id="postgres_default",
        table_name="nwss_wastewater.concentration",
        data_path=params["raw_backup_path"],
        socrata_token=params["socrata_token"],
        dataset_id = params["dataset_id"]["concentration"],
    )


    pull_metric_from_file = SQLExecuteQueryOperator(
        task_id="pull_metric_from_file",
        conn_id="postgres_default",
        sql="pull_source_data_from_file.sql",
        params={"table_name": "nwss_wastewater.metric",
                "data_path": f"{params["raw_backup_path"]}",
                "columns": ", ".join(METRIC_ALL_COLUMNS.keys())
                }
    )


    pull_concentration_from_file = SQLExecuteQueryOperator(
        task_id="pull_concentration_from_file",
        conn_id="postgres_default",
        sql="pull_source_data_from_file.sql",
        params={"table_name": "nwss_wastewater.concentration",
                "data_path": f"{params["raw_backup_path"]}",
                "columns": ", ".join(CONCENTRATION_ALL_COLUMNS.keys())
                }
    )

    [create_concentration_table, create_metric_table] >> determine_pull_method >> [pull_metric_from_api, pull_concentration_from_api,
                                                     pull_concentration_from_file, pull_metric_from_file]

sample_dag()
