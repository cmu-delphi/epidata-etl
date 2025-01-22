import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import BranchPythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from dotenv import load_dotenv

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from common.operators.export_operator import ExportOperator
from common.operators.socrata_operator import SocrataOperator
from delphi_nssp.nssp_geomap_operator import NSSPGeoMapOperator
from delphi_nssp.constants import ALL_COLUMNS, SIGNALS_MAP

load_dotenv()

AIRFLOW_HOME = os.environ['AIRFLOW_HOME']
sql_path = f"{AIRFLOW_HOME}/include/sql/nssp/"

params = Variable.get('delphi_nssp', deserialize_json=True)
signals_dict = params.get("signals")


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
        return "pull_nssp_data_from_file"
    else:
        return "pull_nssp_data"
@dag(
    dag_id="nssp_take_2",
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=sql_path
)
def nssp_take_2():
    create_nssp_table = SQLExecuteQueryOperator(
        task_id="create_nssp_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "nssp.pull_data",
            "columns": ALL_COLUMNS,
            "source": "nssp"
        }
    )


    determine_pull_method = BranchPythonOperator(
        task_id='determine_pull_method',
        python_callable=check_backfill,
        provide_context=True
    )


    # TODO branch operator for backfill vs regular run

    pull_nssp_data = SocrataOperator(
        task_id="pull_nssp_data",
        conn_id="postgres_default",
        table_name="nssp.pull_data",
        socrata_token=params["socrata_token"],
        dataset_id=params["dataset_id"],
        data_path=params["raw_backup_path"],
    )

    pull_nssp_data_from_file = SQLExecuteQueryOperator(
        task_id="pull_nssp_data_from_file",
        conn_id="postgres_default",
        sql="pull_source_data_from_file.sql",
        params={"table_name": "nssp.pull_data",
                "data_path": f"{params["raw_backup_path"]}",
                "columns": ", ".join(ALL_COLUMNS.keys())
                }
    )

    for geo_res in params.get("geos"):
        geo_chunk = NSSPGeoMapOperator(
            task_id=f"{geo_res}_chunk",
            conn_id="postgres_default",
            geo_res=geo_res,
            source_table_name="nssp.pull_data",
            geo_columns=["geography", "fips", "county"],
            source_columns=list(ALL_COLUMNS.keys()),
            signal_columns=list(SIGNALS_MAP.keys()),
            ddl_sql=f"create_geomapped_tables.sql",
            trigger_rule="one_success",
            params={
                "result_columns": params["columns_to_keep"],
                "result_table_name": f"nssp.{geo_res}",
                }
            )

        for column, signal_name in SIGNALS_MAP.items():
            export_signal = ExportOperator(
            task_id=f"export_{geo_res}_{signal_name}",
            conn_id="postgres_default",
            sql=f"{sql_path}export_signal.sql",
            signal_col=column,
            partial_file_name=f"{geo_res}_{signal_name}.csv",
            source_table_name=f"nssp.{geo_res}",
            export_path=params["export_path"],
            )
            geo_chunk >> export_signal

        pull_nssp_data >> geo_chunk
        pull_nssp_data_from_file >> geo_chunk

    create_nssp_table >> determine_pull_method >> [pull_nssp_data, pull_nssp_data_from_file]

nssp_take_2()

