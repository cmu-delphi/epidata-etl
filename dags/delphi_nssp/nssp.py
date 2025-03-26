import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import BranchPythonOperator
from dotenv import load_dotenv

from airflow.decorators import dag
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from common.operators.stash_pull_operator import StashPullOperator
from common.operators.export_operator import ExportOperator
from common.operators.socrata_operator import SocrataOperator
from delphi_nssp.utils.nssp_geomap_operator import NSSPGeoMapOperator
from delphi_nssp.utils.constants import ALL_COLUMNS, SIGNALS_MAP

load_dotenv()

AIRFLOW_HOME = os.environ['AIRFLOW_HOME']
sql_path = f"{AIRFLOW_HOME}/include/sql/nssp/"

params = Variable.get('delphi_nssp', deserialize_json=True)
signals_dict = params.get("signals")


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
    dag_id="nssp",
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=sql_path
)
def nssp():
    create_nssp_table = SQLExecuteQueryOperator(
        task_id="create_nssp_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "pull_data",
            "columns": ALL_COLUMNS,
            "source": "nssp"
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


    pull_nssp_data_from_api = SocrataOperator(
        task_id="pull_nssp_data_from_api",
        conn_id="postgres_default",
        table_name="nssp.pull_data",
        socrata_token=params["socrata_token"],
        dataset_id=params["dataset_id"],
    )

    pull_nssp_data_from_file = StashPullOperator(
        task_id="pull_nssp_data_from_file",
        conn_id="postgres_default",
        table_name="nssp.pull_data"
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

        pull_nssp_data_from_api >> geo_chunk
        pull_nssp_data_from_file >> geo_chunk

    create_nssp_table >> determine_pull_method >> [pull_nssp_data_from_api, pull_nssp_data_from_file]

nssp()

if __name__ == "__main__":
    nssp().test()