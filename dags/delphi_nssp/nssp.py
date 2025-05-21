"""indicator pipeline for nssp"""

import json
import os
from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.transfers.s3_to_sql import S3ToSqlOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from dotenv import load_dotenv

from common.notifiers.slack_notifier import SlackNotifier
from common.operators.export_operator import ExportOperator
from common.operators.socrata_operator import SocrataOperator
from common.utils.helper_functions import determine_pull_source, parse_data

from delphi_nssp.utils.constants import ALL_SOCRATA_COLUMNS, SIGNALS_MAP
from delphi_nssp.utils.nssp_geomap_operator import NSSPGeoMapOperator

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"

params = Variable.get("delphi_nssp", deserialize_json=True)
signals_dict = params.get("signals")

DAG_ID = "nssp"


@dag(
    dag_id=DAG_ID,
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    template_searchpath=[f"{BASE_SQL_PATH}/nssp", f"{BASE_SQL_PATH}/common"],
)
def nssp():
    create_nssp_table = SQLExecuteQueryOperator(
        task_id="create_nssp_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={"table_name": "pull_data", "columns": ALL_SOCRATA_COLUMNS, "source": DAG_ID},
    )

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        op_kwargs={
            "source": DAG_ID,
            "bucket": "localdev",
            "key_prefix": f"{DAG_ID}/pull_data",
        },
    )

    pull_nssp_from_api = SocrataOperator(
        task_id=f"pull_{DAG_ID}_from_api",
        db_conn_id="postgres_default",
        aws_conn_id="aws_default",
        schema=DAG_ID,
        table="pull_data",
        socrata_token=params["socrata_token"],
        dataset_id=params["dataset_id"],
        column_dict=ALL_SOCRATA_COLUMNS,
    )

    pull_nssp_from_file = S3ToSqlOperator(
        task_id=f"pull_{DAG_ID}_from_file",
        s3_bucket="localdev",
        table=f"{DAG_ID}.pull_data_{'{{ ds_nodash }}'}",
        s3_key=f"{DAG_ID}/pull_data_{'{{ ds_nodash }}'}.json.gz",
        column_list=list(ALL_SOCRATA_COLUMNS.keys()),
        sql_conn_id="postgres_default",
        aws_conn_id="aws_default",
        parser=lambda filepath: parse_data(filepath, ALL_SOCRATA_COLUMNS),
    )

    for geo_res in params.get("geos"):
        geo_chunk = NSSPGeoMapOperator(
            task_id=f"{geo_res}_chunk",
            conn_id="postgres_default",
            geo_res=geo_res,
            source_table_name="nssp.pull_data",
            geo_columns=["geography", "fips", "county"],
            source_columns=list(ALL_SOCRATA_COLUMNS.keys()),
            signal_columns=list(SIGNALS_MAP.keys()),
            ddl_sql="create_geomapped_tables.sql",
            trigger_rule="one_success",
            params={
                "result_columns": params["columns_to_keep"],
                "result_table_name": f"nssp.{geo_res}",
            },
        )

        for column, signal_name in SIGNALS_MAP.items():
            export_signal = ExportOperator(
                task_id=f"export_{geo_res}_{signal_name}",
                conn_id="postgres_default",
                sql=f"{BASE_SQL_PATH}/common/export_signal.sql",
                signal_col=column,
                partial_file_name=f"{geo_res}_{signal_name}",
                source_table_name=f"nssp.{geo_res}",
                export_path=params["export_path"],
                date_type="week",
            )
            geo_chunk >> export_signal

        pull_nssp_from_api >> geo_chunk
        pull_nssp_from_file >> geo_chunk

    create_nssp_table >> determine_pull_method >> [pull_nssp_from_api, pull_nssp_from_file]


nssp()

if __name__ == "__main__":
    nssp().test()
