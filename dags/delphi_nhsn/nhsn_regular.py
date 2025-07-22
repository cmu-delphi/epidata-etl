"""NHSN Regular DAG.

This is basically identical to nhsn_prelim, but with a different DATASET_ID,
database schema, and s3 prefix.

TODO: Figure out if it looks better to have a single DAG with a conditional
branching operator, or to have two separate DAGs.
"""

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task, task_group
from airflow.operators.python import BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.amazon.aws.transfers.sql_to_s3 import SqlToS3Operator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from dotenv import load_dotenv

from common.operators.s3_postgres_operator import S3ToPostgresOperator
from common.operators.socrata_s3_operator import SocrataToS3Operator
from common.utils.constants import DEFAULT_PARAMS
from common.utils.helper_functions import determine_pull_source, get_dag_params
from delphi_nhsn.constants import NHSNConstants
from delphi_nhsn.nhsn_geomap_operator import NHSNGeoMapOperator

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
DAG_ID = "nhsn_regular"
DAG_CONSTANTS = NHSNConstants()
DEFAULT_PARAMS |= {"db_schema_name": DAG_ID, "s3_prefix": DAG_ID}
params = get_dag_params(f"delphi_{DAG_ID}", DEFAULT_PARAMS)


@dag(
    dag_id=DAG_ID,
    schedule=params["schedule"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=params["catchup"],
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=f"{AIRFLOW_HOME}/include/sql/nhsn/",
)
def nhsn_regular():
    db_init = SQLExecuteQueryOperator(
        task_id="db_init",
        conn_id=params["db_conn_id"],
        sql="nhsn_init.sql",
        params={
            "schema_name": params["db_schema_name"],
            "columns": DAG_CONSTANTS.RAW_SOURCE_SCHEMA_DB,
        },
    )

    s3_prefix = Path(params["s3_prefix"])
    s3_key = s3_prefix / "nhsn_{{ ds_nodash }}.json.gz"
    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        provide_context=True,
        op_kwargs={
            "source": DAG_ID,
            "bucket": params["s3_bucket"],
            "key_prefix": str(s3_key),
            "pull_fresh_task_id": "pull_socrata_to_s3",
            "pull_old_task_id": "upload_s3_to_postgres",
        },
    )

    pull_socrata_to_s3 = SocrataToS3Operator(
        task_id="pull_socrata_to_s3",
        dataset_id=DAG_CONSTANTS.MAIN_DATASET_ID,
        s3_key=str(s3_key),
        s3_bucket=params["s3_bucket"],
        aws_conn_id=params["aws_conn_id"],
    )
    upload_s3_to_postgres = S3ToPostgresOperator(
        task_id="upload_s3_to_postgres",
        s3_key=str(s3_key),
        aws_conn_id=params["aws_conn_id"],
        postgres_table_name=f"{params['db_schema_name']}.load_table",
        postgres_conn_id=params["db_conn_id"],
        schema_types=DAG_CONSTANTS.RAW_SOURCE_SCHEMA_DB,
        s3_bucket=params["s3_bucket"],
        trigger_rule="none_failed_min_one_success",
        mode="truncate",
    )

    s3_key = f"{DAG_ID}/{'{{ ds_nodash }}'}"
    sql_to_s3_task_with_groupby = SqlToS3Operator(
        task_id="nhsn_export_acquisition_data",
        sql_conn_id="postgres_default",
        query="epidata_export_regular.sql",
        s3_bucket=os.getenv("AWS_S3_BUCKET"),
        s3_key=s3_key,
        replace=True,
        file_format="csv",
        pd_kwargs={"index": False},
        groupby_kwargs={"by": ["signal", "geo_type"]},
    )

    # Two paths to ingest data, either get from API or skip it.
    db_init >> determine_pull_method >> pull_socrata_to_s3 >> upload_s3_to_postgres
    db_init >> determine_pull_method >> upload_s3_to_postgres

    # Create signal processing tasks for each signal
    for raw_data_column_name, signal_name in DAG_CONSTANTS.SIGNALS_RENAME_MAP_REGULAR.items():
        signal_task_group = ingest_signal_data_task_group(
            raw_data_column_name=raw_data_column_name,
            signal_name=signal_name,
            db_schema_name=params["db_schema_name"],
            db_conn_id=params["db_conn_id"],
        )
        # Once we have the data in the database, we can ingest it into the geo tables.
        upload_s3_to_postgres >> signal_task_group >> sql_to_s3_task_with_groupby


@task_group
def ingest_signal_data_task_group(raw_data_column_name: str, signal_name: str, db_schema_name: str, db_conn_id: str):
    ingest_signal_data_task = ingest_signal_data(raw_data_column_name, signal_name, db_schema_name, db_conn_id)

    for geo in params["geos"]:
        if geo in ["nation", "state_abbr"]:
            # US and state_abbr are already ingested in the signal table.
            continue
        geo_chunk = NHSNGeoMapOperator(
            task_id=f"{raw_data_column_name}_{geo}",
            conn_id="postgres_default",
            from_geo_res="state_abbr",
            to_geo_res=geo,
            source_table_name=f"{db_schema_name}.{signal_name}",
            trigger_rule="one_success",
        )
        # Set up dependencies immediately
        ingest_signal_data_task >> geo_chunk


@task
def ingest_signal_data(raw_data_column_name: str, signal_name: str, db_schema_name: str, db_conn_id: str):
    """Create the signal tables in the database."""
    create_sql = f"""CREATE TABLE IF NOT EXISTS {db_schema_name}.{signal_name} (
        geo_type text,
        geo_id text,
        timestamp timestamp,
        val float
    );"""
    insert_state_sql = f"""INSERT INTO {db_schema_name}.{signal_name} (geo_type, geo_id, timestamp, val)
        SELECT 'state_abbr' as geo_type,
            lower(jurisdiction) as geo_id,
            weekendingdate as timestamp,
            {raw_data_column_name} as val
        FROM {db_schema_name}.load_table
        WHERE lower(jurisdiction) != 'us';
    """
    insert_us_sql = f"""INSERT INTO {db_schema_name}.{signal_name} (geo_type, geo_id, timestamp, val)
        SELECT 'nation' as geo_type,
            'us' as geo_id,
            weekendingdate as timestamp,
            {raw_data_column_name} as val
        FROM {db_schema_name}.load_table
        WHERE lower(jurisdiction) = 'us';
    """

    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    pg_hook.run(create_sql + insert_state_sql + insert_us_sql)


nhsn_regular()

if __name__ == "__main__":
    nhsn_regular().test()
