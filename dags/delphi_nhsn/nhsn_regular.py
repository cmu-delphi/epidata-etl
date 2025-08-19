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
from airflow.providers.amazon.aws.transfers.sql_to_s3 import SqlToS3Operator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.utils.context import Context
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.constants import DEFAULT_PARAMS
from dags.common.utils.helper_functions import check_updates_socrata, determine_pull_source, get_dag_params
from dags.delphi_nhsn.constants import NHSNConstants
from dotenv import load_dotenv

load_dotenv()

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
DAG_ID = "nhsn_regular"
DAG_CONSTANTS = NHSNConstants()
# Priority order for params:
# 1. Airflow Variables (if exists)
# 2. DAG-specific modifications to DEFAULT_PARAMS
# 3. DEFAULT_PARAMS
DEFAULT_PARAMS |= {"db_schema_name": DAG_ID, "s3_prefix": DAG_ID}
params = get_dag_params(f"delphi_{DAG_ID}", DEFAULT_PARAMS)


@dag(
    dag_id=DAG_ID,
    schedule=params["schedule"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=params["catchup"],
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    # TODO: So on deploy, we run into memory issues when all the geo tasks run
    # together. Using max_active_tis_per_dag=1 on GeomapOperator doesn't do
    # enough, since they still run in parallel. This is a blunt way to limit
    # task concurrency. If your local machine has plenty of memory, you may
    # comment this out to speed up DAG execution.
    max_active_tasks=1,
    template_searchpath=[f"{AIRFLOW_HOME}/include/sql/nhsn/", f"{AIRFLOW_HOME}/include/sql/common/geomap"],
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

    check_nhsn_regular_updates = PythonSensor(
        task_id=f"check_{DAG_ID}_updates",
        python_callable=check_updates_socrata,
        op_kwargs={"dataset_id": DAG_CONSTANTS.MAIN_DATASET_ID},
        mode="reschedule",
        poke_interval=60 * 10,  # run the callable per poke interval
        timeout=60 * 60 * 6,
    )

    s3_prefix = Path(params["s3_prefix"])
    s3_key = s3_prefix / "nhsn_{{ ds_nodash }}.json.gz"
    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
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
        trigger_rule="none_failed_min_one_success",
    )
    upload_s3_to_postgres = S3ToPostgresOperator(
        task_id="upload_s3_to_postgres",
        s3_key=str(s3_key),
        aws_conn_id=params["aws_conn_id"],
        postgres_table_name=f"{params['db_schema_name']}.load_table_" + "{{ ds_nodash }}",
        postgres_conn_id=params["db_conn_id"],
        schema_types=DAG_CONSTANTS.RAW_SOURCE_SCHEMA_DB,
        s3_bucket=params["s3_bucket"],
        mode="truncate",
        trigger_rule="none_failed_min_one_success",
    )

    s3_key = f"{DAG_ID}/" + "{{ ds_nodash }}"
    # This is a list of tuples that helps us look through all the tables we need
    # to union together to export. It's split into two parts, because state and
    # nation both don't need fill_method (since we don't aggregate them), but
    # hhs does support two fill_methods.
    signal_names_geo_types_fill_methods = [
        (signal_name, geo_type, fill_method)
        for signal_name in DAG_CONSTANTS.SIGNALS_RENAME_MAP_REGULAR.values()
        for geo_type in ["state_abbr", "nation"]
        for fill_method in [""]
    ] + [
        (signal_name, geo_type, fill_method)
        for signal_name in DAG_CONSTANTS.SIGNALS_RENAME_MAP_REGULAR.values()
        for geo_type in ["hhs"]
        for fill_method in ["_fill_zero", "_fill_ave"]
    ]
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
        params={
            "schema_name": params["db_schema_name"],
            "signal_names_and_geo_types": signal_names_geo_types_fill_methods,
        },
    )

    # Either get data from the API or from S3.
    db_init >> determine_pull_method >> [pull_socrata_to_s3, upload_s3_to_postgres, check_nhsn_regular_updates]
    check_nhsn_regular_updates >> pull_socrata_to_s3 >> upload_s3_to_postgres

    # Create signal processing tasks for each signal
    for raw_data_column_name, signal_name in DAG_CONSTANTS.SIGNALS_RENAME_MAP_REGULAR.items():
        signal_task_group = process_signal_task_group(
            raw_data_column_name=raw_data_column_name,
            signal_name=signal_name,
            db_schema_name=params["db_schema_name"],
            db_conn_id=params["db_conn_id"],
        )
        # Once we have the data in the database, we can ingest it into the geo tables.
        upload_s3_to_postgres >> signal_task_group >> sql_to_s3_task_with_groupby


@task_group
def process_signal_task_group(raw_data_column_name: str, signal_name: str, db_schema_name: str, db_conn_id: str):
    # Insert ds_nodash into f-strings, to avoid them dropping the curly braces.
    ds_nodash_str = "{{ ds_nodash }}"
    # Take the specific signal from the load table and produce a normalized signal table.
    normalize_data_task = normalize_signal_data(raw_data_column_name, signal_name, db_schema_name, db_conn_id)

    # The lowest resolution of the data is state, so we just need to filter the
    # normalized data to get it.
    map_state = SQLExecuteQueryOperator(
        task_id=f"{signal_name}_state_abbr",
        conn_id=db_conn_id,
        sql=f"""
            DROP TABLE IF EXISTS {db_schema_name}.{signal_name}_state_abbr_{ds_nodash_str};
            CREATE TABLE {db_schema_name}.{signal_name}_state_abbr_{ds_nodash_str} AS
            SELECT
                geo_id,
                time_value,
                val
            FROM {db_schema_name}.{signal_name}_{ds_nodash_str}
            WHERE lower(geo_id) != 'usa' AND lower(geo_id) NOT LIKE '%region%'
            ORDER BY geo_id, time_value DESC;
        """,
    )
    # National resolution is already reported, so we just need to filter the normalized data to get it.
    map_nation = SQLExecuteQueryOperator(
        task_id=f"{signal_name}_nation",
        conn_id=db_conn_id,
        sql=f"""
            DROP TABLE IF EXISTS {db_schema_name}.{signal_name}_nation_{ds_nodash_str};
            CREATE TABLE {db_schema_name}.{signal_name}_nation_{ds_nodash_str} AS
            SELECT
                geo_id,
                time_value,
                val
            FROM {db_schema_name}.{signal_name}_{ds_nodash_str}
            WHERE lower(geo_id) = 'usa'
            ORDER BY geo_id, time_value DESC;
        """,
    )

    across_geos = [map_state, map_nation]
    for geo in params["geos"]:
        # Nation and state are already handled above.
        if geo in ["nation", "state_abbr"]:
            continue
        # Aggregate from state to the other supported geographies, with both
        # fill zero and fill average.
        geo_chunk_fill_zero = GeomapOperator(
            task_id=f"{signal_name}_{geo}_fill_zero",
            conn_id="postgres_default",
            rate_like=False,
            missing_fill_ave=False,
            from_table_name=f"{db_schema_name}.{signal_name}_state_abbr",
            to_table_name=f"{db_schema_name}.{signal_name}_{geo}_fill_zero",
            from_code="state_abbr",
            to_code=geo,
            data_col="val",
            group_by_cols=["time_value"],
            crosswalk_version_id=DAG_CONSTANTS.CROSSWALK_VERSION,
            from_geo_col="geo_id",
            to_geo_col="geo_id",
        )
        geo_chunk_fill_ave = GeomapOperator(
            task_id=f"{signal_name}_{geo}_fill_ave",
            conn_id="postgres_default",
            rate_like=False,
            missing_fill_ave=True,
            from_table_name=f"{db_schema_name}.{signal_name}_state_abbr",
            to_table_name=f"{db_schema_name}.{signal_name}_{geo}_fill_ave",
            from_code="state_abbr",
            to_code=geo,
            data_col="val",
            group_by_cols=["time_value"],
            crosswalk_version_id=DAG_CONSTANTS.CROSSWALK_VERSION,
            from_geo_col="geo_id",
            to_geo_col="geo_id",
        )
        # Need to make sure the state table is created before we can use it for mapping.
        map_state >> geo_chunk_fill_zero
        map_state >> geo_chunk_fill_ave
        across_geos.append(geo_chunk_fill_zero)
        across_geos.append(geo_chunk_fill_ave)

    normalize_data_task >> across_geos


@task
def normalize_signal_data(
    raw_data_column_name: str, signal_name: str, db_schema_name: str, db_conn_id: str, **context: Context
):
    """Convert from load table to normalized signal table in the database."""
    # Swap these if you want to recreate the table.
    drop_sql = f"""DROP TABLE IF EXISTS {db_schema_name}.{signal_name};"""
    # drop_sql = ""
    ds_nodash = context["ds_nodash"]
    create_normalized_sql = f"""CREATE TABLE IF NOT EXISTS {db_schema_name}.{signal_name}_{ds_nodash} (
        geo_id text,
        time_value timestamp,
        val float
    );"""
    insert_normalized_sql = f"""INSERT INTO {db_schema_name}.{signal_name}_{ds_nodash} (geo_id, time_value, val)
        SELECT lower(jurisdiction) as geo_id,
            weekendingdate as time_value,
            {raw_data_column_name} as val
        FROM {db_schema_name}.load_table_{ds_nodash};
    """

    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    pg_hook.run(drop_sql + create_normalized_sql + insert_normalized_sql)


nhsn_regular()

if __name__ == "__main__":
    nhsn_regular().test()
