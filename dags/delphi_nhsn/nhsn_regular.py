"""NHSN Regular DAG.

This is basically identical to nhsn_prelim, but with a different DATASET_ID,
database schema, and s3 prefix.

TODO: Figure out if it looks better to have a single DAG with a conditional
branching operator, or to have two separate DAGs.
"""

import os
from datetime import datetime, timedelta

import dags.common.utils.constants as GLOBAL_CONST
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import dag, task, task_group
from airflow.utils.context import Context
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.utils.helper_functions import check_updates_socrata, determine_pull_source, generate_s3_key
from dags.delphi_nhsn.constants import NHSNConstants
from dotenv import load_dotenv

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

# unique-ish per dag (some may share constants)
# currently the same as DAG_ID because the acquisition operator won't be able to distinguish regular and prelim otherwise
SOURCE = "nhsn_regular"
DAG_ID = SOURCE
DATASET = "mpgq-jmmr"
DAG_CONSTANTS = NHSNConstants()
S3_KEY = "{{ ti.xcom_pull(task_ids='generate_s3_key') }}"
DEFAULT_GEOS = "state,hhs,nation"
GEOS = os.getenv("NHSN_REGULAR_GEOS", DEFAULT_GEOS)
SOURCE_TABLE_NAME = f"{DAG_ID}_load_table_{'{{ ds_nodash }}'}"


@dag(
    dag_id=DAG_ID,
    schedule=NHSNConstants.SCHEDULE_DICT[DAG_ID],
    start_date=datetime(2020, 2, 1),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        GLOBAL_CONST.TAG_UNDER_CONSTRUCTION,
        "nhsn",
    ],
    dagrun_timeout=timedelta(minutes=120),
    # TODO: So on deploy, we run into memory issues when all the geo tasks run
    # together. Using max_active_tis_per_dag=1 on GeomapOperator doesn't do
    # enough, since they still run in parallel. This is a blunt way to limit
    # task concurrency. If your local machine has plenty of memory, you may
    # comment this out to speed up DAG execution.
    max_active_tasks=1,
    template_searchpath=[
        f"{AIRFLOW_HOME}/include/sql/nhsn/",
        f"{AIRFLOW_HOME}/include/sql/common/geomap",
        f"{AIRFLOW_HOME}/include/sql/common",
    ],
    max_active_runs=1,
)
def nhsn_regular():
    db_init = SQLExecuteQueryDoubleOperator(
        task_id="db_init",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": SOURCE,
            "table_name": SOURCE_TABLE_NAME,
            "columns": DAG_CONSTANTS.RAW_SOURCE_SCHEMA_DB,
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    check_nhsn_regular_updates = PythonSensor(
        task_id=f"check_{DAG_ID}_updates",
        python_callable=check_updates_socrata,
        op_kwargs={"dataset_id": DATASET},
        mode="reschedule",
        poke_interval=60 * 10,  # run the callable per poke interval
        timeout=60 * 60 * 6,
    )

    s3_key = generate_s3_key(DAG_ID, AWS_CONN_ID, AWS_S3_BUCKET)

    determine_pull_method = BranchPythonOperator(
        task_id="determine_pull_method",
        python_callable=determine_pull_source,
        op_kwargs={
            "source": DAG_ID,
            "bucket": AWS_S3_BUCKET,
            "aws_conn_id": AWS_CONN_ID,
            "pull_fresh_task_id": "pull_socrata_to_s3",
            "pull_old_task_id": "upload_s3_to_postgres",
        },
    )

    pull_socrata_to_s3 = SocrataToS3Operator(
        task_id="pull_socrata_to_s3",
        dataset_id=DAG_CONSTANTS.MAIN_DATASET_ID,
        s3_key=S3_KEY,
        s3_bucket=AWS_S3_BUCKET,
        aws_conn_id=AWS_CONN_ID,
        trigger_rule="none_failed_min_one_success",
    )
    upload_s3_to_postgres = S3ToPostgresOperator(
        task_id="upload_s3_to_postgres",
        s3_key=S3_KEY,
        aws_conn_id=AWS_CONN_ID,
        postgres_table_name=f"{SOURCE}.{SOURCE_TABLE_NAME}",
        postgres_conn_id=PG_CONN_ID,
        schema_types=DAG_CONSTANTS.RAW_SOURCE_SCHEMA_DB,
        s3_bucket=AWS_S3_BUCKET,
        mode="truncate",
        trigger_rule="none_failed_min_one_success",
    )

    # Either get data from the API or from S3.
    (
        db_init
        >> s3_key
        >> determine_pull_method
        >> [pull_socrata_to_s3, upload_s3_to_postgres, check_nhsn_regular_updates]
    )
    check_nhsn_regular_updates >> pull_socrata_to_s3 >> upload_s3_to_postgres

    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=PG_CONN_ID,
        ssh_conn_id="acquisition_ssh_default",
        cronicle_conn_id="cronicle_default",
        time_type="week",
    )

    # Create signal processing tasks for each signal
    for raw_data_column_name, signal_name in DAG_CONSTANTS.SIGNALS_RENAME_MAP_REGULAR.items():
        signal_task_group = process_signal_task_group(
            raw_data_column_name=raw_data_column_name,
            source_table_prefix=f"{DAG_ID}_load_table",
            table_prefix=signal_name,
            db_schema_name=SOURCE,
            db_conn_id=PG_CONN_ID,
        )
        # Once we have the data in the database, we can ingest it into the geo tables.
        upload_s3_to_postgres >> signal_task_group >> acquisition_task


@task_group
def process_signal_task_group(
    raw_data_column_name: str, source_table_prefix: str, table_prefix: str, db_schema_name: str, db_conn_id: str
):
    # Insert ds_nodash into f-strings, to avoid them dropping the curly braces.
    ds_nodash_str = "{{ ds_nodash }}"
    # Take the specific signal from the load table and produce a normalized signal table.
    normalize_data_task = normalize_signal_data(
        raw_data_column_name, source_table_prefix, table_prefix, db_schema_name, db_conn_id
    )

    # The lowest resolution of the data is state, so we just need to filter the
    # normalized data to get it.
    state_export_table_prefix = f"{table_prefix}__state__{'{{ ds_nodash }}'}"
    map_state = SQLExecuteQueryDoubleOperator(
        task_id=f"{table_prefix}_state",
        conn_id=db_conn_id,
        sql=f"""
            DROP TABLE IF EXISTS {db_schema_name}.{state_export_table_prefix};
            CREATE TABLE {db_schema_name}.{state_export_table_prefix} AS
            SELECT
                geo_value,
                time_value,
                val
            FROM {db_schema_name}.{table_prefix}_{ds_nodash_str}
            WHERE lower(geo_value) != 'usa' AND lower(geo_value) NOT LIKE '%region%'
            ORDER BY geo_value, time_value DESC;
        """,
    )
    # National resolution is already reported, so we just need to filter the normalized data to get it.
    nation_export_table_name = f"{table_prefix}__nation__{'{{ ds_nodash }}'}"

    map_nation = SQLExecuteQueryDoubleOperator(
        task_id=f"{table_prefix}_nation",
        conn_id=db_conn_id,
        sql=f"""
            DROP TABLE IF EXISTS {db_schema_name}.{nation_export_table_name};
            CREATE TABLE {db_schema_name}.{nation_export_table_name} AS
            SELECT
                geo_value,
                time_value,
                val
            FROM {db_schema_name}.{table_prefix}_{ds_nodash_str}
            WHERE lower(geo_value) = 'usa'
            ORDER BY geo_value, time_value DESC;
        """,
    )

    across_geos = [map_state, map_nation]
    for geo in GEOS.split(","):
        # Nation and state are already handled above.
        if geo in ["nation", "state"]:
            continue
        # Aggregate from state to the other supported geographies, with both
        # fill zero and fill average.
        geo_chunk_fill_zero = GeomapOperator(
            task_id=f"{table_prefix}_{geo}_fill_zero",
            conn_id=PG_CONN_ID,
            rate_like=False,
            missing_fill_ave=False,
            source=SOURCE,
            from_table_name=f"{state_export_table_prefix}",
            to_table_name=f"{table_prefix}_fz__{geo}__{'{{ ds_nodash }}'}",
            from_code="state",
            to_code=geo,
            data_col="val",
            group_by_cols=["time_value"],
            crosswalk_version_id=DAG_CONSTANTS.CROSSWALK_VERSION,
            from_geo_col="geo_value",
            to_geo_col="geo_value",
        )
        geo_chunk_fill_ave = GeomapOperator(
            task_id=f"{table_prefix}_{geo}_fill_ave",
            conn_id=PG_CONN_ID,
            rate_like=False,
            missing_fill_ave=True,
            source=SOURCE,
            from_table_name=f"{state_export_table_prefix}",
            to_table_name=f"{table_prefix}_fa__{geo}__{'{{ ds_nodash }}'}",
            from_code="state",
            to_code=geo,
            data_col="val",
            group_by_cols=["time_value"],
            crosswalk_version_id=DAG_CONSTANTS.CROSSWALK_VERSION,
            from_geo_col="geo_value",
            to_geo_col="geo_value",
        )
        # Need to make sure the state table is created before we can use it for mapping.
        map_state >> geo_chunk_fill_zero
        map_state >> geo_chunk_fill_ave
        across_geos.append(geo_chunk_fill_zero)
        across_geos.append(geo_chunk_fill_ave)

    normalize_data_task >> across_geos


@task
def normalize_signal_data(
    raw_data_column_name: str,
    source_table_prefix: str,
    table_prefix: str,
    db_schema_name: str,
    db_conn_id: str,
    **context: Context,
):
    """Convert from load table to normalized signal table in the database."""
    # Swap these if you want to recreate the table.
    ds_nodash = context["ds_nodash"]

    drop_sql = f"""DROP TABLE IF EXISTS {db_schema_name}.{table_prefix}_{ds_nodash};"""
    # drop_sql = ""
    ds_nodash = context["ds_nodash"]
    create_normalized_sql = f"""
    CREATE TABLE IF NOT EXISTS {db_schema_name}.{table_prefix}_{ds_nodash} (
        geo_value text,
        time_value timestamp,
        val float
    );"""
    insert_normalized_sql = f"""INSERT INTO {db_schema_name}.{table_prefix}_{ds_nodash} (geo_value, time_value, val)
        SELECT lower(jurisdiction) as geo_value,
            weekendingdate as time_value,
            {raw_data_column_name} as val
        FROM {db_schema_name}.{source_table_prefix}_{ds_nodash};
    """

    pg_hook = PostgresHook(postgres_conn_id=db_conn_id)
    pg_hook.run(drop_sql + create_normalized_sql + insert_normalized_sql)


nhsn_regular()

if __name__ == "__main__":
    nhsn_regular().test()
