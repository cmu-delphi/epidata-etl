"""Pophive (Github) indicator pipeline."""

import copy
import os
from datetime import datetime, timedelta

import pendulum
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import Asset, dag, task_group, task
from dotenv import load_dotenv

import dags.delphi_pophive.utils.constants as CONST
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.geomap_operator import GeomapOperator
from dags.common.operators.http_to_s3_operator import HttpToS3Operator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.constants import VERSIONING_DAG_RUN_PARAMS
from dags.common.utils.helper_functions import (
    determine_pull_source,
    get_report_ts_actual,
    get_asset,
)

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"


CROSSWALK_VERSION = 20251017
LONG_TABLE_PREFIX = "pophive_long"
SOURCE_TABLE_PREFIX = "pull_data"
POKE_INTERVAL_MINUTES = 15
# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
DAG_REPORT_CADENCE = "week"


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=["indicator"],
    template_searchpath=[
        f"{BASE_SQL_PATH}/pophive",
        f"{BASE_SQL_PATH}/common",
        f"{BASE_SQL_PATH}/common/versioning",
        f"{BASE_SQL_PATH}/common/geomap",
    ],
    params={**VERSIONING_DAG_RUN_PARAMS},
    max_active_runs=1000,
)
def pophive():
    pophive_asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[pophive_asset])
    def get_s3_filename(triggering_asset_events):
        """Get the filename from the asset"""
        return get_asset(triggering_asset_events, pophive_asset, "filename")

    # TODO may want a task checking if this file has already been inserted
    @task(inlets=[pophive_asset])
    def get_source_date(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset(triggering_asset_events, pophive_asset, "source_date")

    @task(inlets=[pophive_asset])
    def get_delphi_ts(triggering_asset_events):
        """Get the current date, either from local context, or from the asset."""
        return get_asset(triggering_asset_events, pophive_asset, "delphi_ts")

    s3_filename = get_s3_filename()
    delphi_ts = get_delphi_ts()
    source_date_str = get_source_date()

    create_pophive_table = SQLExecuteQueryDoubleOperator(
        task_id="create_pull_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": f"{SOURCE_TABLE_PREFIX}_{source_date_str}",
            "columns": CONST.COMMON_SOURCE_COLUMNS,
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    create_long_table = SQLExecuteQueryDoubleOperator(
        task_id="create_long_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": f"{LONG_TABLE_PREFIX}_{source_date_str}",
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "time_value": "DATE",
                "value": "DOUBLE PRECISION",
            },
            "primary_keys": ["signal", "geo_type", "geo_value", "fill_method", "time_value"],
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    pull_pophive_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        s3_bucket=AWS_S3_BUCKET,
        s3_key=s3_filename,
        postgres_table_name=f"{CONST.PIPELINE_ID}.{SOURCE_TABLE_PREFIX}_{source_date_str}",
        schema_types=None,
        postgres_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
        mode="create",
        trigger_rule="none_failed_min_one_success",
    )

    # TODO: Standardize this across DAGs?
    table_name_normalized = f"pull_data_normalized_{source_date_str}"
    normalize_pophive_table = SQLExecuteQueryDoubleOperator(
        task_id="normalize_pophive_table",
        conn_id=PG_CONN_ID,
        sql="normalize_pophive_table.sql",
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": f"{SOURCE_TABLE_PREFIX}_{source_date_str}",
            "to_table_name": table_name_normalized,
            "date_column": CONST.DATE_COLUMN_NAME,
            "signal_schema": CONST.SIGNAL_COLUMNS,
            "columns_to_check": list(CONST.SIGNAL_COLUMNS.keys()),
            "age_groups_mapping": list(CONST.AGE_GROUPS_MAP.items()),
            "age_groups": CONST.SQL_AGE_GROUPS,
            "key_columns": CONST.NORMALIZED_KEY_COLUMNS,
        },
    )

    geomapping_tasks = pophive_geomapping_tasks(PG_CONN_ID, table_name_normalized, source_date_str)

    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=PG_CONN_ID,
        ssh_conn_id="acquisition_ssh_default",
        cronicle_conn_id="cronicle_default",
        time_type="week",
        issue_date=source_date_str,
        load_table=f"{CONST.PIPELINE_ID}.{LONG_TABLE_PREFIX}_{source_date_str}",
    )

    source_date_str >> create_pophive_table
    source_date_str >> pull_pophive_from_s3
    s3_filename >> pull_pophive_from_s3
    source_date_str >> geomapping_tasks
    create_pophive_table >> create_long_table >> pull_pophive_from_s3 >> normalize_pophive_table >> geomapping_tasks

    # Versioning MVP.
    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
    versioning_tasks = make_versioning_tasks(
        PG_CONN_ID,
        CONST.PIPELINE_ID,
        column_types={
            "signal": "VARCHAR(255)",
            "geo_type": "VARCHAR(255)",
            "geo_value": "VARCHAR(255)",
            "fill_method": "VARCHAR(255)",
            "time_value": "DATE",
            "value": "DOUBLE PRECISION",
        },
        primary_keys=["signal", "geo_type", "geo_value", "fill_method", "time_value"],
        source_table_name=f"{LONG_TABLE_PREFIX}_{source_date_str}",
        report_ts_nominal=source_date_str,
        raw_file_name=s3_filename,
        value_column="value",
    )

    geomapping_tasks >> versioning_tasks["before"]
    geomapping_tasks >> acquisition_task


@task_group
def pophive_geomapping_tasks(db_conn_id: str, table_name_normalized: str, source_date_str: str):
    "Geomapping tasks for Pophive - nation, state, and HHS."

    @task_group
    def nation_tasks():
        map_nation_tasks = []
        for signal in CONST.SIGNAL_AGE_COLUMNS:
            table_name = f"{signal}__nation__{source_date_str}"
            # Extract nation-level data - use United States row if present
            map_nation = SQLExecuteQueryDoubleOperator(
                task_id=f"extract_{signal}_nation_table",
                conn_id=db_conn_id,
                sql=f"""
                    DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name};
                    CREATE TABLE {CONST.PIPELINE_ID}.{table_name} AS
                    SELECT time as time_value, 'us' as geo_value, {signal} as val
                    FROM {CONST.PIPELINE_ID}.{table_name_normalized} data_table
                    WHERE data_table.{signal} IS NOT NULL AND data_table.geography = '00';
                """,
                pool="postgres_pool",
            )

            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_nation",
                conn_id=db_conn_id,
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{LONG_TABLE_PREFIX}_{source_date_str} (
                        signal, geo_type, geo_value, fill_method, time_value, value
                    )
                    SELECT '{signal}' as signal, 'nation' as geo_type, geo_value, 'source' as fill_method, time_value, val
                    FROM {CONST.PIPELINE_ID}.{table_name};
                """,
                pool="postgres_pool",
            )
            map_nation >> move_to_single_table
            map_nation_tasks.append(map_nation)
        return map_nation_tasks

    @task_group
    def state_tasks():
        map_state_tasks = []
        for signal, sql_type in CONST.SIGNAL_AGE_COLUMNS.items():
            # If the column is float type, then it's rate-like.
            rate_like = sql_type == "float"

            table_name = f"{signal}__state__{source_date_str}"
            # Map from state_name to state (e.g., Texas to TX). It's 1-to-1 mapping, so no aggregation is done.
            map_state = GeomapOperator(
                task_id=f"extract_state_{signal}_table",
                conn_id=db_conn_id,
                rate_like=rate_like,
                missing_fill_ave=False,
                source=CONST.PIPELINE_ID,
                from_table_name=table_name_normalized,
                to_table_name=table_name,
                from_code="state_num",
                to_code="state",
                data_col=signal,
                group_by_cols=["time"],
                filter_conditions=f"data_table.{signal} IS NOT NULL AND data_table.geography <> '00'",
                from_geo_col="geography",
                crosswalk_version_id=CROSSWALK_VERSION,
                pool="postgres_pool",
            )

            move_to_single_table = SQLExecuteQueryDoubleOperator(
                task_id=f"merge_{signal}_state",
                conn_id=db_conn_id,
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{LONG_TABLE_PREFIX}_{source_date_str} (
                        signal, geo_type, geo_value, fill_method, time_value, value
                    )
                    
                    SELECT '{signal}' as signal, 'state' as geo_type, geo_value, 'source' as fill_method, time as time_value, val
                    FROM {CONST.PIPELINE_ID}.{table_name};
                """,
                pool="postgres_pool",
            )
            map_state >> move_to_single_table
            map_state_tasks.append(map_state)
        return map_state_tasks

    @task_group
    def hhs_tasks():
        map_hhs_tasks = []
        for signal, sql_type in CONST.SIGNAL_AGE_COLUMNS.items():
            # If the column is float type, then it's rate-like.
            rate_like = sql_type == "float"

            @task_group(group_id=f"{signal}_tasks")
            def extract_signals():
                make_tables = []
                for fill_type in ["zero", "ave"]:
                    to_table_name = f"{signal}_f{fill_type[0]}__hhs__{source_date_str}"
                    make_geo_table_fill = GeomapOperator(
                        task_id=f"extract_hhs_{signal}_table_fill_{fill_type}",
                        conn_id=db_conn_id,
                        rate_like=rate_like,
                        missing_fill_ave=fill_type == "ave",
                        source=CONST.PIPELINE_ID,
                        from_table_name=table_name_normalized,
                        to_table_name=to_table_name,
                        from_code="state_num",
                        to_code="hhs",
                        data_col=signal,
                        group_by_cols=["time"],
                        filter_conditions=f"data_table.{signal} IS NOT NULL AND data_table.geography <> '00'",
                        from_geo_col="geography",
                        crosswalk_version_id=CROSSWALK_VERSION,
                        pool="postgres_pool",
                    )
                    move_to_single_table = SQLExecuteQueryDoubleOperator(
                        task_id=f"merge_hhs_{signal}_{fill_type}",
                        conn_id=db_conn_id,
                        sql=f"""
                            INSERT INTO {CONST.PIPELINE_ID}.{LONG_TABLE_PREFIX}_{source_date_str} (
                                signal, geo_type, geo_value, fill_method, time_value, value
                            )
                            SELECT '{signal}' as signal, 'hhs' as geo_type, geo_value, '{fill_type}' as fill_method, time as time_value, val
                            FROM {CONST.PIPELINE_ID}.{to_table_name};
                        """,
                        pool="postgres_pool",
                    )
                    make_geo_table_fill >> move_to_single_table
                    make_tables.append(make_geo_table_fill)
                return make_tables

            map_hhs_tasks.append(extract_signals())
        return map_hhs_tasks

    across_geos = nation_tasks() + state_tasks() + hhs_tasks()
    across_geos


pophive()

if __name__ == "__main__":
    pophive().test()
