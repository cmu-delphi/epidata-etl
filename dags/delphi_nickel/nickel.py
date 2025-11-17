"""indicator pipeline for nssp"""

import os
from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task
from dotenv import load_dotenv

from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator
from dags.common.utils.constants import VERSIONING_DAG_RUN_PARAMS
from dags.common.utils.helper_functions import (
    get_asset,
)
from dags.delphi_nickel.utils.constants import (
    ASSET_NAME,
    AWS_CONN_ID,
    AWS_S3_BUCKET,
    PG_CONN_ID,
    PIPELINE_ID,
    SOURCE_COLUMNS,
)

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")

S3_KEY = "{{ ti.xcom_pull(task_ids='generate_s3_key') }}"

LONG_TABLE_PREFIX = "nickel_long"
SOURCE_TABLE_PREFIX = "pull_data"
POKE_INTERVAL_MINUTES = 15
# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
DAG_REPORT_CADENCE = "day"


@dag(
    dag_id=PIPELINE_ID,
    schedule=Asset(ASSET_NAME),
    start_date=datetime(2024, 4, 17),
    render_template_as_native_obj=True,
    catchup=False,
    tags=["indicator", "nickel"],
    dagrun_timeout=timedelta(minutes=240),
    template_searchpath=[
        f"{BASE_SQL_PATH}/nickel",
        f"{BASE_SQL_PATH}/common",
        f"{BASE_SQL_PATH}/common/versioning",
        f"{BASE_SQL_PATH}/common/geomap",
    ],
    params={**VERSIONING_DAG_RUN_PARAMS},
    max_active_runs=1,
)
def nickel():
    nickel_asset = Asset(ASSET_NAME)

    @task(inlets=[nickel_asset])
    def get_filename(inlet_events):
        """Get the filename from the asset"""
        return get_asset(inlet_events, nickel_asset, "filename")

    # TODO may want a task checking if this file has already been inserted
    @task(inlets=[nickel_asset])
    def get_ds_nodash(inlet_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset(inlet_events, nickel_asset, "ds_nodash")

    @task(inlets=[nickel_asset])
    def get_ts(inlet_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset(inlet_events, nickel_asset, "ts")

    filename = get_filename()
    ts = get_ts()

    ds_nodash_str = get_ds_nodash()

    create_nickel_table = SQLExecuteQueryDoubleOperator(
        task_id="create_pull_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        inlets=[nickel_asset],
        params={
            "table_name": f"{SOURCE_TABLE_PREFIX}_{ds_nodash_str}",
            "columns": SOURCE_COLUMNS,
            "runtime_environment": RUNTIME_ENVIRONMENT,
            "source": PIPELINE_ID,
        },
    )

    create_long_table = SQLExecuteQueryDoubleOperator(
        task_id="create_long_table",
        conn_id=PG_CONN_ID,
        sql="create_and_overwrite_tables.sql",
        params={
            "source": PIPELINE_ID,
            "table_name": f"{LONG_TABLE_PREFIX}_{ds_nodash_str}",
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "time_value": "DATE",
                "val": "DOUBLE PRECISION",
            },
            "primary_keys": ["signal", "geo_type", "geo_value", "fill_method", "time_value"],
            "runtime_environment": RUNTIME_ENVIRONMENT,
        },
    )

    pull_nickel_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{PIPELINE_ID}_from_s3",
        s3_bucket=AWS_S3_BUCKET,
        s3_key=filename,
        postgres_table_name=f"{PIPELINE_ID}.{SOURCE_TABLE_PREFIX}_{ds_nodash_str}",
        schema_types=SOURCE_COLUMNS,
        postgres_conn_id=PG_CONN_ID,
        aws_conn_id=AWS_CONN_ID,
        # week_end comes in the format "2022-10-01T00:00:00.000"
        datetime_formats={"%Y-%m-%d": "reference_date"},
        mode="truncate",
        trigger_rule="none_failed_min_one_success",
    )

    ds_nodash_str >> create_nickel_table
    ds_nodash_str >> pull_nickel_from_s3
    filename >> pull_nickel_from_s3

    create_nickel_table >> create_long_table >> pull_nickel_from_s3


nickel()

if __name__ == "__main__":
    nickel().test()
