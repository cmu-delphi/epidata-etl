"""
Starter code for future dags.

This file also serves as high level documentation of how our pipeline works.

Any changes that would impact the pipeline (eg: pipeline design, changes in common)
should reflect the changes in this file.
"""

from datetime import datetime
from pathlib import Path

import dags.common.core.constants as GLOBAL_CONST
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, dag, task
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.helper_functions import get_asset_metadata_value, run_sql

from docs import templates as CONST


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2020, 2, 1),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        GLOBAL_CONST.TAG_ASSET_CONSUMER,
        CONST.PIPELINE_ID,
    ],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/{CONST.PIPELINE_ID}/",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
    ],
    params={**GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS},
    max_active_runs=100,
)
def pipeline():
    asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[asset])
    def get_filename(triggering_asset_events):
        """Get the filename from the asset"""
        return get_asset_metadata_value(triggering_asset_events, asset, "filename")

    # TODO may want a task checking if this file has already been inserted
    @task(inlets=[asset])
    def get_source_date(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset_metadata_value(triggering_asset_events, asset, "source_date")

    @task(inlets=[asset])
    def get_delphi_ts(triggering_asset_events):
        """Get the current date, either from local context, or from the asset."""
        return get_asset_metadata_value(triggering_asset_events, asset, "delphi_ts")

    @task(inlets=[asset])
    def get_table_prefix(triggering_asset_events):
        """Get the data source to use as a prefix (either github or socrata)"""
        return get_asset_metadata_value(triggering_asset_events, asset, "metadata")

    @task(inlets=[asset])
    def get_overwrite_flag(triggering_asset_events):
        return get_asset_metadata_value(
            triggering_asset_events, asset, "is_backfill", default=False
        ) or CONST.RUNTIME_ENVIRONMENT in ["local", "development"]

    @task
    def overwrite_helper(overwrite_flag):
        """Workaround for not being able to do conditional logic on XComArgs."""
        return f"{'drop-create' if overwrite_flag else 'create'}"

    filename = get_filename()
    delphi_ts = get_delphi_ts()  # Unused atm.
    source_date_str = get_source_date()
    load_table_prefix = get_table_prefix()
    overwrite_flag = get_overwrite_flag()
    _overwrite_helper = overwrite_helper(overwrite_flag)

    create_long_table = run_sql(
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": f"{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str}",
            "columns": {
                "signal": "TEXT",
                "geo_type": "TEXT",
                "geo_value": "TEXT",
                "fill_method": "TEXT",
                "time_value": "DATE",
                "value": "DOUBLE PRECISION",
            },
            "runtime_environment": CONST.RUNTIME_ENVIRONMENT,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
            "overwrite": overwrite_flag,
        },
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        task_id="create_long_table",
    )

    pull_from_s3 = S3ToPostgresOperator(
        task_id="pull_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=filename,
        postgres_table_name=f"{CONST.PIPELINE_ID}.{load_table_prefix}_{source_date_str}",
        schema_types=None,
        mode=_overwrite_helper,
        trigger_rule="none_failed_min_one_success",
    )

    # the general process for the processing pipeline are:
    # 1: normalize / preprocessing for transformation
    # 2: transformation
    # 3: versioning

    source_date_str >> pull_from_s3
    filename >> pull_from_s3
    load_table_prefix >> create_long_table
    source_date_str >> create_long_table >> pull_from_s3

    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.

    normalize_data = EmptyOperator(task_id="normalize_data")

    transform_data = EmptyOperator(task_id="transform_data")

    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        column_types={
            "signal": "TEXT",
            "geo_type": "TEXT",
            "geo_value": "TEXT",
            "fill_method": "TEXT",
            "time_value": "DATE",
            "value": "DOUBLE PRECISION",
        },
        primary_keys=CONST.LONG_TABLE_PRIMARY_KEYS,
        source_table_name=f"{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str}",
        report_ts_nominal=source_date_str,
        raw_file_name=filename,
        value_columns=["value"],
        triggering_asset=None,
    )

    pull_from_s3 >> normalize_data >> transform_data >> versioning_tasks


pipeline()

if __name__ == "__main__":
    pipeline().test()
