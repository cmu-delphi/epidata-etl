"DAG to process NHSN files from any source into the postgres tables."

from datetime import datetime
from pathlib import Path

from airflow.sdk import Asset, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.helper_functions import get_asset_metadata_value, run_sql
from dags.delphi_nhsn.utils.nhsn_tasks import nhsn_geomapping, normalize_nhsn_table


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
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nhsn/",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
    ],
    params={**GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS},
    max_active_runs=1000,
)
def nhsn():
    nhsn_asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[nhsn_asset])
    def get_filename(triggering_asset_events):
        """Get the filename from the asset"""
        return get_asset_metadata_value(triggering_asset_events, nhsn_asset, "filename")

    # TODO may want a task checking if this file has already been inserted
    @task(inlets=[nhsn_asset])
    def get_source_date(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset_metadata_value(triggering_asset_events, nhsn_asset, "source_date")

    @task(inlets=[nhsn_asset])
    def get_delphi_ts(triggering_asset_events):
        """Get the current date, either from local context, or from the asset."""
        return get_asset_metadata_value(triggering_asset_events, nhsn_asset, "delphi_ts")

    @task(inlets=[nhsn_asset])
    def get_table_prefix(triggering_asset_events):
        """Get the data source to use as a prefix (either github or socrata)"""
        return get_asset_metadata_value(triggering_asset_events, nhsn_asset, "metadata")

    @task(inlets=[nhsn_asset])
    def get_overwrite_flag(triggering_asset_events):
        return get_asset_metadata_value(
            triggering_asset_events, nhsn_asset, "backfill", default=False
        ) or CONST.RUNTIME_ENVIRONMENT in ["local", "development"]

    @task
    def overwrite_helper(overwrite_flag):
        """Workaround for not being able to do conditional logic on XComArgs."""
        return f"{'drop-create' if overwrite_flag else 'create'}"

    @task(inlets=[nhsn_asset])
    def get_skip_acq_flag(triggering_asset_events):
        return get_asset_metadata_value(triggering_asset_events, nhsn_asset, "skip_acquisition", default=False)

    filename = get_filename()
    delphi_ts = get_delphi_ts()  # Unused atm.
    source_date_str = get_source_date()
    load_table_prefix = get_table_prefix()
    overwrite_flag = get_overwrite_flag()
    _overwrite_helper = overwrite_helper(overwrite_flag)
    skip_acq_flag = get_skip_acq_flag()

    create_long_table = run_sql.override(task_id="create_long_table")(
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
            "overwrite": overwrite_flag,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
        },
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
    )

    pull_nhsn_from_s3 = S3ToPostgresOperator(
        task_id="pull_nhsn_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=filename,
        postgres_table_name=f"{CONST.PIPELINE_ID}.{load_table_prefix}_{source_date_str}",
        schema_types=None,
        mode=_overwrite_helper,
        trigger_rule="none_failed_min_one_success",
    )

    signal_columns = normalize_nhsn_table(
        source_date_str, load_table_prefix, f"{load_table_prefix}_normalized_{source_date_str}"
    )
    geomapping_group = nhsn_geomapping(
        load_table_prefix=load_table_prefix,
        source_date_str=source_date_str,
        signals=signal_columns,
        geos=CONST.EXTRACT_ONLY_GEOS,
    )

    @task
    def get_acq_name(load_table_prefix):
        if load_table_prefix == "main":
            return "nhsn_main"
        elif load_table_prefix == "prelim":
            return "nhsn_prelim"

    acq_name = get_acq_name(load_table_prefix)
    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        ssh_conn_id=GLOBAL_CONST.ACQUISITION_CONN_ID,
        cronicle_conn_id=GLOBAL_CONST.CRONICLE_CONN_ID,
        time_type="week",
        issue_date=source_date_str,
        source=acq_name,
        load_table=f"{CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str}",
        skip_flag=skip_acq_flag,
    )

    source_date_str >> pull_nhsn_from_s3
    filename >> pull_nhsn_from_s3
    source_date_str >> geomapping_group
    load_table_prefix >> create_long_table
    overwrite_flag >> create_long_table
    _overwrite_helper >> pull_nhsn_from_s3
    source_date_str >> create_long_table >> pull_nhsn_from_s3 >> signal_columns >> geomapping_group

    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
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

    geomapping_group >> versioning_tasks["before"]
    geomapping_group >> acq_name >> acquisition_task


nhsn()

if __name__ == "__main__":
    nhsn().test()
