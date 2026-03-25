"""indicator pipeline for nssp"""

from datetime import datetime
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.operators.acq_operator import AcquisitionOperator
from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.task_groups.versioning import make_versioning_tasks
from dags.common.utils.helper_functions import (
    get_asset_metadata_value,
    run_sql,
)
from dags.delphi_nssp.utils.nssp_tasks import make_acq_table, normalize_nssp_table, nssp_geomapping

# TODO: Only here because staging/production already setup their versioning
# tables with "val" column. Remove once those tables are rebuilt.
VERSIONING_VALUE_NAME = "val" if CONST.RUNTIME_ENVIRONMENT in ["production", "staging"] else "value"


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2024, 4, 17),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/nssp",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    params={**GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS},
    max_active_runs=1000,
)
def nssp():
    nssp_asset = Asset(CONST.ASSET_NAME)

    @task(inlets=[nssp_asset])
    def get_s3_filename(triggering_asset_events):
        """Get the filename from the asset"""
        return get_asset_metadata_value(triggering_asset_events, nssp_asset, "filename")

    # TODO may want a task checking if this file has already been inserted
    @task(inlets=[nssp_asset])
    def get_source_date(triggering_asset_events):
        """Get the logical date, either from local context, or from the asset."""
        return get_asset_metadata_value(triggering_asset_events, nssp_asset, "source_date")

    @task(inlets=[nssp_asset])
    def get_delphi_ts(triggering_asset_events):
        """Get the current date, either from local context, or from the asset."""
        return get_asset_metadata_value(triggering_asset_events, nssp_asset, "delphi_ts")

    @task(inlets=[nssp_asset])
    def get_table_prefix(triggering_asset_events):
        """Get the data source to use as a prefix (either github or socrata)"""
        table_prefix = get_asset_metadata_value(triggering_asset_events, nssp_asset, "metadata")
        if table_prefix not in CONST.VALID_PREFIXES:
            raise AirflowFailException(f"{table_prefix} isn't one of the allowed prefixes: {CONST.VALID_PREFIXES}")
        return table_prefix

    @task(inlets=[nssp_asset])
    def get_overwrite_flag(triggering_asset_events):
        return get_asset_metadata_value(
            triggering_asset_events, nssp_asset, "backfill", default=False
        ) or CONST.RUNTIME_ENVIRONMENT in ["local", "development"]

    @task
    def overwrite_helper(overwrite_flag):
        """Workaround for not being able to do conditional logic on XComArgs."""
        return f"{'drop-create' if overwrite_flag else 'create'}"

    s3_filename = get_s3_filename()
    delphi_ts = get_delphi_ts()
    source_date_str = get_source_date()
    load_table_prefix = get_table_prefix()
    overwrite_flag = get_overwrite_flag()
    _overwrite_helper = overwrite_helper(overwrite_flag)

    @task
    def get_long_table_name(prefix, source_date_str):
        return f"{prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str}"

    long_table_name = get_long_table_name(load_table_prefix, source_date_str)

    _create_long_table = run_sql.override(task_id="create_long_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": long_table_name,
            "columns": {
                "signal": "VARCHAR(255)",
                "geo_type": "VARCHAR(255)",
                "geo_value": "VARCHAR(255)",
                "fill_method": "VARCHAR(255)",
                "time_value": "DATE",
                VERSIONING_VALUE_NAME: "DOUBLE PRECISION",
            },
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
            "overwrite": overwrite_flag,
        },
    )

    pull_nssp_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=s3_filename,
        postgres_table_name=f"{CONST.PIPELINE_ID}.{load_table_prefix}_{source_date_str}",
        schema_types=None,
        mode=_overwrite_helper,
        trigger_rule="none_failed_min_one_success",
    )

    @task
    def get_normalized_table_name(load_table_prefix):
        return f"{load_table_prefix}_normalized_{source_date_str}"

    table_name_normalized = get_normalized_table_name(load_table_prefix)
    normalize_load_table = normalize_nssp_table(source_date_str, load_table_prefix, table_name_normalized)
    geomapping_task = nssp_geomapping(
        source_date_str=source_date_str,
        load_table_prefix=load_table_prefix,
        crosswalk_version_id=CONST.CROSSWALK_VERSION,
        value_col=VERSIONING_VALUE_NAME,
    )

    acq_table = make_acq_table(load_table_prefix, source_date_str, value_col=VERSIONING_VALUE_NAME)

    geomapping_task >> acq_table

    @task
    def get_acq_name(load_table_prefix):
        if load_table_prefix == CONST.GITHUB_PREFIX:
            return "nssp_github"
        elif load_table_prefix == CONST.SOCRATA_PREFIX:
            return "nssp"

    acq_name = get_acq_name(load_table_prefix)
    # the final step that loads data into the API; all signal processing Tasks should ultimately chain to this and versioning:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        ssh_conn_id=GLOBAL_CONST.ACQUISITION_CONN_ID,
        cronicle_conn_id=GLOBAL_CONST.CRONICLE_CONN_ID,
        time_type=CONST.LEGACY_ACQ_TIME_TYPE,
        issue_date=source_date_str,
        source=acq_name,
        load_table=acq_table,
    )

    source_date_str >> pull_nssp_from_s3
    s3_filename >> pull_nssp_from_s3
    source_date_str >> geomapping_task
    overwrite_flag >> _create_long_table
    _overwrite_helper >> pull_nssp_from_s3
    source_date_str >> _create_long_table >> pull_nssp_from_s3 >> normalize_load_table >> geomapping_task

    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        column_types={
            "signal": "VARCHAR(255)",
            "geo_type": "VARCHAR(255)",
            "geo_value": "VARCHAR(255)",
            "fill_method": "VARCHAR(255)",
            "time_value": "DATE",
            VERSIONING_VALUE_NAME: "DOUBLE PRECISION",
        },
        primary_keys=CONST.LONG_TABLE_PRIMARY_KEYS,
        source_table_name=f"{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str}",
        report_ts_nominal=source_date_str,
        raw_file_name=s3_filename,
        value_columns=[VERSIONING_VALUE_NAME],
        triggering_asset=None,
    )

    geomapping_task >> versioning_tasks["before"]
    geomapping_task >> acq_name >> acquisition_task


nssp()

if __name__ == "__main__":
    nssp().test()
