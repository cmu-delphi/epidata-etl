"""Indicator pipeline for va_respiratory (asset consumer).

Consumes the va_respiratory asset (one raw cases or vaccines file). Each VA file carries one
reference date, so rather than differencing against the versioned store, the run stages a window
of raw files around the triggering date (the latest upload per reference date as of the triggering
file's own upload time) and derives everything from that window: normalize to source grain,
difference the cumulative snapshots into daily incidence, aggregate to standard geos via the
VA-enrollee crosswalk, smooth the delta into a 7-day average, trim the warmup rows, normalize the
case rate to per-100k enrolled veterans (with Wilson CI), then hand the long table to the standard
versioning + acquisition path.

See dags/delphi_va_respiratory/utils/constants.py for the window arithmetic.
"""

import re
from datetime import datetime
from pathlib import Path

from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_va_respiratory.utils.constants as CONST
from dags.delphi_va_respiratory.utils.helper_functions import upload_ts_from_s3_key
from dags.common.pipeline.operators.acq_operator import AcquisitionOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
    run_sql,
)
from dags.delphi_va_respiratory.utils.pipeline_tasks import (
    temporal_derivatives,
    make_acq_table,
    normalize_and_ci,
    stage_window,
    take_7dav,
    trim_to_publish_window,
    va_geomapping,
)

# Per-data-type geo aggregation config.
_FROM_CODE = {"cases": "va_facility", "vaccines": "state"}
_GEOS = {"cases": CONST.CASE_GEOS, "vaccines": CONST.VACCINE_GEOS}


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=CONST.ASSET,
    start_date=datetime(2025, 4, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/va_respiratory",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    max_active_runs=1000,
)
def va_respiratory():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract asset-event metadata and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        # Zero events means the DAG was triggered without an asset event (e.g. a
        # manual/direct trigger). There's nothing to process, and print/get would
        # index an empty list — skip before touching them.
        if len(triggering_asset_events[CONST.ASSET]) == 0:
            raise AirflowSkipException("No triggering asset events (manual trigger?); nothing to process.")
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        table_prefix = asset_metadata.get("metadata")
        # The asset DAG's emit task carries outlets=[ASSET], so Airflow fires an
        # asset event even on a no-op run that found no changed files (extra={}).
        # That's a "nothing new to process" trigger, not an error — skip it.
        if not asset_metadata or table_prefix is None:
            raise AirflowSkipException("Asset event carried no metadata (no new data); nothing to process.")
        if table_prefix not in ("cases", "vaccines"):
            raise AirflowFailException(f"Expected metadata 'cases' or 'vaccines', got {table_prefix!r}.")

        source_date = asset_metadata.get("source_date")
        if source_date is None:
            raise AirflowFailException("Expected 'source_date' in asset metadata.")
        # Reference date is the source file's YYYYMMDD, parsed to an ISO date string.
        time_value = datetime.strptime(source_date, "%Y%m%d").strftime("%Y-%m-%d")
        # Earliest sibling of a merged same-issue event defaults to
        # this file's own reference date for a plain single-file event.
        window_start_source_date = asset_metadata.get("window_start_source_date", source_date)
        window_start_time_value = datetime.strptime(window_start_source_date, "%Y%m%d").strftime("%Y-%m-%d")
        file_ts = re.search(r"(\d{8}T\d{6})", asset_metadata["filename"]).group(1).lower()

        overwrite_flag = asset_metadata.get("overwrite_flag", False) or CONST.RUNTIME_ENVIRONMENT == "local"
        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        # run_id token makes the suffix unique per run, so replayed events for the
        # same file get isolated tables instead of clobbering each other.
        run_token = re.sub(r"\W+", "", context["run_id"])[-12:]
        run_suffix = f"{source_date}_{file_ts}_{run_token}"
        report_ts_nominal = upload_ts_from_s3_key(asset_metadata["filename"])
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "table_prefix": table_prefix,
            "time_value": time_value,
            "window_start_time_value": window_start_time_value,
            "report_ts_nominal": report_ts_nominal,
            # Derived here because config[...] is an XComArg at DAG-definition time and cannot be sliced.
            "issue_date": report_ts_nominal[:10].replace("-", ""),
            "normalized_table_name": f"{table_prefix}_normalized_{run_suffix}",
            "derived_table_name": f"{table_prefix}_derived_{run_suffix}",
            "delta_table_name": f"{table_prefix}_delta_{run_suffix}",
            "smoothed_table_name": f"{table_prefix}_smoothed_{run_suffix}",
            "long_table_name": f"{table_prefix}_{CONST.LONG_TABLE_NAME}_{run_suffix}",
            "acq_table_name": f"{table_prefix}_acq_table_{run_suffix}",
            "temp_table_pattern": f"{table_prefix}%{run_suffix}",
            "from_code": _FROM_CODE[table_prefix],
            "geos": _GEOS[table_prefix],
            "overwrite_flag": overwrite_flag,
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()
    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    _create_long_table = run_sql.override(task_id="create_long_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["long_table_name"],
            "columns": CONST.LONG_TABLE_COLUMN_TYPES,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
            "overwrite": config["overwrite_flag"],
        },
    )

    _create_delta_table = run_sql.override(task_id="create_delta_table")(
        Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["delta_table_name"],
            "columns": CONST.LONG_TABLE_COLUMN_TYPES,
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
            "overwrite": True,
        },
    )

    # Stages the window of raw files (latest upload per reference date) and normalizes each to its
    # own time_value.
    staged = stage_window(
        table_prefix=config["table_prefix"],
        normalized_table_name=config["normalized_table_name"],
        anchor_time_value=config["time_value"],
        window_start_time_value=config["window_start_time_value"],
        as_of=config["report_ts_nominal"],
    )

    derivative = temporal_derivatives(
        from_table_name=config["normalized_table_name"],
        to_table_name=config["derived_table_name"],
    )

    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)

    geomapping = va_geomapping(
        from_table_name=config["derived_table_name"],
        long_table_name=config["long_table_name"],
        delta_table_name=config["delta_table_name"],
        from_code=config["from_code"],
        geos=config["geos"],
        crosswalk_table_name=crosswalk_table_name,
    )

    seven_dav = take_7dav(
        delta_table_name=config["delta_table_name"],
        smoothed_table_name=config["smoothed_table_name"],
        long_table_name=config["long_table_name"],
        table_prefix=config["table_prefix"],
    )

    trim = trim_to_publish_window(
        long_table_name=config["long_table_name"],
        anchor_time_value=config["window_start_time_value"],
    )

    rate_ci = normalize_and_ci(
        long_table_name=config["long_table_name"],
        crosswalk_table_name=crosswalk_table_name,
    )

    acq_table = make_acq_table(
        long_table_name=config["long_table_name"],
        acq_table_name=config["acq_table_name"],
    )

    acquisition_task = AcquisitionOperator(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        ssh_conn_id=GLOBAL_CONST.ACQUISITION_CONN_ID,
        cronicle_conn_id=GLOBAL_CONST.CRONICLE_CONN_ID,
        time_type=CONST.LEGACY_ACQ_TIME_TYPE,
        issue_date=config["issue_date"],
        source=CONST.PIPELINE_ID,
        load_table=acq_table,
        skip_flag=config["skip_acquisition"],
    )

    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["report_ts_nominal"],
        raw_file_name=config["filename"],
        versioning_config=config["versioning_config"],
    )

    _cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["temp_table_pattern"]
    )

    (
        config
        >> create_schemas
        >> _create_long_table
        >> _create_delta_table
        >> staged
        >> derivative
        >> geomapping
        >> seven_dav
        >> trim
        >> rate_ci
        >> [versioning_tasks["before"], acq_table]
    )
    crosswalk_table_name >> geomapping
    acq_table >> acquisition_task
    versioning_tasks["after"] >> _cleanup
    acquisition_task >> _cleanup


va_respiratory()

if __name__ == "__main__":
    va_respiratory().test()
