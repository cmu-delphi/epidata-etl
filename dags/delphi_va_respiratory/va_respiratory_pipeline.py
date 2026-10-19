"""Indicator pipelines for the va_respiratory sources, cases and vaccinations (asset consumers).

Each consumes its own asset (one raw file, or a same-issue bundle), normalizes it, aggregates the
cumulative counts to standard geos via the VA-enrollee crosswalk, adds the per-100k rate (with
Wilson CI), and versions it into its own table, va_respiratory_versioned.{source}.

Cases also publish a 7-day incidence. Each VA file carries one reference date, so rather than
differencing against the versioned store, a cases run stages a window of raw files around the
triggering date (the latest upload per reference date as of its own upload time), differences
the cumulative snapshots into daily incidence, smooths it, and trims the warmup rows.
Vaccinations publish cumulative only, so they stage just the issue's own dates and skip all that.

See dags/delphi_va_respiratory/utils/constants.py for the window arithmetic.
"""

from datetime import datetime

from airflow.sdk import chain, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_va_respiratory.utils.constants as CONST
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.helper_functions import drop_temp_tables_by_pattern, make_create_schema_task
from dags.delphi_va_respiratory.utils.pipeline_tasks import (
    create_run_tables,
    normalize_and_ci,
    resolve_run_config,
    smooth_and_trim,
    stage_window,
    temporal_derivatives,
    va_geomapping,
)


def make_pipeline_dag(source: str):
    """Build one source's pipeline DAG (dag_id va_respiratory_{source})."""
    asset = CONST.ASSETS[source]
    cases = source == CONST.CASES

    @dag(
        dag_id=f"{CONST.PIPELINE_ID}_{source}",
        schedule=asset,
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
    def va_pipeline():
        @task(inlets=[asset], multiple_outputs=True)
        def resolve_pipeline_config(**context):
            """Extract asset-event metadata and compute derived table names."""
            return resolve_run_config(source, context)

        config = resolve_pipeline_config()
        create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

        # Cases also smooth a daily delta, kept in its own table.
        create_tables = create_run_tables(
            long_table_name=config["long_table_name"],
            overwrite=config["overwrite_flag"],
            delta_table_name=config["delta_table_name"] if cases else None,
        )

        # The latest upload per reference date, each normalized to its own time_value. Vaccinations
        # need no warmup or forward days, since nothing is differenced.
        staged = stage_window(
            source=source,
            normalized_table_name=config["normalized_table_name"],
            anchor_time_value=config["time_value"],
            window_start_time_value=config["window_start_time_value"],
            as_of=config["upload_ts"],
            warmup_days=CONST.WARMUP_DAYS if cases else 0,
            forward_days=CONST.FORWARD_DAYS if cases else 0,
        )

        crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)

        if cases:
            derivative = temporal_derivatives(
                from_table_name=config["normalized_table_name"],
                to_table_name=config["derived_table_name"],
            )
            geomapping = va_geomapping(
                from_table_name=config["derived_table_name"],
                long_table_name=config["long_table_name"],
                delta_table_name=config["delta_table_name"],
                from_code="va_catchment",
                geos=CONST.CASE_GEOS,
                crosswalk_table_name=crosswalk_table_name,
            )
            smoothed = smooth_and_trim(
                delta_table_name=config["delta_table_name"],
                smoothed_table_name=config["smoothed_table_name"],
                long_table_name=config["long_table_name"],
                window_start_time_value=config["window_start_time_value"],
            )
            steps = [staged, derivative, geomapping, smoothed]
        else:
            # Without a delta table only the cumulative rows are routed into the long table.
            geomapping = va_geomapping(
                from_table_name=config["normalized_table_name"],
                long_table_name=config["long_table_name"],
                from_code="state",
                geos=CONST.VACCINE_GEOS,
                crosswalk_table_name=crosswalk_table_name,
            )
            steps = [staged, geomapping]

        rate_ci = normalize_and_ci(
            long_table_name=config["long_table_name"],
            crosswalk_table_name=crosswalk_table_name,
        )

        # One versioned table per source, as claims_data does (version_table_name = source).
        versioning_tasks = make_versioning_tasks(
            GLOBAL_CONST.PG_CONN_ID,
            CONST.PIPELINE_ID,
            schema=CONST.VERSIONING_SCHEMA,
            version_table_name=source,
            source_table_name=config["long_table_name"],
            report_ts_nominal=config["report_ts_nominal"],
            raw_file_name=config["filename"],
            versioning_config=config["versioning_config"],
        )

        cleanup = drop_temp_tables_by_pattern(
            CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["temp_table_pattern"]
        )

        chain(config, create_schemas, create_tables, *steps, rate_ci, versioning_tasks["before"])
        crosswalk_table_name >> geomapping
        versioning_tasks["after"] >> cleanup

    return va_pipeline()


for source in CONST.RAW_FILE_TYPES:
    make_pipeline_dag(source)
