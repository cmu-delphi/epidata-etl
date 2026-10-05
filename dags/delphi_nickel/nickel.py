"""indicator pipeline for nickel"""

from datetime import datetime
from pathlib import Path

from airflow.sdk import Asset, dag, task

import dags.delphi_nickel.utils.constants as CONST
from dags.common.core import constants as GLOBAL_CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    log_rows,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
)
from dags.delphi_nickel.utils.nickel_tasks import (
    dp_noise_nickel_table,
    nickel_geomapping_county,
    nickel_geomapping_other_geos,
    read_keep_keys,
)


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2025, 12, 1),
    render_template_as_native_obj=True,
    catchup=False,
    tags=["indicator", CONST.PIPELINE_ID],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/{CONST.PIPELINE_ID}",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    params=GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS,
    max_active_runs=1000,
)
def nickel():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        source_date = asset_metadata.get("source_date", None)
        if source_date is None:
            raise ValueError(
                "Expected 'source_date' field in asset metadata, but it wasn't present. Check upstream asset events."
            )

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        # An event from before this param existed carries an explicit null, and
        # resolve_config_bundle only fills ABSENT keys. Use this source's default.
        if versioning_config.get("time_window_days") is None:
            versioning_config["time_window_days"] = CONST.TIME_WINDOW_DAYS
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            # Top-level on purpose: XComArg.__getitem__ replaces the key instead of
            # nesting, so config["versioning_config"]["time_window_days"] is None.
            "time_window_days": versioning_config["time_window_days"],
            "normalized_table_name": f"pull_data_normalized_{source_date}",
            "perc_pos_std_table_name": f"derived_perc_pos_and_std_{source_date}",
            "sum_7d_table_name": f"summed_pull_data_normalized_{source_date}",
            "county_table_name": f"{CONST.PIPELINE_ID}_long_county_{source_date}",
            "noised_table_name": f"{CONST.PIPELINE_ID}_long_county_noised_{source_date}",
            "all_geos_table_name": f"{CONST.PIPELINE_ID}_long_all_geos_{source_date}",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()

    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    # Normalize in DuckDB; only the ~6% of rows that survive reach Postgres.
    # The s3-to-sql queue runs one task per worker, so DuckDB's ~1GB is not
    # shared. See docs/README.md § Normalize in DuckDB, before Postgres.
    @task(pool="postgres_pool", queue="s3-to-sql", trigger_rule="none_failed_min_one_success")
    def load_normalized_table(filename, normalized_table_name, source_date, time_window_days, **context):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        select_sql = hook.render_sql(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/{CONST.PIPELINE_ID}/normalize_nickel_parquet.sql"),
            params={
                "now": source_date,
                # TEMPORARY scaffolding -- see docs/README.md § Temporary scaffolding.
                "reference_date_cutoff": CONST.REFERENCE_DATE_CUTOFF,
                # Same span versioning scans, so normalize never emits a row outside it.
                "time_window_days": time_window_days,
                "geo_cols": list(CONST.RAW_LOCATION_COLUMNS.keys()) + ["age_group"],
                "encountertypes_to_keep": tuple(CONST.ENCOUNTERTYPES_MAP.keys()),
                # Rename delphi_* buckets to the ip/op/ed signal suffixes.
                "encountertype_map": list(CONST.ENCOUNTERTYPES_MAP.items()),
                "encountertype_groups": list(set(CONST.ENCOUNTERTYPES_MAP.values())),
                "signal_columns": list(CONST.VALUE_COLUMNS.keys()),
            },
            context=context,
        )
        hook.write_s3_file_to_postgres(
            aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
            s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
            s3_key=filename,
            postgres_table_name=f"{CONST.PIPELINE_ID}.{normalized_table_name}",
            schema_types=CONST.NORMALIZED_COLUMNS,
            mode="drop-create",
            select_sql=select_sql,
        )
        log_rows(hook, CONST.PIPELINE_ID, normalized_table_name, step="normalized")

    load_normalized = load_normalized_table(
        config["filename"], config["normalized_table_name"], config["source_date"], config["time_window_days"]
    )

    # Percent positive + Wilson CI + publish gate; see postprocess_to_percent.sql.
    @task
    def postprocess_to_percent_task(from_table, to_table, **context):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/{CONST.PIPELINE_ID}/postprocess_to_percent.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": from_table,
                "to_table_name": to_table,
                "value_col": "value",
                "reference_col": "denom",
                "keep_geos": tuple(CONST.UNCENSORED_GEOS),
                "keep_specific_keys": read_keep_keys(),
            },
            context=context,
        )

    postprocess_to_percent = postprocess_to_percent_task(config["sum_7d_table_name"], config["perc_pos_std_table_name"])

    # This order is forced; see docs/README.md § Step ordering.
    geomapping_county_task = nickel_geomapping_county(
        from_table_name=config["normalized_table_name"],
        county_table_name=config["county_table_name"],
        source_date_str=config["source_date"],
        crosswalk_version_id=CONST.CROSSWALK_VERSION,
    )

    dp_noise_task = dp_noise_nickel_table(
        county_table_name=config["county_table_name"],
        noised_table_name=config["noised_table_name"],
        source_date=config["source_date"],
    )

    geomapping_other_geos_task = nickel_geomapping_other_geos(
        noised_table_name=config["noised_table_name"],
        all_geos_table_name=config["all_geos_table_name"],
        source_date_str=config["source_date"],
        crosswalk_version_id=CONST.CROSSWALK_VERSION,
    )

    @task
    def calculate_7d_sums(all_geos_table_name, sum_7d_table_name, **context):
        """7-day SUM per series, one wide pass over value/denom/noise_var; see README § Wide vs. long, per step."""
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/smooth_long_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": all_geos_table_name,
                "to_table_name": sum_7d_table_name,
                "partition_cols": ["signal", "geo_type", "geo_value", "age_group", "fill_method"],
                "value_cols": ["value", "denom", "noise_var"],
                "agg": "sum",
                "window_periods": CONST.SMOOTHING_WINDOW_DAYS,
                "min_required": 5,
            },
            context=context,
        )
        log_rows(hook, CONST.PIPELINE_ID, sum_7d_table_name, step="summed")

        sum_7d_table = f"{CONST.PIPELINE_ID}.{sum_7d_table_name}"
        # Incomplete windows come out NULL; do not publish them.
        hook.run(f"DELETE FROM {sum_7d_table} WHERE value IS NULL OR denom IS NULL;")
        log_rows(hook, CONST.PIPELINE_ID, sum_7d_table_name, step="smoothed")

    sum_7d = calculate_7d_sums(config["all_geos_table_name"], config["sum_7d_table_name"])

    (
        config
        >> create_schemas
        >> load_normalized
        >> geomapping_county_task
        >> dp_noise_task
        >> geomapping_other_geos_task
        >> sum_7d
        >> postprocess_to_percent
    )

    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["perc_pos_std_table_name"],
        report_ts_nominal=config["source_date"],
        raw_file_name=config["filename"],
        versioning_config=config["versioning_config"],
    )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["source_date"]
    )

    postprocess_to_percent >> versioning_tasks["before"]
    # Cleanup drops the percent table, which versioning_ingest reads.
    versioning_tasks["after"] >> cleanup  # type: ignore[operator]


nickel()

if __name__ == "__main__":
    nickel().test()
