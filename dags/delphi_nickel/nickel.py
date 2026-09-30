"""indicator pipeline for nickel"""

from datetime import datetime
from pathlib import Path

import polars as pl
from airflow.sdk import Asset, dag, task

import dags.delphi_nickel.utils.constants as CONST
from dags.common.core import constants as GLOBAL_CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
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
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "load_table_name": f"pull_data_{source_date}",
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

    pull_nickel_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['load_table_name']}",
        mode="drop-create",
        schema_types=CONST.SOURCE_COLUMNS,
        trigger_rule="none_failed_min_one_success",
    )

    # TEMPORARY scaffolding -- see docs/README.md § Temporary scaffolding.
    @task(pool="postgres_pool")
    def shrink_load_table(load_table_name, **context):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        table = f"{CONST.PIPELINE_ID}.{load_table_name}"
        # Logged here (not in pull_nickel_from_s3, a shared operator) so we
        # see the raw count both before and after the cutoff delete below.
        log_rows(hook, CONST.PIPELINE_ID, load_table_name, step="raw_loaded")
        hook.run(
            f"DELETE FROM {table} WHERE reference_date < %s;",
            parameters=(CONST.REFERENCE_DATE_CUTOFF,),
        )
        log_rows(hook, CONST.PIPELINE_ID, load_table_name, step="raw_shrunk")

    shrink_load = shrink_load_table(config["load_table_name"])

    @task(pool="postgres_pool")
    def normalize_nickel_table(load_table_name, normalized_table_name, **context):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/{CONST.PIPELINE_ID}/normalize_nickel_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": load_table_name,
                "to_table_name": normalized_table_name,
                "now": f"{config['source_date']}",
                # Remove rows where all key columns are missing.
                "geo_cols": list(CONST.RAW_LOCATION_COLUMNS.keys()) + ["age_group"],
                # Drop unused encountertypes
                "encountertypes_to_keep": tuple(CONST.ENCOUNTERTYPES_MAP.keys()),
                # Group raw encountertypes into inpatient/outpatient/ed groups.
                "encountertype_map": list(CONST.ENCOUNTERTYPES_MAP.items()),
                "encountertype_groups": list(set(CONST.ENCOUNTERTYPES_MAP.values())),
                "signal_columns": list(CONST.VALUE_COLUMNS.keys()),
                "key_columns": list(CONST.KEY_COLUMNS.keys()),
            },
            context=context,
        )
        log_rows(hook, CONST.PIPELINE_ID, normalized_table_name, step="normalized")

    normalize_nickel = normalize_nickel_table(config["load_table_name"], config["normalized_table_name"])

    # Percent positive + Wilson CI + geocensoring -- see docs/README.md § Confidence intervals
    # and postprocess_to_percent.sql.
    @task
    def postprocess_to_percent_task(from_table, to_table, **context):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

        # Get sets of keys (geo type, etc) to keep
        keep_key_df = pl.read_csv(CONST.KEEP_GEOS_LIST_PATH, schema_overrides={"geo_value": pl.Utf8})[["geo_type", "geo_value", "signal", "age_group"]]
        keep_key_tuples = [tuple(x) for x in keep_key_df.iter_rows()]
        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/{CONST.PIPELINE_ID}/postprocess_to_percent.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": from_table,
                "to_table_name": to_table,
                "value_col": "value",
                "reference_col": "denom",
                "keep_geos": tuple(CONST.UNCENSORED_GEOS),
                "keep_specific_keys": keep_key_tuples,
            },
            context=context,
        )

    postprocess_to_percent = postprocess_to_percent_task(config["sum_7d_table_name"], config["perc_pos_std_table_name"])

    # geomap county -> DP noise -> geomap other geos -> smooth; see
    # docs/README.md § Step ordering, and why it is forced.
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
        """Smooth the noised, geomapped counts (value/denom/noise_var) into a fresh table.

        Runs after geo-aggregation, one window pass over all three melted
        measures. See docs/README.md § Wide vs. long, per step and
        § Step ordering, and why it is forced.
        """
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        partition_cols = ["signal", "geo_type", "geo_value", "age_group", "fill_method"]

        melted_table = f"melted_{all_geos_table_name}"
        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/melt_wide_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": all_geos_table_name,
                "to_table_name": melted_table,
                "id_cols": partition_cols + ["time_value"],
                "value_cols": ["value", "denom", "noise_var"],
            },
            context=context,
        )

        smoothed_table = f"{sum_7d_table_name}__long"
        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/smooth_long_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": melted_table,
                "to_table_name": smoothed_table,
                "partition_cols": partition_cols + ["measure"],
                "value_col": "value",
                "agg": "sum",
                "window_periods": 7,
                "min_required": 5,
            },
            context=context,
        )

        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/pivot_long_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": smoothed_table,
                "to_table_name": sum_7d_table_name,
                "id_cols": partition_cols + ["time_value"],
                "measures": ["value", "denom", "noise_var"],
            },
            context=context,
        )
        log_rows(hook, CONST.PIPELINE_ID, sum_7d_table_name, step="summed")

        sum_7d_table = f"{CONST.PIPELINE_ID}.{sum_7d_table_name}"
        # Drop incomplete-window rows the smoother NULLed rather than publish
        # them -- see docs/README.md § Assumptions and contracts.
        hook.run(f"DELETE FROM {sum_7d_table} WHERE value IS NULL OR denom IS NULL;")
        log_rows(hook, CONST.PIPELINE_ID, sum_7d_table_name, step="smoothed")

    sum_7d = calculate_7d_sums(config["all_geos_table_name"], config["sum_7d_table_name"])

    (
        config
        >> create_schemas
        >> pull_nickel_from_s3
        >> shrink_load
        >> normalize_nickel
        >> geomapping_county_task
        >> dp_noise_task
        >> geomapping_other_geos_task
        >> sum_7d
        >> postprocess_to_percent
    )

    # Versioning MVP.
    # 1. Compute percent positive + CI bounds from the smoothed table. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the percent-positive table into the versioned table.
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
    # Cleanup must wait for versioning_ingest to complete before dropping the
    # source table (derived_perc_pos_and_std_*), which versioning_ingest reads from.
    versioning_tasks["after"] >> cleanup  # type: ignore[operator]


nickel()

if __name__ == "__main__":
    nickel().test()
