"""indicator pipeline for nickel"""

from datetime import datetime
from pathlib import Path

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
    run_sql,
)
from dags.delphi_nickel.utils.nickel_tasks import (
    # dp_noise_nickel_table,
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
    max_active_runs=1,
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
            "long_table_name": f"{CONST.PIPELINE_ID}_long_{source_date}",
            "versioning_config": versioning_config,
        }

    config = resolve_pipeline_config()

    create_schemas = make_create_schema_task(CONST.PIPELINE_ID)

    create_long_table = run_sql.override(task_id="create_long_table")(
        conn_id=GLOBAL_CONST.PG_CONN_ID,
        sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/create_and_overwrite_tables.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "table_name": config["long_table_name"],
            "columns": CONST.LONG_TABLE_COLUMN_TYPES,
            # No primary key: the raw data is assumed unique on the key columns
            # (no pipeline has ever tripped the old PK), and index maintenance
            # dominated the bulk geomap insert and smoothing refill. A raw-data
            # uniqueness check is planned for the validation pass instead.
            "overwrite": True,
        },
    )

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

    # TEMPORARY (2026-07-24): drop pre-cutoff history right after load so an
    # oversized snapshot fits through the pipeline in one run. Backfill the
    # older reference_dates separately, then remove this task and
    # CONST.REFERENCE_DATE_CUTOFF.
    @task(pool="postgres_pool")
    def shrink_load_table(load_table_name, **context):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        table = f"{CONST.PIPELINE_ID}.{load_table_name}"
        # pull_nickel_from_s3 is a shared S3ToPostgresOperator we don't
        # modify, so log the raw table's count here, at the start of the next
        # pg_hook task -- both before and after the cutoff delete below.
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

    # Calculate percent positive and Wilson CI bounds from raw counts.
    # See SQL comments for details on calculation method.
    @task
    def calc_percent_positive_task(from_table, to_table, **context):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/{CONST.PIPELINE_ID}/calculate_percent_positive.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": from_table,
                "to_table_name": to_table,
                "value_col": "value",
                "reference_col": "denom",
            },
            context=context,
        )

    calc_percent_positive = calc_percent_positive_task(config["long_table_name"], config["perc_pos_std_table_name"])

    # Geomap raw (unsmoothed) counts zip -> county -> every other geo first,
    # then smooth afterward (calculate_7d_sums below) -- see its docstring for
    # why this order, rather than the reverse, avoids a zero/spike artifact in
    # low-provider-count geos and is also considerably faster. Both tasks
    # write raw counts into long_table_name; calculate_7d_sums swaps its
    # smoothed staging table in under the same name afterward (the long
    # table carries no constraints, so a drop-and-rename is safe).
    geomapping_county_task = nickel_geomapping_county(
        from_table_name=config["normalized_table_name"],
        long_table_name=config["long_table_name"],
        source_date_str=config["source_date"],
        crosswalk_version_id=CONST.CROSSWALK_VERSION,
    )

    # dp_noise_task = dp_noise_nickel_table(
    #     long_table_name=config["long_table_name"],
    # )

    geomapping_other_geos_task = nickel_geomapping_other_geos(
        long_table_name=config["long_table_name"],
        source_date_str=config["source_date"],
        crosswalk_version_id=CONST.CROSSWALK_VERSION,
    )

    # value and denom are melted to measure rows, smoothed across every
    # geo x signal x age_group series in ONE window pass, and pivoted back
    # wide -- replacing the per-column smooth loop + join_smoothed_columns.
    @task
    def calculate_7d_sums(long_table_name, staging_table_name, **context):
        """Smooth long_table_name's raw geomapped counts (value + denom) in place.

        Runs after geo-aggregation rather than before it. The old order
        smoothed at zip granularity (partition_cols = state/zip/age_group)
        and only geo-aggregated afterward, so the `min_required` (5-of-7)
        presence gate below was checked on each individual zip's daily
        reporting. A low-provider-count state like CT can have every one of
        its zips independently miss that gate in the same week (e.g. from
        reporting backfill lag), collapsing the whole state's smoothed total
        to zero via the zero-fill COALESCE in nickel_geomapping_*, then
        jumping back up once the zips backfill -- a hard zero/spike artifact,
        not genuine smoothing. Checking `min_required` on the already
        geo-aggregated (denser) daily series instead makes that collapse far
        less likely, since it takes the whole state's combined reporting
        missing the gate, not any single contributing zip.

        This also cuts the smoothing workload from one `smooth_long_table`
        call per signal x encountertype column (14, each re-scaffolding a
        full zip x age_group calendar) down to ONE covering every geo/signal
        series at once: value and denom are melted to measure rows (measure
        is a partition column, so each series keeps its own bounds), smoothed
        together, and pivoted back wide. The pivot's GROUP BY drives the same
        union-of-keys row set join_smoothed_columns used to produce, so a
        measure trimmed by its own per-series bounds comes back NULL rather
        than gating the other measure's rows.

        Reads long_table_name (raw counts at this point) into a smoothed
        staging table, then swaps it in under the long table's name (the
        long table has no constraints to preserve, so a drop-and-rename is
        enough -- no need to truncate and re-insert every row).
        """
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        partition_cols = ["signal", "geo_type", "geo_value", "age_group", "fill_method"]

        melted_table = f"melted_{long_table_name}"
        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/melt_wide_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": long_table_name,
                "to_table_name": melted_table,
                "id_cols": partition_cols + ["time_value"],
                "value_cols": ["value", "denom"],
            },
            context=context,
        )

        smoothed_table = f"{staging_table_name}__long"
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
                "to_table_name": staging_table_name,
                "id_cols": partition_cols + ["time_value"],
                "measures": ["value", "denom"],
            },
            context=context,
        )
        log_rows(hook, CONST.PIPELINE_ID, staging_table_name, step="summed")

        full_table = f"{CONST.PIPELINE_ID}.{long_table_name}"
        staging_table = f"{CONST.PIPELINE_ID}.{staging_table_name}"
        hook.run(f"DROP TABLE {full_table}; ALTER TABLE {staging_table} RENAME TO {long_table_name};")
        log_rows(hook, CONST.PIPELINE_ID, long_table_name, step="smoothed")

    sum_7d = calculate_7d_sums(config["long_table_name"], config["sum_7d_table_name"])

    (
        config
        >> create_schemas
        >> create_long_table
        >> pull_nickel_from_s3
        >> shrink_load
        >> normalize_nickel
        >> geomapping_county_task
        # >> dp_noise_task
        >> geomapping_other_geos_task
        >> sum_7d
        >> calc_percent_positive
    )

    # Versioning MVP.
    # 1. Compute percent positive + CI bounds from the long table. (done above)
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

    calc_percent_positive >> versioning_tasks["before"]
    # Cleanup must wait for versioning_ingest to complete before dropping the
    # source table (derived_perc_pos_and_std_*), which versioning_ingest reads from.
    versioning_tasks["after"] >> cleanup  # type: ignore[operator]


nickel()

if __name__ == "__main__":
    nickel().test()
