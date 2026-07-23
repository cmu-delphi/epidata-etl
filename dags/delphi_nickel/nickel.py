"""indicator pipeline for nickel"""

from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import Asset, dag, task

import dags.delphi_nickel.utils.constants as CONST
from dags.common.core import constants as GLOBAL_CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.acq_operator import AcquisitionOperator
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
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
    dagrun_timeout=timedelta(minutes=240),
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
            "primary_keys": CONST.LONG_TABLE_PRIMARY_KEYS,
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

    normalize_nickel = normalize_nickel_table(config["load_table_name"], config["normalized_table_name"])

    # Each of the 14 signal x encountertype columns is smoothed independently
    # (rather than melted to long rows) because they can have genuinely
    # different real-data ranges, and the numerator/denominator pairing used
    # by nickel_geomapping below needs the result row-aligned anyway.
    # smooth_long_table takes arbitrary partition_cols natively, so unlike the
    # old calculate_parallel_seven_day_sum.sql (geo_value + time_value only)
    # there's no need to smush state/zip/age_group into one geo_value column
    # first, or split it back apart after.
    @task
    def calculate_7d_sums(from_table, to_table, **context):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        partition_cols = list(CONST.RAW_LOCATION_COLUMNS.keys()) + ["age_group"]
        smoothed_tables = {}
        for signal_col in CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS:
            smoothed_table = f"{to_table}__{signal_col}"
            hook.run_template(
                sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/smooth_long_table.sql"),
                params={
                    "source": CONST.PIPELINE_ID,
                    "from_table_name": from_table,
                    "to_table_name": smoothed_table,
                    "partition_cols": partition_cols,
                    "value_col": signal_col,
                    "agg": "sum",
                    "window_periods": 7,
                    "min_required": 5,
                },
                context=context,
            )
            smoothed_tables[signal_col] = smoothed_table

        hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/common/join_smoothed_columns.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "to_table_name": to_table,
                "key_cols": partition_cols + ["time_value"],
                "tables": smoothed_tables,
            },
            context=context,
        )

    sum_7d = calculate_7d_sums(config["normalized_table_name"], config["sum_7d_table_name"])

    # Calculate percent positive and standard errors from raw counts.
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

    geomapping_county_task = nickel_geomapping_county(
        from_table_name=config["sum_7d_table_name"],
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

    # TODO: Consider dropping AcquisitionOperator - pretty sure we don't want to
    # keep supporting legacy API for new signals.
    # the final step that loads data into the API; all signal processing tasks should ultimately chain to this:
    acquisition_task = AcquisitionOperator(
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        ssh_conn_id="acquisition_ssh_default",
        cronicle_conn_id="cronicle_default",
        time_type=CONST.TIMETYPE,
        issue_date=config["source_date"],
        load_table=config["perc_pos_std_table_name"],
        # TODO: This seems unnecessary and isn't supported anyway.
        # val_cols={"val": "value", "se": "se"},
    )

    (
        config
        >> create_schemas
        >> create_long_table
        >> pull_nickel_from_s3
        >> normalize_nickel
        >> sum_7d
        >> geomapping_county_task
        # >> dp_noise_task
        >> geomapping_other_geos_task
        >> calc_percent_positive
    )

    # Versioning MVP.
    # 1. Compute percent positive + se from the long table. (done above)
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
    calc_percent_positive >> acquisition_task
    acquisition_task >> cleanup
    # Cleanup must wait for versioning_ingest to complete before dropping the
    # source table (derived_perc_pos_and_std_*), which versioning_ingest reads from.
    versioning_tasks["after"] >> cleanup  # type: ignore[operator]


nickel()

if __name__ == "__main__":
    nickel().test()
