"""Pophive (Github) indicator pipeline."""

import re
from datetime import datetime
from pathlib import Path

import structlog
from airflow.sdk import Asset, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_pophive.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.operators.s3_postgres_operator import S3ToPostgresOperator
from dags.common.pipeline.task_groups.versioning import make_versioning_tasks
from dags.common.pipeline.utils.crosswalk import resolve_crosswalk_table_task
from dags.common.pipeline.utils.datadog_metrics import increment, report_freshness, timed
from dags.common.pipeline.utils.helper_functions import (
    drop_temp_tables_by_pattern,
    get_asset_metadata,
    log_rows,
    make_create_schema_task,
    print_asset_metadata,
    resolve_config_bundle,
    run_sql,
)
from dags.delphi_pophive.utils.flash_tasks import flash_score_pophive_table

logger = structlog.get_logger("pophive_pipeline")


@dag(
    dag_id=CONST.PIPELINE_ID,
    schedule=Asset(CONST.ASSET_NAME),
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[CONST.PIPELINE_ID, GLOBAL_CONST.TAG_REAL_INDICATOR, GLOBAL_CONST.TAG_ASSET_CONSUMER],
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/pophive",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/versioning",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common/geomap",
    ],
    max_active_runs=1000,
)
def pophive():
    @task(inlets=[CONST.ASSET], multiple_outputs=True)
    def resolve_pipeline_config(**context):
        """Extract all metadata from the asset event and compute derived table names."""
        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.ASSET)

        file_ts = re.search(r"(\d{8}T\d{6})", asset_metadata["filename"])
        if file_ts is None:
            raise ValueError(
                "Expected filename to contain a timestamp in the format YYYYMMDDTHHMMSS, but it wasn't present or didn't match the expected format. Check upstream asset events and filename formatting."
            )
        file_ts = file_ts.group(1).lower()

        versioning_config = resolve_config_bundle(
            GLOBAL_CONST.VERSIONING_CONFIG, triggering_asset_events, CONST.ASSET, context
        )
        return {
            **{k: v for k, v in asset_metadata.items() if k not in versioning_config},
            "file_ts": file_ts,
            "load_table_name": f"{CONST.SOURCE_TABLE_PREFIX}_{file_ts}",
            "normalized_table_name": f"pull_data_normalized_{file_ts}",
            "long_table_name": f"{CONST.LONG_TABLE_PREFIX}_{file_ts}",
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

    pull_pophive_from_s3 = S3ToPostgresOperator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_s3",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        postgres_conn_id=GLOBAL_CONST.PG_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=config["filename"],
        postgres_table_name=f"{CONST.PIPELINE_ID}.{config['load_table_name']}",
        mode="drop-create",
        schema_types=CONST.COMMON_SOURCE_COLUMNS,
        trigger_rule="none_failed_min_one_success",
    )

    @task
    def normalize_pophive_table(from_table_name, to_table_name, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        pg_hook.run_template(
            sql=Path(f"{GLOBAL_CONST.BASE_SQL_PATH}/pophive/normalize_pophive_table.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "from_table_name": from_table_name,
                "to_table_name": to_table_name,
                "date_column": CONST.DATE_COLUMN_NAME,
                "signal_schema": CONST.SIGNAL_COLUMNS,
                "columns_to_check": list(CONST.SIGNAL_COLUMNS.keys()),
                "age_groups_mapping": list(CONST.AGE_GROUPS_MAP.items()),
                "key_columns": CONST.NORMALIZED_KEY_COLUMNS,
                "rename_column_mapping": list(CONST.COLUMN_RENAME_MAPPING.items()),
            },
            context=context,
        )
        # pull_pophive_from_s3 is a shared S3ToPostgresOperator we don't
        # modify, so log the raw table's count here, at the start of the next
        # pg_hook task.
        log_rows(pg_hook, CONST.PIPELINE_ID, from_table_name, step="raw_loaded")
        log_rows(pg_hook, CONST.PIPELINE_ID, to_table_name, step="normalized")

    normalize_pophive = normalize_pophive_table(config["load_table_name"], config["normalized_table_name"])

    # f-strings force XComArgs into Jinja template strings, which operators
    # need for params/template_fields that go through Param validation.
    crosswalk_table_name = resolve_crosswalk_table_task(version_id=CONST.CROSSWALK_VERSION)
    geomapping_tasks = pophive_geomapping_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        config["normalized_table_name"],
        config["file_ts"],
        crosswalk_table_name,
    )

    @task
    def report_data_freshness(long_table_name, **context):
        """Report this run's data freshness (lag_days) and row volume to Datadog.

        Runs right after geomapping fills `long_table_name` and before
        `cleanup` can drop it (its name contains `file_ts`, matching cleanup's
        drop pattern) -- at this point the table holds exactly this run's
        rows, not a running total, so MAX(time_value)/COUNT(*) reflect what
        this pull actually landed. That's the "succeeded but stale" catch:
        the DAG can go green while `lag_days` keeps climbing because the
        underlying source stopped updating.
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        latest_date, row_count = pg_hook.get_first(
            f"SELECT MAX({CONST.DATE_COLUMN_NAME}), COUNT(*) FROM {CONST.PIPELINE_ID}.{long_table_name}"
        )
        report_freshness(CONST.PIPELINE_ID, latest_date, row_count or 0)
        increment("pophive.pipeline.completed", CONST.PIPELINE_ID)

    data_freshness = report_data_freshness(config["long_table_name"])

    # Versioning MVP.
    # 1. Create long table of all the data: signal, week_end, geo_value, fill_method, value. (done above)
    # 2. Setup versioning tables and triggers.
    # 3. Load everything from the single table into the versioned table.
    versioning_tasks = make_versioning_tasks(
        GLOBAL_CONST.PG_CONN_ID,
        CONST.PIPELINE_ID,
        schema=CONST.VERSIONING_SCHEMA,
        source_table_name=config["long_table_name"],
        report_ts_nominal=config["source_date"],
        raw_file_name=config["filename"],
        versioning_config=config["versioning_config"],
    )

    cleanup = drop_temp_tables_by_pattern(
        CONST.PIPELINE_ID, GLOBAL_CONST.PG_CONN_ID, config["drop_temp_tables"], config["file_ts"]
    )

    # After versioning, pophive_versioned.main_latest reflects this run's
    # data -- flash reads from there (not the temp long table cleanup drops),
    # so ordering relative to cleanup doesn't matter functionally, but
    # running after versioning and before cleanup keeps it visually grouped
    # with the rest of the run's post-processing.
    flash_scoring = flash_score_pophive_table(crosswalk_table_name)

    (
        config
        >> create_schemas
        >> create_long_table
        >> pull_pophive_from_s3
        >> normalize_pophive
        >> geomapping_tasks
        >> data_freshness
        >> versioning_tasks["before"]
    )
    versioning_tasks["after"] >> flash_scoring >> cleanup


@task(pool="postgres_pool")
def pophive_geomapping_tasks(
    db_conn_id: str,
    table_name_normalized: str,
    file_ts: str,
    crosswalk_table_name: str,
    **context,
):
    """All geomapping for Pophive — nation, state, and HHS — in a single task."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=db_conn_id)

    # This loops over every signal x geo x fill_method combination, so it's
    # comfortably the heaviest task in the pipeline. Timed to Datadog so a
    # slow crosswalk/geomap regression shows up as a trend, not a surprise
    # when max_active_tis_per_dag-style backlogs build up.
    with timed("pophive.geomapping.duration_seconds", CONST.PIPELINE_ID):
        # One staging table reused across all signal/geo/fill iterations: each
        # iteration drop-creates it, then immediately merges it into the long
        # table, so reuse is safe within this sequential task. Avoids per-signal
        # `{signal}__{geo}__{file_ts}` names, which risk Postgres' 63-char
        # identifier truncation as signal names grow.
        staging_table_name = f"geomap_staging_{file_ts}"

        def _merge_to_long_table(signal, geo_type, fill_method, from_table):
            pg_hook.run(f"""
                INSERT INTO {CONST.PIPELINE_ID}.{CONST.LONG_TABLE_PREFIX}_{file_ts} (
                    signal, geo_type, geo_value, age_group, fill_method, time_value, value
                )
                SELECT '{signal}' as signal, '{geo_type}' as geo_type, geo_value, age_group,
                       '{fill_method}' as fill_method, time_value, value
                FROM {CONST.PIPELINE_ID}.{from_table}
                -- This filters out critical NULLs in early versions of the data.
                WHERE age_group IS NOT NULL AND time_value IS NOT NULL;
                TRUNCATE TABLE {CONST.PIPELINE_ID}.{from_table};
            """)

        # Nation is a simple select.
        for signal in CONST.SIGNAL_COLUMNS:
            pg_hook.run(f"""
                DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{staging_table_name};
                CREATE TABLE {CONST.PIPELINE_ID}.{staging_table_name} AS
                SELECT time_value, 'us' as geo_value, age_group, {signal} as value
                FROM {CONST.PIPELINE_ID}.{table_name_normalized} data_table
                WHERE data_table.{signal} IS NOT NULL AND data_table.geography = '00';
            """)
            _merge_to_long_table(signal, "nation", "source", staging_table_name)

        # Save suspicious null-age-group rows before further geomapping. Only happens for
        # the first 9 or drop of data where null age_group seems to reflect censored values.
        sus_table_name = f"null_age_group_table_{file_ts}"
        sus_condition = "age_group IS NULL"
        pg_hook.run(f"""
            DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{sus_table_name};
            DO $$
            BEGIN
                IF (SELECT COUNT(*) FROM {CONST.PIPELINE_ID}.{table_name_normalized} WHERE {sus_condition}) > 0 THEN
                    CREATE TABLE {CONST.PIPELINE_ID}.{sus_table_name} AS
                    SELECT time_value, {",".join(CONST.SIGNAL_COLUMNS)} FROM {CONST.PIPELINE_ID}.{table_name_normalized} WHERE {sus_condition};
                END IF;
            END $$;
        """)
        # Table is only created conditionally (when suspicious rows exist), so
        # check it exists before counting it.
        if pg_hook.get_first(f"SELECT to_regclass('{CONST.PIPELINE_ID}.{sus_table_name}')")[0]:
            log_rows(pg_hook, CONST.PIPELINE_ID, sus_table_name, step="null_age_group")

        # State and HHS require geomapping.
        for signal, sql_type in CONST.SIGNAL_COLUMNS.items():
            rate_like = sql_type == "float"
            run_geomap(
                pg_hook=pg_hook,
                context=context,
                rate_like=rate_like,
                missing_fill_ave=False,
                source=CONST.PIPELINE_ID,
                from_table_name=table_name_normalized,
                to_table_name=staging_table_name,
                from_code="state_num",
                to_code="state",
                data_col=signal,
                group_by_cols=["time_value", "age_group"],
                filter_conditions=f"data_table.{signal} IS NOT NULL AND data_table.geography <> '00'",
                from_geo_col="geography",
                crosswalk_table_name=crosswalk_table_name,
            )
            _merge_to_long_table(signal, "state", "source", staging_table_name)

        for signal, sql_type in CONST.SIGNAL_COLUMNS.items():
            rate_like = sql_type == "float"
            for fill_type in ["zero", "ave"]:
                run_geomap(
                    pg_hook=pg_hook,
                    context=context,
                    rate_like=rate_like,
                    missing_fill_ave=fill_type == "ave",
                    source=CONST.PIPELINE_ID,
                    from_table_name=table_name_normalized,
                    to_table_name=staging_table_name,
                    from_code="state_num",
                    to_code="hhs",
                    data_col=signal,
                    group_by_cols=["time_value", "age_group"],
                    filter_conditions=f"data_table.{signal} IS NOT NULL AND data_table.geography <> '00'",
                    from_geo_col="geography",
                    crosswalk_table_name=crosswalk_table_name,
                )
                _merge_to_long_table(signal, "hhs", fill_type, staging_table_name)

    # staging_table_name is truncated by every _merge_to_long_table call, so
    # per-(geo,signal,fill) counts can't be read from it afterwards. The long
    # table's (geo_type, fill_method) breakdown recovers the same information:
    # one row group per merge.
    long_table_name = f"{CONST.LONG_TABLE_PREFIX}_{file_ts}"
    for geo_type, fill_method, rows in pg_hook.get_records(
        f"SELECT geo_type, fill_method, count(*) FROM {CONST.PIPELINE_ID}.{long_table_name} "
        f"GROUP BY geo_type, fill_method ORDER BY geo_type, fill_method"
    ):
        logger.info("stage rowcount", step="geomapped", geo_type=geo_type, fill_method=fill_method, rows=rows)
    log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step="long_total")


pophive()

if __name__ == "__main__":
    pophive().test()
