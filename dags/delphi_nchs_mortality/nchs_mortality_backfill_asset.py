"""A DAG to queue Asset Events for NCHS mortality files in the S3 bucket."""

import logging
from datetime import datetime
from pathlib import Path

import pendulum
from airflow.sdk import Metadata, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nchs_mortality.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    apply_backfill_order_flags,
    ensure_dag_params,
    get_s3_all_files_metadata,
    throttle_asset_event,
)
from dags.common.pipeline.task_groups.versioning import build_versioning_indices

_VERSIONING_SQL_DIR = Path("include/sql/common/versioning")

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
)


@dag(
    dag_id=f"{CONST.PIPELINE_ID}_backfill_asset",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    params=DAG_PARAMS,
)
def nchs_mortality_backfill_dag():
    @task
    def get_files_list(**context):
        logger = logging.getLogger("nchs_mortality_backfill_dag.get_files_list")
        logger.info("Starting to get files list for backfill.")

        # First we get a list of dates to backfill using a daily cron schedule
        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")

        # Get all files metadata from S3 for this pipeline
        s3_files = get_s3_all_files_metadata(GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID)

        # Filter down to just the files within the date range
        s3_files = [
            s3_file
            for s3_file in s3_files
            if start_date <= pendulum.from_format(s3_file.source_date, "YYYYMMDD", tz="UTC") <= end_date
        ]

        # Filter out problematic files before any further processing
        s3_files = [f for f in s3_files if f.filename not in CONST.IGNORED_FILES]

        # If all files are requested, just return
        if context["params"]["load_all_files"]:
            result = [s3_file.__dict__ for s3_file in s3_files]
        else:
            # Else, group by source date and pick out the latest file for each date.
            latest_file_by_date = {}
            for s3_file in s3_files:
                source_date = s3_file.source_date
                if source_date not in latest_file_by_date:
                    latest_file_by_date[source_date] = s3_file
                else:
                    existing_file = latest_file_by_date[source_date]
                    if s3_file.delphi_ts > existing_file.delphi_ts:
                        latest_file_by_date[source_date] = s3_file
            result = [s3_file.__dict__ for s3_file in latest_file_by_date.values()]

        result.sort(key=lambda f: f["source_date"])
        apply_backfill_order_flags(result, context)
        return result

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["init_versioning_with_indices"] = False
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],  # Only one dataset/queue for NCHS mortality.
            queue_key=merged_file["filename"],
            report_ts_nominal=pendulum.from_format(file_dict["source_date"], "YYYYMMDD"),
        )
        yield Metadata(CONST.ASSET, extra=merged_file)

    @task
    def insert_covidcast_historical_data(**context):
        """Insert pre-processed covidcast-indicators version history directly into
        nchs_mortality_versioned.main, bypassing normal pipeline processing.

        Runs only when the backfill start_date is before HISTORICAL_CUTOFF_DATE
        (2024-12-16), since that is the earliest date present in the data archive.
        Handles schema and versioning table creation if they do not yet exist.

        Expected parquet columns:
            issue      : int YYYYMMDD — the epiweek (Sun–Sat) publication date;
                         mapped to report_ts_nominal_start.
            time_value : int YYYYMMDD or date — the observation week.
            signal     : text
            geo_type   : text
            geo_value  : text
            value      : float
        """
        import polars as pl
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
        from dags.common.pipeline.utils.s3 import scan_parquet_from_s3

        logger = logging.getLogger("nchs_mortality_backfill_dag.insert_covidcast_historical_data")

        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        cutoff = pendulum.from_format(CONST.HISTORICAL_CUTOFF_DATE, "YYYY-MM-DD")
        if start_date >= cutoff:
            logger.info(
                "Skipping historical import: start_date is on or after HISTORICAL_CUTOFF_DATE",
                start_date=str(start_date),
                cutoff=CONST.HISTORICAL_CUTOFF_DATE,
            )
            return

        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        s3_hook = S3Hook(aws_conn_id=GLOBAL_CONST.AWS_CONN_ID)

        # --- Schema creation (mirrors create_schemas.sql) ---
        pg_hook.run(f"""
            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = '{CONST.PIPELINE_ID}')
                   AND EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = '{CONST.PIPELINE_ID}_versioned')
                   AND EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'versioning')
                THEN RETURN;
                END IF;
                PERFORM pg_advisory_xact_lock(hashtext('delphi_create_schemas'));
                CREATE SCHEMA IF NOT EXISTS {CONST.PIPELINE_ID};
                CREATE SCHEMA IF NOT EXISTS {CONST.PIPELINE_ID}_versioned;
                CREATE SCHEMA IF NOT EXISTS versioning;
            END $$;
        """)

        # --- Versioning table initialization (mirrors versioning_setup_task) ---
        versioned_schema = f"{CONST.PIPELINE_ID}_versioned"
        existing = {
            (row[0], row[1])
            for row in pg_hook.get_records(f"""
                SELECT table_schema, table_name FROM information_schema.tables
                WHERE (table_schema = 'versioning'        AND table_name = 'pipeline_runs')
                   OR (table_schema = '{versioned_schema}' AND table_name = 'main')
                   OR (table_schema = '{versioned_schema}' AND table_name = 'main_audit')
                UNION ALL
                SELECT schemaname, matviewname FROM pg_matviews
                WHERE schemaname = '{versioned_schema}' AND matviewname = 'main_latest'
            """)
        }
        needed = {
            ("versioning", "pipeline_runs"),
            (versioned_schema, "main"),
            (versioned_schema, "main_audit"),
            (versioned_schema, "main_latest"),
        }
        if existing != needed:
            # No PK/FK/indexes during bulk import; built by build_versioning_indices below.
            pg_hook.run_template(
                sql=_VERSIONING_SQL_DIR / "initialize.sql",
                params={
                    "pipeline_run_schema": "versioning",
                    "dag_schema": CONST.PIPELINE_ID,
                    "column_types": CONST.VERSIONING_SCHEMA["column_types"],
                    "primary_keys": CONST.VERSIONING_SCHEMA["primary_keys"],
                    "all_columns": list(CONST.VERSIONING_SCHEMA["column_types"].keys()),
                    "version_table_name": "main",
                    "partition_values": [],
                    "init_versioning_with_indices": False,
                },
                context=context,
            )

        trigger_exists = pg_hook.get_first(
            f"SELECT 1 FROM pg_trigger WHERE tgname = 'after_insert_{CONST.PIPELINE_ID}_main'"
        )
        if not trigger_exists:
            pg_hook.run_template(
                sql=_VERSIONING_SQL_DIR / "triggers.sql",
                params={
                    "pipeline_run_schema": "versioning",
                    "dag_schema": CONST.PIPELINE_ID,
                    "column_types": CONST.VERSIONING_SCHEMA["column_types"],
                    "primary_keys": CONST.VERSIONING_SCHEMA["primary_keys"],
                    "version_table_name": "main",
                },
                context=context,
            )

        # --- Load and transform parquet ---
        df = scan_parquet_from_s3(
            s3_hook, GLOBAL_CONST.AWS_S3_BUCKET, CONST.COVIDCAST_HISTORICAL_PARQUET_S3_KEY
        ).collect()
        logger.info("Loaded parquet", rows=len(df), columns=df.columns)

        # issue is YYYYMMDD int (epiweek Sun date) → Datetime for report_ts_nominal_start.
        issue_expr = pl.col("issue")
        if df.schema["issue"] in (pl.Int32, pl.Int64):
            issue_expr = issue_expr.cast(pl.String).str.to_datetime("%Y%m%d", strict=True)
        elif df.schema["issue"] == pl.Date:
            issue_expr = issue_expr.cast(pl.Datetime)

        # time_value may also be stored as YYYYMMDD int in covidcast format.
        time_expr = pl.col("time_value")
        if df.schema["time_value"] in (pl.Int32, pl.Int64):
            time_expr = time_expr.cast(pl.String).str.to_date("%Y%m%d", strict=True)

        df = (
            df.with_columns([issue_expr.alias("report_ts_nominal_start"), time_expr.alias("time_value")])
            .with_columns(
                # report_ts_nominal_end = next issue for the same series, or NULL for latest.
                pl.col("report_ts_nominal_start")
                .shift(-1)
                .over(
                    ["signal", "geo_type", "geo_value", "time_value"],
                    order_by="report_ts_nominal_start",
                )
                .alias("report_ts_nominal_end")
            )
            .with_columns(pl.lit("source").alias("fill_method"))
        )

        report_ts_actual = pendulum.now(tz="UTC").to_datetime_string()

        # --- Register a single pipeline_runs entry for the entire batch ---
        conn = pg_hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO versioning.pipeline_runs (
                        report_ts_nominal, report_ts_actual, dag_name,
                        version_table_name, dag_run_id, raw_file_name, comments
                    ) VALUES (%s::timestamp, %s::timestamp, %s, %s, %s, %s, %s)
                    RETURNING pipeline_run_id
                    """,
                    (
                        str(df["report_ts_nominal_start"].max()),
                        report_ts_actual,
                        CONST.PIPELINE_ID,
                        "main",
                        context["run_id"],
                        CONST.COVIDCAST_HISTORICAL_PARQUET_S3_KEY,
                        "Historical import from covidcast-indicators version history",
                    ),
                )
                pipeline_run_id = cur.fetchone()[0]
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        df = df.with_columns([
            pl.lit(pipeline_run_id).alias("pipeline_run_id"),
            pl.lit(report_ts_actual).str.to_datetime("%Y-%m-%d %H:%M:%S").alias("report_ts_actual"),
            pl.lit(False).alias("is_deleted"),
            pl.lit("").alias("comments"),
        ]).select([
            "report_ts_nominal_start",
            "report_ts_nominal_end",
            "signal",
            "geo_type",
            "geo_value",
            "fill_method",
            "time_value",
            "value",
            "pipeline_run_id",
            "report_ts_actual",
            "is_deleted",
            "comments",
        ])

        staging_table = f"{CONST.PIPELINE_ID}.covidcast_historical_staging"
        staging_schema_types = {
            "report_ts_nominal_start": "TIMESTAMP",
            "report_ts_nominal_end": "TIMESTAMP",
            **CONST.LONG_TABLE_COLUMN_TYPES,
            "pipeline_run_id": "INT",
            "report_ts_actual": "TIMESTAMP",
            "is_deleted": "BOOLEAN",
            "comments": "TEXT",
        }

        _VERSIONED_COLUMNS = ", ".join([
            "report_ts_nominal_start", "report_ts_nominal_end",
            "signal", "geo_type", "geo_value", "fill_method", "time_value", "value",
            "pipeline_run_id", "report_ts_actual", "is_deleted", "comments",
        ])

        try:
            pg_hook.write_polars_df_to_postgres(
                df=df,
                postgres_table_name=staging_table,
                schema_types=staging_schema_types,
                mode="drop-create",
            )
            pg_hook.run(f"""
                INSERT INTO {versioned_schema}.main ({_VERSIONED_COLUMNS})
                SELECT {_VERSIONED_COLUMNS} FROM {staging_table}
            """)
            logger.info("Historical import complete", pipeline_run_id=pipeline_run_id, rows=len(df))
        finally:
            pg_hook.run(f"DROP TABLE IF EXISTS {staging_table}")

        # Build PK/FK/indexes now that the bulk INSERT is done.
        build_versioning_indices(
            pg_hook,
            dag_schema=CONST.PIPELINE_ID,
            version_table_name="main",
            primary_keys=list(CONST.VERSIONING_SCHEMA["primary_keys"]),
        )

    # Due to luck, the Assets will be generated in the order of the input list,
    # but Airflow doesn't guarantee this. It might change in the future. I don't
    # know a way to future proof this. We'll just have to hope that doesn't
    # happen.
    create_asset_events.expand(file_dict=get_files_list())
    insert_covidcast_historical_data()


nchs_mortality_backfill_dag()
