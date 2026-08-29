"""A DAG to queue Asset Events for NCHS mortality files in the S3 bucket."""

import logging
from datetime import datetime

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
        (2024-12-16). Assumes schemas and versioning tables already exist (created
        by the asset events that precede this task).

        Expected parquet columns:
            issue      : Date — Friday of the epiweek (publication date);
                         mapped to report_ts_nominal_start.
            time_value : Date — Saturday of the observation week.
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
                "Skipping historical import: start_date %s is on or after HISTORICAL_CUTOFF_DATE %s",
                start_date,
                CONST.HISTORICAL_CUTOFF_DATE,
            )
            return

        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        s3_hook = S3Hook(aws_conn_id=GLOBAL_CONST.AWS_CONN_ID)
        versioned_schema = f"{CONST.PIPELINE_ID}_versioned"

        # Parquet is pre-transformed by tools/nchs_cli.py transform:
        # report_ts_nominal_start, report_ts_nominal_end, signal, geo_type,
        # geo_value, fill_method, time_value, value — all types already correct.
        df = scan_parquet_from_s3(
            s3_hook, GLOBAL_CONST.AWS_S3_BUCKET, CONST.COVIDCAST_HISTORICAL_PARQUET_S3_KEY
        ).collect()
        logger.info("Loaded parquet: %d rows, columns=%s", len(df), df.columns)

        report_ts_actual = pendulum.now(tz="UTC").to_datetime_string()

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

        _VERSIONED_COLUMNS = ", ".join(
            [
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
            ]
        )

        df = df.with_columns(
            [
                pl.lit(pipeline_run_id).alias("pipeline_run_id"),
                pl.lit(report_ts_actual).str.to_datetime("%Y-%m-%d %H:%M:%S").alias("report_ts_actual"),
                pl.lit(False).alias("is_deleted"),
                pl.lit("").alias("comments"),
            ]
        ).select(
            [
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
            ]
        )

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
            logger.info("Historical import complete: pipeline_run_id=%s, rows=%d", pipeline_run_id, len(df))
        finally:
            pg_hook.run(f"DROP TABLE IF EXISTS {staging_table}")

    @task.sensor(poke_interval=60, timeout=24 * 60 * 60, mode="reschedule")
    def wait_for_queue_drain():
        """Wait until all triggered nchs_mortality pipeline runs have finished.

        Polls versioning.run_queue until no entries remain for this pipeline.
        Entries are removed on run completion, so an empty queue means all
        triggered runs are done.
        """
        from airflow.sdk.bases.sensor import PokeReturnValue

        from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        table_exists = pg_hook.get_first("""
            SELECT 1 FROM information_schema.tables
            WHERE table_schema = 'versioning' AND table_name = 'run_queue'
        """)
        if not table_exists:
            return PokeReturnValue(is_done=True)
        pending = pg_hook.get_first(
            """
            SELECT 1 FROM versioning.run_queue
            WHERE dag_id = %s AND source = 'main'
              AND created_at > NOW() - INTERVAL '24 hours'
            LIMIT 1
            """,
            parameters=(CONST.PIPELINE_ID,),
        )
        return PokeReturnValue(is_done=pending is None)

    # Due to luck, the Assets will be generated in the order of the input list,
    # but Airflow doesn't guarantee this. It might change in the future. I don't
    # know a way to future proof this. We'll just have to hope that doesn't
    # happen.
    asset_events = create_asset_events.expand(file_dict=get_files_list())
    asset_events >> wait_for_queue_drain() >> insert_covidcast_historical_data()


nchs_mortality_backfill_dag()
