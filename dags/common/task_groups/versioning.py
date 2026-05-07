"""Task group that handles creating and maintaining a versioning schema."""

import math
import os
import sys
import time
from pathlib import Path

import pendulum
import structlog
from airflow.sdk import task, task_group
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.task.trigger_rule import TriggerRule
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.utils.helper_functions import STALE_QUEUE_ENTRY_HOURS

logger = structlog.get_logger("versioning_task_group")

_SQL_DIR = Path("include/sql/common/versioning")


@task_group
def make_versioning_tasks(
    PG_CONN_ID: str,
    DAG_ID: str,
    schema: dict,
    source_table_name: str,
    report_ts_nominal: str,
    raw_file_name: str,
    versioning_config: dict,
    version_table_name: str = "main",
    # Dmitry: ~1e-08 for double precision on my machine. https://docs.python.org/3/library/sys.html#sys.float_info
    value_tolerance: float = math.sqrt(sys.float_info.epsilon),
    pipeline_run_schema: str = "versioning",
):  # pragma: no cover
    """Create versioning tasks for a pipeline.

    Parameters:
    - PG_CONN_ID: the Airflow connection ID for the Postgres database
    - DAG_ID: the DAG ID, used as the schema name for versioned tables
              (tables land in {DAG_ID}_versioned)
    - schema: dict describing the source table layout. Keys:
        - column_types: {col: type} for all columns (key + value)
        - primary_keys: list of key columns (e.g. geo_value, time_value)
        - value_columns: list of value columns; any diff → row-change
        - metadata_keys: columns for metadata materialized views; None to skip
    - source_table_name: the name of the final staging table before versioning
    - report_ts_nominal: the nominal timestamp for the report
    - raw_file_name: the name of the raw data file (e.g. s3 key), used for auditing
    - versioning_config: resolved control-param dict (see GLOBAL_CONST.VERSIONING_CONFIG)
      built by `resolve_config_bundle` in `resolve_pipeline_config`.
    - version_table_name: suffix for the versioned table name and stored procedure,
                  allowing multiple versioned tables per DAG (default: "main")
    - value_tolerance: absolute tolerance for floating point comparisons against
                       the previous version (default: sqrt(machine epsilon))
    - pipeline_run_schema: schema for the shared pipeline_runs metadata table;
                           override in tests to avoid conflicting with local dev
    """

    column_types = schema["column_types"]
    primary_keys = schema["primary_keys"]
    value_columns = schema["value_columns"]
    metadata_keys = schema.get("metadata_keys")
    all_columns = list(column_types.keys())

    @task.sensor(poke_interval=10, timeout=24 * 60 * 60, mode="poke")
    def wait_for_queue_ordering(report_ts_nominal, version_table_name):
        """Pipeline-side dequeue check (consumer).

        Regular runs do not use this (queue is empty, so they pass through
        immediately); backfill DAGs use this queue by default (unless
        queue_throttle_assets=False).

        The mode=poke is because the poke_interval is fast enough to where
        mode=reschedule's overhead makes a big difference and causes a lot of
        unnecessary work for the scheduler. In practice, the used worker slot is
        not a big deal.

        Polls until no earlier-nominal-timestamp entry for this DAG + source
        exists in run_queue, ensuring FIFO ordering when multiple backfill runs
        are in-flight. The asset-side producer (throttle_asset_event) enqueues
        and waits for capacity; this sensor waits for earlier runs to clear
        before versioning begins, then dequeues on completion.
        """
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        pg_hook.run(
            f"""CREATE SCHEMA IF NOT EXISTS {pipeline_run_schema};
            CREATE TABLE IF NOT EXISTS {pipeline_run_schema}.run_queue (
              dag_id TEXT NOT NULL,
              source TEXT NOT NULL,
              queue_key TEXT NOT NULL,
              report_ts_nominal TIMESTAMP NOT NULL,
              created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              PRIMARY KEY (dag_id, source, queue_key)
            );"""
        )
        blocking = pg_hook.get_first(
            f"""SELECT 1 FROM {pipeline_run_schema}.run_queue
            WHERE dag_id = %s AND source = %s
              AND report_ts_nominal < %s::timestamp
              AND created_at > NOW() - INTERVAL '{STALE_QUEUE_ENTRY_HOURS} hours'
            LIMIT 1""",
            parameters=(DAG_ID, version_table_name, str(report_ts_nominal)),
        )
        return PokeReturnValue(is_done=blocking is None)

    _wait_for_earlier_runs = wait_for_queue_ordering(report_ts_nominal, version_table_name)

    @task(max_active_tis_per_dag=1)
    def set_versioning_setup(version_table_name, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)

        # Avoid running DDL when tables already exist. CREATE TABLE IF NOT EXISTS
        # takes AccessExclusiveLock unconditionally, and concurrent calls from
        # different DAG runs deadlock on the lock upgrade against concurrent INSERTs.
        versioned_schema = f"{DAG_ID}_versioned"
        existing = {
            (row[0], row[1])
            for row in pg_hook.get_records(
                f"""
                SELECT table_schema, table_name FROM information_schema.tables
                WHERE (table_schema = '{pipeline_run_schema}' AND table_name = 'pipeline_runs')
                   OR (table_schema = '{versioned_schema}' AND table_name = '{version_table_name}')
                   OR (table_schema = '{versioned_schema}' AND table_name = '{version_table_name}_audit')
                """
            )
        }
        needed = {
            (pipeline_run_schema, "pipeline_runs"),
            (versioned_schema, version_table_name),
            (versioned_schema, f"{version_table_name}_audit"),
        }
        if existing == needed:
            logger.info(
                "Versioning tables already exist, skipping setup",
                dag_schema=DAG_ID,
                version_table_name=version_table_name,
            )
            return

        pg_hook.run_template(
            sql=_SQL_DIR / "initialize.sql",
            params={
                "pipeline_run_schema": pipeline_run_schema,
                "dag_schema": DAG_ID,
                "column_types": column_types,
                "primary_keys": primary_keys,
                "all_columns": all_columns,
                "version_table_name": version_table_name,
            },
            context=context,
        )

    versioning_setup = set_versioning_setup(version_table_name)

    @task(max_active_tis_per_dag=1)
    def set_versioning_triggers(version_table_name, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        # check to see if the triggers are already defined, because CREATE IF NOT EXISTS isn't valid PostgreSQL
        trigger_exists = pg_hook.get_records(
            f"SELECT 1 FROM pg_trigger WHERE tgname = 'after_insert_{DAG_ID}_{version_table_name}';"
        )
        logger.info("trigger_exists", trigger_exists=trigger_exists)
        if len(trigger_exists) == 0:
            pg_hook.run_template(
                sql=_SQL_DIR / "triggers.sql",
                params={
                    "pipeline_run_schema": pipeline_run_schema,
                    "dag_schema": DAG_ID,
                    "column_types": column_types,
                    "primary_keys": primary_keys,
                    "version_table_name": version_table_name,
                },
                context=context,
            )

    versioning_triggers = set_versioning_triggers(version_table_name)

    @task(max_active_tis_per_dag=1)
    def load_into_versioned_table_task(
        source_table_name: str,
        report_ts_nominal: str,
        raw_file_name: str,
        version_table_name: str,
        versioning_config: dict,
        **context,
    ):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)

        # We get the time here because I need to make sure the insertion order
        # into this table is monotonic in this time index. I suspect the logic
        # might break otherwise.
        report_ts_actual = pendulum.now(tz="UTC").to_datetime_string()

        params = {
            "pipeline_run_schema": pipeline_run_schema,
            "dag_schema": DAG_ID,
            "dag_run_id": context["run_id"],
            "raw_file_name": raw_file_name,
            "source_table_name": source_table_name,
            "version_table_name": version_table_name,
            "report_ts_nominal": report_ts_nominal,
            "report_ts_actual": report_ts_actual,
            "primary_keys": primary_keys,
            "all_columns": all_columns,
            "column_types": column_types,
            "value_columns": value_columns,
            "value_tolerance": value_tolerance,
            **versioning_config,
        }

        versioned_table_insert_sql(pg_hook, params, context)

    load_into_versioned_table = load_into_versioned_table_task(
        source_table_name,
        report_ts_nominal,
        raw_file_name,
        version_table_name,
        versioning_config,
    )

    @task(max_active_tis_per_dag=1)
    def make_metadata_tables_task(version_table_name: str, **context):
        if metadata_keys is None:
            return
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        pg_hook.run_template(
            sql=_SQL_DIR / "metadata.sql",
            params={
                "pipeline_run_schema": pipeline_run_schema,
                "dag_schema": DAG_ID,
                "primary_keys": primary_keys,
                "metadata_keys": metadata_keys,
                "version_table_name": version_table_name,
            },
            context=context,
        )

    make_metadata_tables = make_metadata_tables_task(version_table_name)

    # TriggerRule.ALL_DONE ensures this runs even if upstream tasks fail. This
    # NONE_FAILED_MIN_ONE_SUCCESS ensures this only fires if at least one
    # upstream actually ran (not all skipped). This prevents the skipped
    # branch in claims (inpatient vs outpatient) from prematurely dequeueing.
    # If the active branch fails, the stale entry timeout handles cleanup.
    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def dequeue_run(raw_file_name, version_table_name, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        pg_hook.run_template(
            f"DELETE FROM {pipeline_run_schema}.run_queue WHERE dag_id = '{DAG_ID}' AND source = '{version_table_name}' AND queue_key = '{raw_file_name}'",
            params={},
            context=context,
        )

    _dequeue = dequeue_run(raw_file_name, version_table_name)

    (
        _wait_for_earlier_runs
        >> versioning_setup
        >> versioning_triggers
        >> load_into_versioned_table
        >> make_metadata_tables
        >> _dequeue
    )
    return {
        "before": versioning_setup,
        "after": load_into_versioned_table,
    }


def versioned_table_insert_sql(pg_hook, params, context):
    """Run the versioning ingest pipeline, timing each SQL step.

    Executes ingest-setup, ingest-previous-version, ingest-enrich, ingest-update,
    ingest-insert, and optionally ingest-delete in sequence within a single
    transaction. Each SQL file is a Jinja template rendered via
    PostgresHookDelphi.render_sql.
    """

    report_ts_nominal = str(params["report_ts_nominal"])

    def _render(sql_file, extra_params=None):
        p = params | extra_params if extra_params else params
        return PostgresHookDelphi.render_sql(sql_file, p, context)

    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cursor:
            step_file_mapping = {
                "define_previous_version": _SQL_DIR / "ingest-previous-version.sql",
                "define_enriched_raw_table": _SQL_DIR / "ingest-enrich.sql",
                "update_existing_rows": _SQL_DIR / "ingest-update.sql",
                "insert_new_rows": _SQL_DIR / "ingest-insert.sql",
                # TODO: Do not run delete - it is slow and its logic is
                # untested. In practice, if we're running sequential backfills,
                # we shouldn't need it anyway.
                # "delete_invalid_rows": _SQL_DIR / "ingest-delete.sql",
            }

            def _timed(name, sql, fetch_one=False, profile_mode=False):
                t = time.perf_counter()
                if not profile_mode:
                    logger.info("Executing SQL", name=name, sql=sql)
                cursor.execute(sql)
                result = cursor.fetchone() if fetch_one else None
                rowcount = cursor.rowcount
                duration_ms = (time.perf_counter() - t) * 1000
                logger.info(
                    "SQL completed",
                    name=name,
                    duration_ms=duration_ms,
                    rowcount=rowcount,
                    report_ts_nominal=report_ts_nominal,
                )
                return result

            profile_mode = os.environ.get("VERSIONING_PROFILE_MODE", "False").lower() == "true"

            is_latest, current_pipeline_id, current_pipeline_ts, next_pipeline_ts = _timed(
                "define_is_latest",
                _render(_SQL_DIR / "ingest-setup.sql"),
                fetch_one=True,
                profile_mode=profile_mode,
            )

            merge_extra = {
                "is_latest": is_latest,
                "current_pipeline_id": current_pipeline_id,
                "current_pipeline_ts": str(current_pipeline_ts),
                "next_pipeline_ts": str(next_pipeline_ts) if next_pipeline_ts is not None else None,
            }

            for step, file_name in step_file_mapping.items():
                _timed(step, _render(file_name, extra_params=merge_extra), profile_mode=profile_mode)

        conn.commit()
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        conn.close()
