"""Task group that handles creating and maintaining a versioning schema."""

import math
import os
import sys
import time
from pathlib import Path

import dags.common.utils.constants as CONST
import pendulum
import structlog
from airflow.sdk import Asset, task, task_group
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.utils.helper_functions import get_asset_metadata_value

logger = structlog.get_logger("versioning_task_group")

_SQL_DIR = Path("include/sql/common/versioning")


@task_group
def make_versioning_tasks(
    PG_CONN_ID: str,
    DAG_ID: str,
    column_types: dict[str, str],
    primary_keys: list[str],
    source_table_name: str,
    report_ts_nominal: str,
    raw_file_name: str,
    value_columns: list[str],
    version_table_name: str = "main",
    metadata_keys: list[str] | None = ["signal", "fill_method", "geo_type", "geo_value"],
    # Dmitry: ~1e-08 for double precision on my machine. https://docs.python.org/3/library/sys.html#sys.float_info
    value_tolerance: float = math.sqrt(sys.float_info.epsilon),
    pipeline_run_schema: str = "versioning",
    triggering_asset: Asset | None = None,
):  # pragma: no cover
    """Create versioning tasks for a pipeline.

    If the data is coming from an asset, the parameters `userid`,
    `version_history_comment` and `add_versioning_debug_comments` need to be
    handed through that. Otherwise they are DAG parameters.

    Parameters:
    - PG_CONN_ID: the Airflow connection ID for the Postgres database
    - DAG_ID: the DAG ID, used as the schema name for versioned tables
              (tables land in {DAG_ID}_versioned)
    - column_types: a dictionary of (name, type) pairs for all columns in the
                    source table (both key and value columns)
    - primary_keys: a list of the key columns (non-value columns, e.g. geo_value, time_value)
    - source_table_name: the name of the final staging table before versioning
    - report_ts_nominal: the nominal timestamp for the report
    - raw_file_name: the name of the raw data file (e.g. s3 key), used for auditing
    - value_columns: the value columns in the table; if any differ from the
                     previous version, the entire row is considered changed
    - version_table_name: suffix for the versioned table name and stored procedure,
                  allowing multiple versioned tables per DAG (default: "main")
    - metadata_keys: columns to include in the metadata materialized views;
                     pass None to skip metadata table creation entirely
    - value_tolerance: absolute tolerance for floating point comparisons against
                       the previous version (default: sqrt(machine epsilon))
    - pipeline_run_schema: schema for the shared pipeline_runs metadata table;
                           override in tests to avoid conflicting with local dev
    - triggering_asset: if set, runtime params (userid, comment, debug flag) are
                        read from this asset's metadata instead of DAG params
    """

    all_columns = list(column_types.keys())

    @task(inlets=[triggering_asset])
    def get_version_runtime_params(triggering_asset, **context):
        rel_params = {}
        logger.info("Getting version runtime params", triggering_asset=triggering_asset)
        for param_name in CONST.VERSIONING_DAG_RUN_PARAMS.keys():
            if triggering_asset is not None:
                rel_params[param_name] = get_asset_metadata_value(
                    context["triggering_asset_events"],
                    triggering_asset,
                    param_name,
                )
            else:
                # if we're not pulling from an asset, we're pulling from the
                # global params
                rel_params[param_name] = context["params"][param_name]
        return rel_params

    version_runtime_params = get_version_runtime_params(triggering_asset)

    @task(max_active_tis_per_dag=1)
    def set_versioning_setup(version_table_name, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        pg_hook.run_template(
            sql=Path("include/sql/common/versioning/initialize.sql"),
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
            f"""
            SELECT 1 FROM pg_trigger WHERE tgname = 'after_insert_{DAG_ID}_{version_table_name}';
        """
        )
        logger.info("trigger_exists", trigger_exists=trigger_exists)
        if len(trigger_exists) == 0:
            pg_hook.run_template(
                sql=Path("include/sql/common/versioning/triggers.sql"),
                params={
                    "pipeline_run_schema": pipeline_run_schema,
                    "dag_schema": DAG_ID,
                    "column_types": column_types,
                    "primary_keys": primary_keys,
                    "version_table_name": version_table_name,
                },
                context=context,
            )
        else:
            # ideally this would be an AirflowSkipException, but then `load_into_versioned_table` would also skip, or run regardless of the branch if we change the trigger rule.
            pass

    versioning_triggers = set_versioning_triggers(version_table_name)

    @task(max_active_tis_per_dag=1)
    def load_into_versioned_table_task(
        source_table_name: str,
        report_ts_nominal: str,
        raw_file_name: str,
        version_table_name: str,
        version_runtime_params: dict,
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
            "source_table_name": source_table_name,
            "primary_keys": primary_keys,
            "all_columns": all_columns,
            "column_types": column_types,
            "value_columns": value_columns,
            "value_tolerance": value_tolerance,
            "report_ts_nominal": report_ts_nominal,
            "report_ts_actual": report_ts_actual,
            "raw_file_name": raw_file_name,
            "version_table_name": version_table_name,
            "dag_run_id": context["run_id"],
            "userid": version_runtime_params["userid"],
            "version_history_comment": version_runtime_params["version_history_comment"],
            "add_versioning_debug_comments": version_runtime_params["add_versioning_debug_comments"],
        }

        versioned_table_insert_sql(pg_hook, params, context)

    load_into_versioned_table = load_into_versioned_table_task(
        source_table_name,
        report_ts_nominal,
        raw_file_name,
        version_table_name,
        version_runtime_params,
    )

    @task(max_active_tis_per_dag=1)
    def make_metadata_tables_task(
        version_table_name: str,
        **context,
    ):
        if metadata_keys is None:
            return

        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        pg_hook.run_template(
            sql=Path("include/sql/common/versioning/metadata.sql"),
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

    (
        version_runtime_params
        >> versioning_setup
        >> versioning_triggers
        >> load_into_versioned_table
        >> make_metadata_tables
    )
    return {
        "before": version_runtime_params,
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
                "delete_invalid_rows": _SQL_DIR / "ingest-delete.sql",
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
    except:
        conn.rollback()
    finally:
        conn.close()
