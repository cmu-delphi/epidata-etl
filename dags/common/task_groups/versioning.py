"""Task group that handles creating and maintaining a versioning schema."""

import math
import sys
from pathlib import Path

import dags.common.utils.constants as CONST
import pendulum
from airflow.sdk import Asset, task, task_group
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.utils.helper_functions import get_asset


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
    sub_source: str = "main",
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
    - column_types: a dictionary of (name, type) pairs (these are the value columns)
    - primary_keys: a list of the key columns (non-value columns, e.g. geo_value, time_value)
    - source_table_name: the name of final long table before versioning
    - report_ts_nominal: the nominal timestamp for the report
    - raw_file_name: the name of the raw data file (e.g. s3 key)
    - value_columns: the value columns in the table; note that for patching
                     purposes, if any of the values are different, we consider
                     the entire row to be different
    - value_tolerance: the tolerance for comparing previous values for the value column
    - pipeline_run_schema: the schema of the pipeline run metadata table
      (separated so tests don't conflict with local dev database)
    """
    all_columns = list(column_types.keys())

    @task(inlets=[triggering_asset])
    def get_version_runtime_params(triggering_asset, **context):
        rel_params = {}
        print(triggering_asset)
        for param_name in CONST.VERSIONING_DAG_RUN_PARAMS.keys():
            if triggering_asset is not None:
                rel_params[param_name] = get_asset(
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
    def set_versioning_setup(sub_source, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        pg_hook.run_template(
            sql=Path("include/sql/common/versioning/initialize.sql"),
            params={
                "pipeline_run_schema": pipeline_run_schema,
                "dag_schema": DAG_ID,
                "column_types": column_types,
                "primary_keys": primary_keys,
                "all_columns": all_columns,
                "sub_source": sub_source,
            },
            context=context,
        )

    versioning_setup = set_versioning_setup(sub_source)

    @task(max_active_tis_per_dag=1)
    def set_versioning_triggers(sub_source, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        # check to see if the triggers are already defined, because CREATE IF NOT EXISTS isn't valid PostgreSQL
        trigger_exists = pg_hook.get_records(
            f"""
            SELECT 1 FROM pg_trigger WHERE tgname = 'after_insert_{DAG_ID}_{sub_source}';
        """
        )
        print(f"trigger_exists {trigger_exists}")
        if len(trigger_exists) == 0:
            pg_hook.run_template(
                sql=Path("include/sql/common/versioning/triggers.sql"),
                params={
                    "pipeline_run_schema": pipeline_run_schema,
                    "dag_schema": DAG_ID,
                    "column_types": column_types,
                    "primary_keys": primary_keys,
                    "sub_source": sub_source,
                },
                context=context,
            )
        else:
            # ideally this would be an AirflowSkipException, but then `load_into_versioned_table` would also skip, or run regardless of the branch if we change the trigger rule.
            pass

    versioning_triggers = set_versioning_triggers(sub_source)

    @task(max_active_tis_per_dag=1)
    def load_into_versioned_table_task(
        source_table_name: str,
        report_ts_nominal: str,
        raw_file_name: str,
        sub_source: str,
        version_runtime_params: dict,
        **context,
    ):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)

        # We get the time here because I need to make sure the insertion order
        # into this table is monotonic in this time index. I suspect the logic
        # might break otherwise.
        report_ts_actual = pendulum.now(tz="UTC").to_datetime_string()

        pg_hook.run_template(
            sql=Path("include/sql/common/versioning/ingest.sql"),
            params={
                "pipeline_run_schema": pipeline_run_schema,
                "dag_schema": DAG_ID,
                "source_table_name": source_table_name,
                "primary_keys": primary_keys,
                "all_columns": all_columns,
                "value_columns": value_columns,
                "value_tolerance": value_tolerance,
                "report_ts_nominal": report_ts_nominal,
                "report_ts_actual": report_ts_actual,
                "raw_file_name": raw_file_name,
                "sub_source": sub_source,
                "userid": version_runtime_params["userid"],
                "version_history_comment": version_runtime_params["version_history_comment"],
                "add_versioning_debug_comments": version_runtime_params["add_versioning_debug_comments"],
            },
            context=context,
        )

    load_into_versioned_table = load_into_versioned_table_task(
        source_table_name,
        report_ts_nominal,
        raw_file_name,
        sub_source,
        version_runtime_params,
    )

    (version_runtime_params >> versioning_setup >> versioning_triggers >> load_into_versioned_table)
    return {
        "before": version_runtime_params,
        "after": load_into_versioned_table,
    }
