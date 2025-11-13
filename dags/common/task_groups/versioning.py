"""Task group that handles creating and maintaining a versioning schema."""

import math
import sys
from pathlib import Path

from airflow.decorators import task, task_group
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.operators.sql_double_template import SQLExecuteQueryDoubleOperator


@task_group
def make_versioning_tasks(
    PG_CONN_ID: str,
    DAG_ID: str,
    column_types: dict[str, str],
    primary_keys: list[str],
    source_table_name: str,
    report_ts_nominal: str,
    report_ts_actual: str,
    raw_file_name: str,
    value_column: str = "val",
    # Dmitry: ~1e-08 for double precision on my machine. https://docs.python.org/3/library/sys.html#sys.float_info
    value_tolerance: float = math.sqrt(sys.float_info.epsilon),
    pipeline_run_schema: str = "versioning",
):
    """Create versioning tasks for a pipeline.

    Parameters:
    - column_types: a dictionary of (name, type) pairs (these are the value columns)
    - primary_keys: a list of the key columns (non-value columns, e.g. geo_value, time_value)
    - source_table_name: the name of final long table before versioning
    - report_ts_nominal: the nominal timestamp for the report
    - report_ts_actual: the actual timestamp for the report
    - raw_file_name: the name of the raw data file (e.g. s3 key)
    - value_column: the value column in the source table (if you need multiple value
      columns, you will need to loop over them in Airflow)
    - value_tolerance: the tolerance for comparing previous values for the value column
    - pipeline_run_schema: the schema of the pipeline run metadata table
      (separated so tests don't conflict with local dev database)
    """
    all_columns = list(column_types.keys())

    # TODO: This didn't seem to make a difference in performance.
    # sort_raw_table = SQLExecuteQueryOperator(
    #     task_id="sort_raw_table",
    #     conn_id=PG_CONN_ID,
    #     sql=f"""CLUSTER {DAG_ID}.{source_table_name} USING {source_table_name}_pkey;""",
    # )
    versioning_setup = SQLExecuteQueryDoubleOperator(
        task_id="versioning_setup",
        conn_id=PG_CONN_ID,
        sql="initialize.sql",
        params={
            "pipeline_run_schema": pipeline_run_schema,
            "dag_schema": DAG_ID,
            "column_types": column_types,
            "primary_keys": primary_keys,
            "all_columns": all_columns,
            "source_table_name": f"{DAG_ID}.{source_table_name}",
        },
    )
    versioning_triggers = SQLExecuteQueryDoubleOperator(
        task_id="versioning_triggers",
        conn_id=PG_CONN_ID,
        sql="triggers.sql",
        params={
            "pipeline_run_schema": pipeline_run_schema,
            "dag_schema": DAG_ID,
            "column_types": column_types,
            "primary_keys": primary_keys,
        },
    )

    @task
    def load_into_versioned_table_task(report_ts_nominal: str, report_ts_actual: str, raw_file_name: str, **context):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        pg_hook.run_template(
            sql=Path("include/sql/common/versioning/ingest.sql"),
            params={
                "pipeline_run_schema": pipeline_run_schema,
                "dag_schema": DAG_ID,
                "source_table_name": source_table_name,
                "primary_keys": primary_keys,
                "all_columns": all_columns,
                "value_column": value_column,
                "value_tolerance": value_tolerance,
                "report_ts_nominal": report_ts_nominal,
                "report_ts_actual": report_ts_actual,
                "raw_file_name": raw_file_name,
            },
            context=context,
        )

    load_into_versioned_table = load_into_versioned_table_task(report_ts_nominal, report_ts_actual, raw_file_name)

    (versioning_setup >> versioning_triggers >> load_into_versioned_table)
    return {
        "before_group": versioning_setup,
        "after_group": load_into_versioned_table,
    }
