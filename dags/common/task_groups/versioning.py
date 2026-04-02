"""Task group that handles creating and maintaining a versioning schema."""

import math
import sys
from pathlib import Path

import dags.common.utils.constants as CONST
import pendulum
import structlog
from airflow.sdk import Asset, task, task_group
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.utils.helper_functions import get_asset_metadata_value

logger = structlog.get_logger("versioning_task_group")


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
    metadata_keys: list[str] | None = ["signal", "fill_method", "geo_type", "geo_value"],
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
        logger.info("trigger_exists", trigger_exists=trigger_exists)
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
            "sub_source": sub_source,
            "userid": version_runtime_params["userid"],
            "version_history_comment": version_runtime_params["version_history_comment"],
            "add_versioning_debug_comments": version_runtime_params["add_versioning_debug_comments"],
        }

        context_plus = context.copy()
        rendered_params = {key: context["ti"].task.render_template(value, context) for key, value in params.items()}
        context_plus["params"] = rendered_params

        versioned_table_insert_sql(pg_hook, context_plus)

    load_into_versioned_table = load_into_versioned_table_task(
        source_table_name,
        report_ts_nominal,
        raw_file_name,
        sub_source,
        version_runtime_params,
    )

    @task(max_active_tis_per_dag=1)
    def make_metadata_tables_task(
        sub_source: str,
        **context,
    ):
        pg_hook = PostgresHookDelphi(postgres_conn_id=PG_CONN_ID)
        # geo_types
        # geo_values
        # fill_method
        # signal_names

        # We get the time here because I need to make sure the insertion order
        # into this table is monotonic in this time index. I suspect the logic
        # might break otherwise.
        report_ts_actual = pendulum.now(tz="UTC").to_datetime_string()

        pg_hook.run_template(
            sql=Path("include/sql/common/versioning/metadata.sql"),
            params={
                "pipeline_run_schema": pipeline_run_schema,
                "dag_schema": DAG_ID,
                "metadata_keys": metadata_keys,
                "sub_source": sub_source,
            },
            context=context,
        )

    make_metadata_tables = make_metadata_tables_task(sub_source)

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


def versioned_table_insert_sql(pg_hook, context_plus):
    """Execute SQL to insert data into the versioned table."""

    # TODO: remove file ../../../include/sql/common/versioning/ingest.sql , but first decide if any its comments not preserved here are worth keeping around
    # TODO: replace templated variables with python variables, and unroll template `for` loops w/ python
    # TODO: replace temp tables with python variables and CTEs
    # TODO: other "low-hanging fruit" and "readability" improvements from https://github.com/cmu-delphi/epidata-etl/issues/542#issuecomment-4014982157
    sql_statements = {
        "define_is_latest": """
            CREATE TEMPORARY TABLE is_latest as (
                SELECT
                    CASE WHEN COALESCE(max(report_ts_nominal), '01/01/1950'::timestamp) <= '{{ params.report_ts_nominal }}'::timestamp
                        THEN 1 ELSE 0 END as is_latest
                FROM
                    {{ params.pipeline_run_schema }}.pipeline_runs
                WHERE
                    dag_name = '{{ params.dag_schema }}'
            );
            """,
        "insert_pipeline_run": """
            INSERT INTO {{ params.pipeline_run_schema }}.pipeline_runs
            (
                report_ts_nominal,
                report_ts_actual,
                dag_name,
                raw_file_name,
                is_patch,
                userid,
                comments
            )
            SELECT
                '{{ params.report_ts_nominal }}',
                '{{ params.report_ts_actual }}',
                '{{ params.dag_schema }}',
                '{{ params.raw_file_name }}',
                CASE WHEN is_latest.is_latest = 0 THEN TRUE ELSE FALSE END,
                '{{ params.userid }}',
                '{{ params.version_history_comment }}'
            FROM is_latest;
            """,
        "define_current_pipeline": """
            CREATE TEMPORARY TABLE current_pipeline as (
                SELECT
                    pipeline_run_id as id,
                    report_ts_actual as ts
                FROM
                    {{ params.pipeline_run_schema }}.pipeline_runs
                WHERE
                    dag_name = '{{ params.dag_schema }}' AND
                    report_ts_actual = '{{ params.report_ts_actual }}'
                ORDER BY pipeline_run_id DESC
                LIMIT 1
            );
            """,
        "define_next_pipeline": """
            CREATE TEMPORARY TABLE next_pipeline as (
                SELECT
                    pipeline_run_id as id,
                    report_ts_nominal as ts
                FROM
                    {{ params.pipeline_run_schema }}.pipeline_runs
                WHERE
                    dag_name = '{{ params.dag_schema }}' AND
                    report_ts_nominal > '{{ params.report_ts_nominal }}'
                ORDER BY report_ts_nominal ASC, report_ts_actual DESC
                LIMIT 1
            );
            """,
        "define_previous_version": """
            CREATE TEMPORARY TABLE previous_version AS ((
            (
                -- PATCHING BRANCH
                -- This is just a performant way find the previous version per key (note the report_ts_nominal_start DESC in the
                -- ORDER BY).
                SELECT DISTINCT ON (
                    {% for key in params.primary_keys -%}
                        main.{{ key }} {{ "" if loop.last else ", " }}
                    {% endfor -%}
                )
                *
                FROM
                    {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS main
                CROSS JOIN is_latest
                WHERE
                    is_latest.is_latest = 0 AND
                    main.report_ts_nominal_start <= '{{ params.report_ts_nominal }}'
                -- TODO: Do we still need this?
                ORDER BY
                    {% for key in params.primary_keys -%}
                        main.{{ key }},
                    {% endfor -%}
                    main.report_ts_nominal_start DESC
            )
            -- LATEST DATA BRANCH
            UNION
            SELECT
                *
            FROM
                {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS main
            CROSS JOIN is_latest
            WHERE
                is_latest.is_latest = 1
                AND main.report_ts_nominal_end IS NULL
                AND main.report_ts_nominal_start <= '{{ params.report_ts_nominal }}'
            ));
            """,
        "define_enriched_raw_table": """
            CREATE TEMPORARY TABLE enriched_raw_table AS (
                SELECT
                    {% for key in params.all_columns -%}
                        r.{{ key }},
                    {% endfor -%}
                    '{{ params.report_ts_nominal }}'::timestamp as t2,
                    next_pipeline.ts as t2p,
                    pv.report_ts_nominal_start as t1,
                    pv.report_ts_nominal_end as t3,
                    {% for value_col in params.value_columns -%}
                        pv.{{ value_col }} as previous_{{ value_col }},
                    {% endfor -%}
                    ''::text as case_type,
                    current_pipeline.id as pipeline_run_id,
                    current_pipeline.ts as current_report_ts_actual,
                    next_pipeline.ts as next_report_ts_actual
                FROM
                    {{ params.dag_schema }}.{{ params.source_table_name }} as r
                    LEFT JOIN current_pipeline ON TRUE
                    LEFT JOIN next_pipeline ON TRUE
                    LEFT JOIN previous_version pv ON
                        {% for key in params.primary_keys -%}
                            pv.{{ key }} = r.{{ key }} AND
                        {% endfor -%}
                        TRUE
                WHERE
                    -- This is a simple comparison to see if the value has changed. It's
                    -- useful for debugging, however, since many of these values are
                    -- floating points, we want to be careful about precision issues, so
                    -- long-term a tolerance comparison is better.
                    -- {% for value_col in params.value_columns -%}
                    --     pv.{{ value_col }} IS DISTINCT FROM r.{{ value_col }} OR
                    -- {% endfor -%}
                    -- FALSE

                    -- This is the tolerance comparison.
                    {% for value_col in params.value_columns -%}
                    {% if params.column_types[value_col].upper() != "TEXT" -%}
                        ((pv.{{ value_col }} IS NULL AND r.{{ value_col }} IS NOT NULL) OR
                        (r.{{ value_col }} IS NULL AND pv.{{ value_col }} IS NOT NULL) OR
                        ABS(pv.{{ value_col }} - r.{{ value_col}}) > {{ params.value_tolerance }}) OR
                    {% endif -%}
                    {% endfor -%}
                    FALSE
                ORDER BY
                    {% for key in params.primary_keys -%}
                        r.{{ key }} {{ "" if loop.last else ", " }}
                    {% endfor -%}
            );
            """,
        "update_case_type_assignments": """
            UPDATE enriched_raw_table SET case_type = CASE
                -- No overlap exists.
                -- [NULL, NULL) -> [t2, t2p)
                WHEN t1 IS NULL THEN 'new_key'

                -- Overlap exists, but no closing time (changing a latest value).
                WHEN t1 IS NOT NULL AND t3 IS NULL THEN
                    CASE
                        -- [t1, NULL) -> [t1, NULL)
                        WHEN t1 = t2 AND t2p IS NULL THEN 'update_exact_match'
                        -- [t1, NULL) -> [t1, t2p), [t2p, NULL)
                        WHEN t1 = t2 AND t2p IS NOT NULL THEN 'split_right'
                        -- [t1, NULL) -> [t1, t2), [t2, NULL)
                        WHEN t1 < t2 AND t2p IS NULL THEN 'split_left'
                        -- [t1, NULL) -> [t1, t2), [t2, t2p), [t2p, NULL)
                        WHEN t1 < t2 AND t2p IS NOT NULL THEN 'split_middle'
                    END

                -- Overlap exists and has a closing time (patching a value).
                WHEN t1 IS NOT NULL AND t3 IS NOT NULL THEN
                    CASE
                        -- [t1, t3) -> [t1, t3)
                        WHEN t1 = t2 AND (t2p IS NULL OR t3 <= t2p) THEN 'update_exact_match'
                        -- [t1, t3) -> [t1, t2p), [t2p, t3)
                        WHEN t1 = t2 AND t2p < t3 THEN 'split_right'
                        -- [t1, t3) -> [t1, t2), [t2, t3)
                        WHEN t1 < t2 AND (t2p IS NULL OR t3 <= t2p) THEN 'split_left'
                        -- [t1, t3) -> [t1, t2), [t2, t2p), [t2p, t3)
                        WHEN t1 < t2 AND t2p < t3 THEN 'split_middle'
                    END
            END;
            """,
        "update_existing_rows": """
            -- Update existing rows.
            WITH rows_to_update AS (
                SELECT *
                FROM enriched_raw_table
                WHERE case_type != 'new_key'
            )
            UPDATE {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS main
            SET
                -- We choose to always shrink the existing range.
                report_ts_nominal_end = CASE
                    WHEN r.case_type = 'update_exact_match' THEN r.t3
                    WHEN r.case_type = 'split_right' THEN r.t2p
                    WHEN r.case_type IN ('split_middle', 'split_left') THEN r.t2
                    WHEN r.case_type = 'new_key' THEN NULL
                END,
                {% for value_col in params.value_columns -%}
                    {{ value_col }} = CASE
                        -- Update to new value only when t1 matches t2.
                        WHEN r.case_type IN ('update_exact_match', 'split_right') THEN r.{{ value_col }}
                        -- All other cases, use the previous value.
                        ELSE r.previous_{{ value_col }}
                    END,
                {% endfor -%}
                pipeline_run_id = r.pipeline_run_id,
                report_ts_actual = r.current_report_ts_actual,
                comments =
                    {% if params.add_versioning_debug_comments -%}
                    main.comments || ' Updated (' || r.case_type || '): ' || CAST(r.pipeline_run_id AS TEXT)
                    {% else -%}
                    main.comments
                    {% endif -%}
            FROM rows_to_update AS r
            WHERE
                {% for key in params.primary_keys -%}
                    main.{{ key }} = r.{{ key }} AND
                {% endfor -%}
                -- Note that it is crucial that it is crucial for the timestamps to have
                -- been rounded to appropriate resolution here. E.g. if the DAG is daily,
                -- these both should be the start of the day.
                main.report_ts_nominal_start = r.t1;
            """,
        "insert_new_rows": """
            -- Insert new rows.
            WITH rows_to_insert AS (
                -- These cases insert a row with the new value.
                -- new_key, split_left, split_middle (middle)
                SELECT
                    t2 as report_ts_nominal_start,
                    t2p as report_ts_nominal_end,
                    {% for key in params.primary_keys -%}
                        {{ key }},
                    {% endfor -%}
                    {% for value_col in params.value_columns -%}
                        {{ value_col }},
                    {% endfor -%}
                    pipeline_run_id,
                    FALSE as is_deleted,
                    current_report_ts_actual as report_ts_actual,
                    {% if params.add_versioning_debug_comments -%}
                    'Inserted (' || case_type || '): ' || pipeline_run_id as comments
                    {% else -%}
                    '' as comments
                    {% endif -%}
                FROM enriched_raw_table
                WHERE case_type IN ('new_key', 'split_left', 'split_middle')
                UNION ALL
                -- These cases insert a row with the previous value.
                -- split_right, split_middle (right)
                SELECT
                    t2p as report_ts_nominal_start,
                    t3 as report_ts_nominal_end,
                    {% for key in params.primary_keys -%}
                        {{ key }},
                    {% endfor -%}
                    {% for value_col in params.value_columns -%}
                        previous_{{ value_col }},
                    {% endfor -%}
                    pipeline_run_id,
                    FALSE as is_deleted,
                    current_report_ts_actual as report_ts_actual,
                    {% if params.add_versioning_debug_comments -%}
                    'Inserted (' || case_type || '): ' || pipeline_run_id as comments
                    {% else -%}
                    '' as comments
                    {% endif -%}
                FROM enriched_raw_table
                WHERE case_type IN ('split_right', 'split_middle')
            )
            INSERT INTO {{ params.dag_schema }}_versioned.{{ params.sub_source }}
            (
                report_ts_nominal_start,
                report_ts_nominal_end,
                {% for key in params.all_columns -%}
                    {{ key }},
                {% endfor -%}
                pipeline_run_id,
                is_deleted,
                report_ts_actual,
                comments
            )
            SELECT
                report_ts_nominal_start,
                report_ts_nominal_end,
                {% for key in params.all_columns -%}
                    {{ key }},
                {% endfor -%}
                pipeline_run_id,
                is_deleted,
                report_ts_actual,
                comments
            FROM rows_to_insert;
            """,
        "delete_invalid_rows": """
            -- Delete rows that were present in the previous version but are missing from
            -- the raw data.
            WITH delete_me AS (
                SELECT
                {% for key in params.primary_keys -%}
                    v.{{ key }},
                {% endfor -%}
                v.report_ts_nominal_start
                FROM {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS v
                    -- TODO: This should probably be `previous_version` instead of scanning
                    -- the massive history table again.
                    -- Join to raw data and verify a difference.
                    LEFT OUTER JOIN {{ params.dag_schema }}.{{ params.source_table_name }} AS r ON
                    {% for key in params.primary_keys -%}
                        r.{{ key }} = v.{{ key }} AND
                    {% endfor -%}
                    v.report_ts_nominal_start = '{{ params.report_ts_nominal }}'
                CROSS JOIN current_pipeline
                CROSS JOIN is_latest
                WHERE
                -- row present in old version is missing from raw data
                {% for value_col in params.value_columns -%}
                    r.{{ value_col }} IS NULL AND
                {% endfor -%}
                -- only delete things in the version that we're patching
                v.report_ts_nominal_start = '{{ params.report_ts_nominal }}' AND
                -- only delete things which were last updated in a previous version. In other words, weren't present in this patch
                v.pipeline_run_id < current_pipeline.id AND
                -- only delete if we're not on latest data
                is_latest.is_latest = 0
            )
            UPDATE {{ params.dag_schema }}_versioned.{{ params.sub_source }} AS main
            SET
                pipeline_run_id = current_pipeline.id,
                is_deleted = TRUE
            FROM
                delete_me CROSS JOIN current_pipeline
            WHERE
                {% for key in params.primary_keys -%}
                    main.{{ key }} = delete_me.{{ key }} AND
                {% endfor -%}
                main.report_ts_nominal_start = delete_me.report_ts_nominal_start
            ;
            """,
    }

    import time

    from airflow.utils.helpers import render_template
    from jinja2 import Template

    rendered_statements = {}
    for name, stmt in sql_statements.items():
        jinja_template = Template(stmt)
        rendered_sql = render_template(jinja_template, context_plus, native=True)
        rendered_statements[name] = rendered_sql

    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cursor:
            for name, sql in rendered_statements.items():
                logger.info("Executing SQL", name=name, sql=sql)
                start_time = time.time()
                cursor.execute(sql)
                end_time = time.time()
                logger.info("SQL completed", name=name, duration=end_time - start_time, rowcount=cursor.rowcount)
        conn.commit()
    finally:
        conn.close()
