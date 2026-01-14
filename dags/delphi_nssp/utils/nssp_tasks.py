"""tasks for delphi_nssp"""

from copy import deepcopy
from pathlib import Path

from airflow.sdk import task

import dags.delphi_nssp.utils.constants as CONST
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi


def _get_table_columns(table_name: str, table_schema: str) -> list[str]:
    """Get the list of column names for a given table.

    Useful when raw files have inconsistent columns.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
    column_tuples = pg_hook.get_records(f"""
    SELECT column_name FROM information_schema.columns
    WHERE table_name = '{table_name}' AND
          table_schema = '{table_schema}'
    """)
    return [column[0] for column in column_tuples]


@task
def create_long_table(sql: str, params: dict, **context):
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
    pg_hook.run_template(sql=sql, params=params, context=context)


@task
def normalize_nssp_table(source_date_str, load_table_prefix, table_name_normalized, **context):
    """Create a normalized table from the raw one. Note that this WILL always destroy the later table."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
    from_table_name = f"{load_table_prefix}_{source_date_str}"
    # We need to know which columns are actually present in this raw table.
    present_columns = _get_table_columns(from_table_name, CONST.PIPELINE_ID)
    rename_mapping = deepcopy(CONST.SIGNALS_MAP)
    # Also rename week_end to time_value.
    rename_mapping[CONST.DATE_COLUMN_NAME] = "time_value"
    pg_hook.run_template(
        sql=Path("include/sql/nssp/normalize_nssp_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": from_table_name,
            "to_table_name": table_name_normalized,
            # This column might be buildnumber or BuildNumber depending on
            # source, but SQL is case-insensitive for identifiers (and defaults
            # to lower case).
            "includes_buildnumber": "buildnumber" in present_columns,
            "raw_value_columns": [col_name for col_name in CONST.RAW_VALUE_COLUMNS if col_name in present_columns],
            # the non-string columns need to be converted from strings during normalization
            "convert_columns": [
                (col_name, col_type)
                for col_name, col_type in CONST.ALL_COLUMNS.items()
                if (col_name in present_columns and col_type != "text")
            ],
            # string columns remain the same
            "text_columns": [
                col_name
                for col_name, col_type in CONST.ALL_COLUMNS.items()
                if (col_name in present_columns and col_type == "text")
            ],
            "rename_column_mapping": [
                (old_col_name, new_col_name)
                for old_col_name, new_col_name in rename_mapping.items()
                if old_col_name in present_columns
            ],
        },
        context=context,
    )
    # go no further if there are rows that are partially missing data
    new_columns = [CONST.SIGNALS_MAP[old_col] for old_col in present_columns if old_col in CONST.SIGNALS_MAP.keys()]
    return new_columns


@task(pool="geomap_pool", map_index_template="{{ geo_res }}   {{ signal }}   {{ fill_type }}")
def merge_into_long_table(signal, geo_res, fill_type, load_table_prefix, source_date_str, **context):
    if geo_res == "state" and fill_type == "ave":
        # this is a duplicate of the other data and we shouldn't include it
        return
    elif geo_res in CONST.EXTRACT_ONLY_GEOS:
        insert_fill_type = "source"
        short_fill = ""
    elif geo_res == "state":
        insert_fill_type = "source"
        short_fill = "_fz"
    else:
        insert_fill_type = fill_type
        short_fill = f"_f{fill_type[0]}"
    from_table_name = f"{signal}{short_fill}__{geo_res}__{source_date_str}"
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=f"""
            INSERT INTO {CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{source_date_str} (
                signal, geo_type, geo_value, fill_method, time_value, value
            )
            SELECT '{signal}' as signal, '{geo_res}' as geo_type, geo_value, '{insert_fill_type}' as fill_method, time_value, val
            FROM {CONST.PIPELINE_ID}.{from_table_name};
        """,
        params={},
        context=context,
    )
