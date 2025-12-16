"""tasks for delphi_nssp"""

from copy import deepcopy
from textwrap import dedent

from airflow.sdk import task

import dags.delphi_nssp.utils.constants as CONST
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi


def _get_table_columns(table_name: str, table_schema: str) -> list[str]:
    """Get the list of column names for a given table."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
    column_tuples = pg_hook.get_records(f"""
    SELECT column_name FROM information_schema.columns
    WHERE table_name = '{table_name}' AND
          table_schema = '{table_schema}'
    """)
    return [column[0] for column in column_tuples]


@task
def normalize_nssp_table(source_date_str, table_name_normalized, **context):
    """Create a normalized table from the raw one. Note that this WILL always destroy the later table."""
    # Clear old normalized_table.
    clear_table = f"""\
    DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name_normalized};
    """

    # Move the data to the normalized table. Cast to the correct column types,
    # nulling out non-numeric/date values like "Data Not Available."
    NULL_REGEX = ".*[a-z,A-S,Q-Z]{2,}.*"  # Detect non-numeric strings with at least 2 letters
    old_columns = _get_table_columns(f"{CONST.SOURCE_TABLE_PREFIX}_{source_date_str}", CONST.PIPELINE_ID)
    print(old_columns)
    column_expressions = []
    for col_name, col_type in CONST.ALL_COLUMNS_TYPES.items():
        # Skip columns that don't exist in the old table
        if col_name not in old_columns:
            continue
        # Cast and null out strings in non-text columns
        if col_type != "text":
            column_expressions.append(f"""\
            CAST(
                CASE WHEN {col_name} ~ '{NULL_REGEX}' THEN NULL ELSE {col_name} END AS {col_type}
            ) AS {col_name}
            """)
        else:
            column_expressions.append(f"{col_name} AS {col_name}")
    move_and_cast = f"""\
    CREATE TABLE {CONST.PIPELINE_ID}.{table_name_normalized} AS
    SELECT
    {",\n".join(column_expressions)}
    FROM {CONST.PIPELINE_ID}.{CONST.SOURCE_TABLE_PREFIX}_{source_date_str};
    """

    # If buildnumber is a column, filter to the maximum value
    if "buildnumber" in old_columns:
        deduplicate_buildnumber = f"""\
        DELETE FROM {CONST.PIPELINE_ID}.{table_name_normalized} WHERE
        buildnumber != (SELECT max(buildnumber) FROM {CONST.PIPELINE_ID}.{table_name_normalized});
        """
    else:
        deduplicate_buildnumber = ""

    # Make sure to zero-pad the FIPs codes.
    zero_pad_fips = f"""\
    UPDATE {CONST.PIPELINE_ID}.{table_name_normalized} SET fips = LPAD(fips, 5, '0');
    """

    # Filter out rows where all the values are null.
    filter_condition_list = []
    for col_name in CONST.SIGNALS_MAP:
        if col_name not in old_columns:
            continue
        filter_condition_list.append(f"{col_name} IS NULL")
    filter_nulls = f"""\
    DELETE FROM {CONST.PIPELINE_ID}.{table_name_normalized} WHERE
    {" AND ".join(filter_condition_list)};
    """

    # Wyoming 0s are actually NULLs.
    correct_wyoming_expressions = []
    for col_name in CONST.SIGNALS_MAP:
        if col_name not in old_columns:
            continue
        correct_wyoming_expressions.append(f"""\
        UPDATE {CONST.PIPELINE_ID}.{table_name_normalized}
        SET {col_name} = double precision 'NaN'
        WHERE {col_name} = 0 AND geography = 'Wyoming';
        """)
    correct_wyoming_zeros = "\n".join(correct_wyoming_expressions)

    # Rename the columns to the names in the signals_map (names we're already
    # committed to using downstream).
    rename_mapping = deepcopy(CONST.SIGNALS_MAP)
    # Need to rename week_end to time_value
    rename_mapping[CONST.DATE_COLUMN_NAME] = "time_value"
    rename_columns_list = []
    for old_col_name, new_col_name in rename_mapping.items():
        if old_col_name in old_columns:
            # only remap if the column exists
            rename_columns_list.append(f"""\
            ALTER TABLE {CONST.PIPELINE_ID}.{table_name_normalized} RENAME COLUMN {old_col_name} TO {new_col_name};
            """)
    rename_columns = "\n".join(rename_columns_list)

    # Assemble and run.
    full_normalization_sql = dedent(
        "".join(
            [
                clear_table,
                move_and_cast,
                deduplicate_buildnumber,
                zero_pad_fips,
                filter_nulls,
                correct_wyoming_zeros,
                rename_columns,
            ]
        )
    )
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=full_normalization_sql,
        params={},
        context=context,
    )

    new_columns = [CONST.SIGNALS_MAP[old_col] for old_col in old_columns if old_col in CONST.SIGNALS_MAP.keys()]
    return new_columns


@task(pool="geomap_pool", map_index_template="{{ geo_res }}  {{ signal }}")
def merge_into_long_table(signal, geo_res, fill_type, source_date_str, **context):
    if geo_res == "state" and fill_type == "ave":
        # this is a duplicate of the other data and we shouldn't include it
        return
    elif geo_res in ["state", *CONST.EXTRACT_ONLY_GEOS]:
        insert_fill_type = "source"
        short_fill = ""
    else:
        insert_fill_type = fill_type
        short_fill = f"_f{fill_type[0]}"
    to_table_name = f"{signal}{short_fill}__{geo_res}__{source_date_str}"
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=f"""
            INSERT INTO {CONST.PIPELINE_ID}.{CONST.LONG_TABLE_PREFIX}_{source_date_str} (
                signal, geo_type, geo_value, fill_method, time_value, val
            )
            SELECT '{signal}' as signal, '{geo_res}' as geo_type, geo_value, '{insert_fill_type}' as fill_method, time_value, val
            FROM {CONST.PIPELINE_ID}.{to_table_name};
        """,
        params={},
        context=context,
    )
    return to_table_name
