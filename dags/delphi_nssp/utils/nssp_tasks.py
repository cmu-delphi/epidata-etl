"""tasks for delphi_nssp"""

from copy import deepcopy

from airflow.sdk import task

import dags.delphi_nssp.utils.constants as CONST
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi


@task
def normalize_nssp_table(source_date_str, table_name_normalized, **context):
    """Create a normalized table from the raw one. Note that this WILL always destroy the later table."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
    from_table_name = f"{CONST.SOURCE_TABLE_PREFIX}_{source_date_str}"

    # in addition to the signals, we also need to rename week_end to time_value
    rename_mapping = deepcopy(CONST.SIGNALS_MAP)
    rename_mapping[CONST.DATE_COLUMN_NAME] = "time_value"
    # first infer the columns that are actually present
    column_tuples = pg_hook.get_records(
        f"""
    SELECT column_name FROM information_schema.columns
    WHERE table_name = '{from_table_name}' AND
          table_schema = '{CONST.PIPELINE_ID}'
    """
    )
    old_columns = [column[0] for column in column_tuples]
    new_columns = [CONST.SIGNALS_MAP[old_col] for old_col in old_columns if old_col in CONST.SIGNALS_MAP.keys()]
    print(old_columns)

    # building up the sql statement
    # 0. clear old normalized_table
    sql_to_run = f"""
        DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{table_name_normalized};
    """

    ##########################
    # 1. Move the data to the normalized table; in the process, convert to the
    # correct column types, nulling out non-numeric/date values like "Data Not
    # Available."
    sql_to_run += f"""
CREATE TABLE {CONST.PIPELINE_ID}.{table_name_normalized} AS
SELECT
    """
    all_column_types = [
        (col_name, col_type) for (col_name, col_type) in CONST.ALL_COLUMNS_TYPES.items() if col_name in old_columns
    ]
    last_col_name = all_column_types[-1][0]
    for col_name, col_type in all_column_types:
        if old_columns and col_type != "text":
            # non-text columns need to be converted, but we need values like
            # "Data Not Available" to return NULL rather than throw an error
            null_regex = ".*[a-z,A-S,Q-Z]{(2,)}.*"
            # the regex requires at least 2 alphabetical characters to rule out
            # dates of the form `2024-12-12T23:01:00`
            sql_to_run += f"""
CAST(
    CASE WHEN {col_name} ~ '{null_regex}' THEN NULL ELSE {col_name} END AS {col_type}
) AS {col_name}"""
        else:
            # text columns are unchanged
            sql_to_run += f"{col_name}"
        if col_name == last_col_name:
            sql_to_run += "\n"
        else:
            sql_to_run += ",\n"
    sql_to_run += f"""
FROM {CONST.PIPELINE_ID}.{CONST.SOURCE_TABLE_PREFIX}_{source_date_str};
    """
    ##########################

    # 1a. If buildnumber is a column, filter to the maximum value
    if "buildnumber" in old_columns:
        sql_to_run += f"""
DELETE FROM {CONST.PIPELINE_ID}.{table_name_normalized} WHERE
buildnumber != (SELECT max(buildnumber) FROM {CONST.PIPELINE_ID}.{table_name_normalized});
    """

    # 2. Make sure to zero-pad the FIPs codes.
    sql_to_run += f"""
UPDATE {CONST.PIPELINE_ID}.{table_name_normalized} SET fips = LPAD(fips, 5, '0');
    """

    # 3 Rename the columns to the names in the signals_map (names we're already
    # committed to using downstream).
    for old_col_name, new_col_name in rename_mapping.items():
        if old_col_name in old_columns:
            # only remap if the column exists
            sql_to_run += f"""
ALTER TABLE {CONST.PIPELINE_ID}.{table_name_normalized} RENAME COLUMN {old_col_name} TO {new_col_name};
            """

    # 4. Filter out rows where all the values are null.
    sql_to_run += f"""
DELETE FROM {CONST.PIPELINE_ID}.{table_name_normalized} WHERE
    """
    signals_only_map = [new_name for (old_name, new_name) in CONST.SIGNALS_MAP.items() if old_name in old_columns]
    last_old_name = signals_only_map[-1]
    for old_col_name in signals_only_map:
        if old_col_name == last_old_name:
            maybe_and = ";\n"
        else:
            maybe_and = "AND\n"
        sql_to_run += f"{old_col_name} IS NULL {maybe_and}"

    # 5. Wyoming 0s are actually NULLs.
    for old_col_name in signals_only_map:
        sql_to_run += f"""
        UPDATE {CONST.PIPELINE_ID}.{table_name_normalized}
        SET {old_col_name} = double precision 'NaN'
        WHERE {old_col_name} = 0 AND geography = 'Wyoming';
        """
    # now that we've assembled the sql, we need to run it
    pg_hook.run_template(
        sql=sql_to_run,
        params={},
        context=context,
    )
    # go no further if there are rows that are partially missing data
    return new_columns
