"""tasks for delphi_nssp"""

from copy import deepcopy
from pathlib import Path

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
    print(old_columns)
    pg_hook.run_template(
        sql=Path("include/sql/nssp/normalize_nssp_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": f"{CONST.SOURCE_TABLE_PREFIX}_{source_date_str}",
            "to_table_name": table_name_normalized,
            "includes_buildnumber": "buildnumber" in old_columns,
            "rename_column_mapping": [
                (old_col_name, new_col_name)
                for old_col_name, new_col_name in rename_mapping.items()
                if old_col_name in old_columns
            ],
            "columns_to_check": [
                new_col_name for old_col_name, new_col_name in CONST.SIGNALS_MAP.items() if old_col_name in old_columns
            ],
            "key_columns": CONST.NORMALIZED_KEY_COLUMNS,
            # the non-string columns need to be converted from strings during normalization
            "convert_columns": [
                (col_name, col_type)
                for col_name, col_type in CONST.ALL_COLUMNS_TYPES.items()
                if (col_name in old_columns and col_type in CONST.NON_STRING_TYPES)
            ],
            # string columns remain the same
            "text_columns": [
                col_name
                for col_name, col_type in CONST.ALL_COLUMNS_TYPES.items()
                if (col_name in old_columns and col_type not in CONST.NON_STRING_TYPES)
            ],
        },
        context=context,
    )
    # go no further if there are rows that are partially missing data
    return [CONST.SIGNALS_MAP[old_col] for old_col in old_columns if old_col in CONST.SIGNALS_MAP.keys()]
