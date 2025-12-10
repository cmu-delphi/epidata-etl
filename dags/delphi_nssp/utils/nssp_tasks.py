"""tasks for delphi_nssp"""

from pathlib import Path

import dags.delphi_nssp.utils.constants as CONST
from airflow.sdk import task
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi


@task
def normalize_nssp_table(source_date_str, table_name_normalized, rename_mapping, **context):
    """Create a normalized table from the raw one. Note that this WILL always destroy the later table."""
    pg_hook = PostgresHookDelphi(postgres_conn_id=CONST.PG_CONN_ID)
    from_table_name = f"{CONST.SOURCE_TABLE_PREFIX}_{source_date_str}"
    # first infer the columns that are actually present
    columns = pg_hook.get_records(
        f"""
    SELECT column_name FROM information_schema.columns
    WHERE table_name = '{from_table_name}' AND
          table_schema = '{CONST.PIPELINE_ID}'
    """
    )
    print(columns)
    pg_hook.run_template(
        sql=Path("include/sql/nssp/normalize_nssp_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": f"{CONST.SOURCE_TABLE_PREFIX}_{source_date_str}",
            "to_table_name": table_name_normalized,
            "rename_column_mapping": list(rename_mapping.items()),
            "columns_to_check": list(CONST.SOCRATA_SIGNALS_MAP.values()),
            "key_columns": CONST.NORMALIZED_KEY_COLUMNS,
            "convert_columns": [(k, v) for k, v in CONST.ALL_SOCRATA_COLUMNS.items() if v != "string"],
        },
        context=context,
    )
    # go no further if there are rows that are partially missing data
    return columns
