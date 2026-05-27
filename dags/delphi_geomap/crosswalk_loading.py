"""Core crosswalk loading logic, shared between the DAG and tests."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from jinja2 import Template

if TYPE_CHECKING:
    from datetime import datetime

    from airflow.providers.postgres.hooks.postgres import PostgresHook


def init_crosswalk_schema(
    pg_hook: PostgresHook,
    schema_name: str,
    geo_cols: dict[str, str],
) -> None:
    """Create the crosswalk schema and tables if they don't exist."""
    sql_path = Path("include/sql/geo_crosswalk_manager/geo_crosswalk_manager_init.sql")
    sql = Template(sql_path.read_text()).render(
        params={
            "schema_name": schema_name,
            "geo_cols": geo_cols,
        }
    )
    pg_hook.run(sql)


def insert_crosswalk_version(
    pg_hook: PostgresHook,
    schema_name: str,
    version_id: str,
    source_file: str,
    source_file_etag: str,
    load_table_name: str,
    created_timestamp: datetime,
    columns: dict[str, str],
) -> None:
    """Insert crosswalk data from a load table into the versioned tables.

    1. Insert version row into crosswalk_versions
    2. Copy data from load_table into crosswalk_data
    3. Drop the load table

    All three steps run in a single transaction.
    """
    cols_str = ", ".join(columns.keys())
    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {schema_name}.crosswalk_versions
                    (version_id, source_file, source_file_etag, created_timestamp)
                VALUES ('{version_id}', '{source_file}', '{source_file_etag}', '{created_timestamp}');
                """
            )
            cur.execute(
                f"""
                INSERT INTO {schema_name}.crosswalk_data
                    (version_id, {cols_str})
                SELECT {version_id}, {cols_str}
                FROM {load_table_name};
                """
            )
            cur.execute(f"DROP TABLE {load_table_name};")
        conn.commit()
    except Exception as e:
        conn.rollback()
        raise ValueError(
            f"Crosswalk manager failed to insert data for version {version_id}. "
            "Common causes: duplicate version_id or constraint violations in crosswalk data."
        ) from e
