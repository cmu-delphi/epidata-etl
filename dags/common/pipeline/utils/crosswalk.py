"""Lookup helpers for the geomap crosswalk registry.

Downstream DAGs pin a `crosswalk_version_id` (e.g. 20250709) in their constants
and resolve it to the per-version table name at runtime via the
`crosswalk_versions` registry written by the geomap manager DAG.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import task

if TYPE_CHECKING:
    pass


# Hardcoded; mirrors the geomap manager DAG's DAG_ID. The registry always
# lives in this schema.
CROSSWALK_SCHEMA = "geomap"


def resolve_crosswalk_table(
    pg_hook: PostgresHook,
    schema_name: str,
    version_id: int | str,
) -> str:
    """Resolve a pinned crosswalk version_id to its fully-qualified table name.

    Raises a clear error if the version_id is not registered, so that a typo in
    a DAG's pinned constant fails at lookup time rather than as an opaque SQL
    error deep inside a geomap query.
    """
    row = pg_hook.get_first(
        f"SELECT table_name FROM {schema_name}.crosswalk_versions WHERE version_id = %s;",
        parameters=(str(version_id),),
    )
    if row is None:
        raise ValueError(
            f"crosswalk version_id={version_id} is not registered in "
            f"{schema_name}.crosswalk_versions. Check the pinned version in the DAG's "
            f"constants, or run the geomap manager DAG to load it."
        )
    return f"{schema_name}.{row[0]}"


@task
def resolve_crosswalk_table_task(version_id: int | str, pg_conn_id: str = "postgres_default") -> str:
    """Airflow task wrapper around `resolve_crosswalk_table`.

    DAGs feed the XCom output into `GeomapOperator.crosswalk_table_name` (or
    pass it directly to `run_geomap`), keeping the version pin in the DAG's
    constants and the table lookup at task time.
    """
    return resolve_crosswalk_table(
        pg_hook=PostgresHook(postgres_conn_id=pg_conn_id),
        schema_name=CROSSWALK_SCHEMA,
        version_id=version_id,
    )
