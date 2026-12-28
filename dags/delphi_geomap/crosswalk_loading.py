"""Core crosswalk loading logic, shared between the DAG and tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
from jinja2 import Template

from dags.common.pipeline.utils.crosswalk_schema import CROSSWALK_PARQUET_SCHEMA
from dags.common.pipeline.utils.s3 import scan_parquet_from_s3

if TYPE_CHECKING:
    from datetime import datetime

    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.providers.postgres.hooks.postgres import PostgresHook


# Strict whitelist of supported polars → Postgres type mappings. Anything
# outside this list raises; we control parquet production for crosswalks, so
# unsupported types are a producer bug we want to surface loudly.
_POLARS_TO_PG = {
    pl.Int32: "INTEGER",
    pl.Int64: "BIGINT",
    pl.Float32: "REAL",
    pl.Float64: "DOUBLE PRECISION",
    pl.String: "TEXT",
    pl.Boolean: "BOOLEAN",
}


def _polars_schema_to_pg(schema: pl.Schema) -> dict[str, str]:
    """Map a polars Schema to {column: pg_type}, raising on unsupported dtypes.

    Column names are taken from the parquet file verbatim; we own crosswalk
    parquet production and enforce naming there.
    """
    result: dict[str, str] = {}
    for name, dtype in schema.items():
        if dtype not in _POLARS_TO_PG:
            raise ValueError(
                f"Crosswalk parquet column {name!r} has unsupported polars type "
                f"{dtype!r}. Supported: {sorted(t.__name__ for t in _POLARS_TO_PG)}."
            )
        result[name] = _POLARS_TO_PG[dtype]
    return result


def _validate_crosswalk_schema(schema: pl.Schema) -> None:
    """Assert the parquet schema matches `CROSSWALK_PARQUET_SCHEMA` exactly.

    Catches producer bugs (wrong dtype, missing column, stray scratch column)
    at load time — before any downstream SQL hits a surprise BIGINT geo-code
    or an unexpected NULL.
    """
    expected = {name: type(dt) for name, dt in CROSSWALK_PARQUET_SCHEMA.items()}
    actual = {name: type(dt) for name, dt in schema.items()}
    if actual != expected:
        missing = sorted(set(expected) - set(actual))
        extra = sorted(set(actual) - set(expected))
        wrong = sorted(
            f"{n}: expected {expected[n].__name__}, got {actual[n].__name__}"
            for n in set(expected) & set(actual)
            if expected[n] != actual[n]
        )
        raise ValueError(
            "crosswalk parquet does not conform to CROSSWALK_PARQUET_SCHEMA: "
            f"missing={missing}, extra={extra}, wrong_dtype={wrong}"
        )


def fetch_parquet_schema_from_s3(
    s3_hook: S3Hook,
    s3_bucket: str,
    s3_key: str,
) -> dict[str, str]:
    """Derive a parquet object's Postgres schema by range-reading its footer.

    Also validates the schema against `CROSSWALK_PARQUET_SCHEMA` so that a
    malformed parquet fails here, not at the first SQL query that hits it.
    """
    schema = scan_parquet_from_s3(s3_hook, s3_bucket, s3_key).collect_schema()
    _validate_crosswalk_schema(schema)
    return _polars_schema_to_pg(schema)


def build_crosswalk_aggregates(
    pg_hook: PostgresHook,
    crosswalk_table_name: str,
    geo_cols: list[str],
) -> None:
    """Build precomputed aggregate tables for a loaded crosswalk table.

    Creates two tables derived from ``crosswalk_table_name``:

    - ``{crosswalk_table_name}_geo_pop``: total population per geo type and value.
      Columns: (geo_type TEXT, geo_val TEXT, pop BIGINT).
      Indexed on (geo_type).

    - ``{crosswalk_table_name}_pairs``: population of the intersection between
      each ordered (from_type, from_val, to_type, to_val) combination.
      Columns: (from_type TEXT, from_val TEXT, to_type TEXT, to_val TEXT, pop BIGINT).
      Indexed on (from_type, to_type).

    The geomap SQL templates reference these by appending ``_geo_pop`` or
    ``_pairs`` to ``crosswalk_table_name`` and filtering on the type columns,
    so the naming convention here must stay in sync with the SQL in
    ``include/sql/common/geomap/``.
    """
    pg_hook.run(
        f"""
        DROP TABLE IF EXISTS {crosswalk_table_name}_geo_pop;
        CREATE TABLE {crosswalk_table_name}_geo_pop (
            geo_type TEXT NOT NULL,
            geo_val  TEXT NOT NULL,
            pop      BIGINT NOT NULL
        );
        """
    )
    for col in geo_cols:
        pg_hook.run(
            f"""
            INSERT INTO {crosswalk_table_name}_geo_pop (geo_type, geo_val, pop)
            SELECT %s, {col}, SUM(population)
            FROM {crosswalk_table_name}
            WHERE {col} IS NOT NULL
            GROUP BY {col};
            """,
            parameters=(col,),
        )
    pg_hook.run(f"CREATE INDEX ON {crosswalk_table_name}_geo_pop (geo_type);")

    pg_hook.run(
        f"""
        DROP TABLE IF EXISTS {crosswalk_table_name}_pairs;
        CREATE TABLE {crosswalk_table_name}_pairs (
            from_type TEXT NOT NULL,
            from_val  TEXT NOT NULL,
            to_type   TEXT NOT NULL,
            to_val    TEXT NOT NULL,
            pop       BIGINT NOT NULL
        );
        """
    )
    for from_col in geo_cols:
        for to_col in geo_cols:
            if from_col == to_col:
                continue
            pg_hook.run(
                f"""
                INSERT INTO {crosswalk_table_name}_pairs (from_type, from_val, to_type, to_val, pop)
                SELECT %s, {from_col}, %s, {to_col}, SUM(population)
                FROM {crosswalk_table_name}
                WHERE {from_col} IS NOT NULL AND {to_col} IS NOT NULL
                GROUP BY {from_col}, {to_col};
                """,
                parameters=(from_col, to_col),
            )
    # A composite index is enough here. If per-transform latency ever matters
    # more, two-level LIST partitioning by (from_type, to_type) buys ~28%.
    pg_hook.run(f"CREATE INDEX ON {crosswalk_table_name}_pairs (from_type, to_type);")


def init_crosswalk_schema(pg_hook: PostgresHook, schema_name: str) -> None:
    """Prepare the crosswalk objects for a load run without touching loaded versions.

    The schema itself is created centrally (see create_schemas.sql); this only
    creates the registry if it is missing and drops leftover staging tables
    (``crosswalk_raw_*``) from an earlier failed run. Registered versions and
    their aggregates stay in place, so DAGs that are running keep their tables.
    """
    sql_path = Path("include/sql/geo_crosswalk_manager/geo_crosswalk_manager_init.sql")
    sql = Template(sql_path.read_text()).render(params={"schema_name": schema_name})
    pg_hook.run(sql)


def insert_crosswalk_version(
    pg_hook: PostgresHook,
    schema_name: str,
    version_id: str,
    source_file: str,
    source_file_etag: str,
    load_table_name: str,
    created_timestamp: datetime,
    table_schema: dict[str, str],
) -> None:
    """Swap a staged load table in as the registered crosswalk version.

    In one transaction: remove any previous registry row and tables for the
    version, rename the staging table (and its ``_geo_pop`` and ``_pairs``
    aggregates, if built) to the final per-version names, and insert the
    registry row. Concurrent readers see either the old version or the new one.
    """
    final_table = f"crosswalk_{version_id}"
    schema_final = f"{schema_name}.{final_table}"
    # psycopg3 refuses multiple commands in one parameterized execute, so run the
    # statements separately and commit or roll back all of them together.
    conn = pg_hook.get_conn()
    try:
        cur = conn.cursor()
        cur.execute(f"DELETE FROM {schema_name}.crosswalk_versions WHERE version_id = %s", (version_id,))
        for suffix in ("_pairs", "_geo_pop", ""):
            cur.execute(f"DROP TABLE IF EXISTS {schema_final}{suffix}")
        # ALTER TABLE expects a bare relation name on the right-hand side.
        cur.execute(f"ALTER TABLE {load_table_name} RENAME TO {final_table}")
        for suffix in ("_geo_pop", "_pairs"):
            cur.execute(f"ALTER TABLE IF EXISTS {load_table_name}{suffix} RENAME TO {final_table}{suffix}")
        cur.execute(
            f"""
            INSERT INTO {schema_name}.crosswalk_versions
                (version_id, table_name, schema, source_file, source_file_etag, created_timestamp)
            VALUES (%s, %s, %s::jsonb, %s, %s, %s)
            """,
            (
                version_id,
                final_table,
                json.dumps(table_schema),
                source_file,
                source_file_etag,
                created_timestamp,
            ),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
