"""Memory-limited DuckDB connections, and attaching the DuckLake catalog.

The catalog lives in the same Postgres the other pipelines use, in its own
schema; table data lives in S3 (or a local directory in tests). See README.md.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlparse

if TYPE_CHECKING:
    import duckdb

# 0 keeps even tiny writes as Parquet files in the data path instead of rows in the catalog
# database. The cost is many small files, so compaction is required. Every attach (dev, prod,
# tests, cast-api) must use this value; see README.md before changing it.
DATA_INLINING_ROW_LIMIT = 0
LAKE = "lake"


@dataclass(frozen=True)
class S3Secret:
    """Credentials DuckDB uses to read and write the lake's data files."""

    key_id: str
    secret: str
    region: str = "us-east-1"
    session_token: str | None = None
    # None means real AWS. Otherwise "host:port", e.g. MinIO in local dev.
    endpoint: str | None = None
    use_ssl: bool = True


@dataclass(frozen=True)
class LakeConfig:
    """Where the catalog and data files are.

    catalog: a DuckLake catalog string without the leading "ducklake:", e.g.
        "postgres:host=... dbname=..." or a local "path/to/catalog.ducklake".
    """

    catalog: str
    data_path: str
    metadata_schema: str = "ducklake"
    s3: S3Secret | None = None


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def limited_connection(
    memory_limit: str = "1GB", threads: int = 4, temp_directory: str | Path | None = None
) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB connection with bounded memory use.

    memory_limit is a soft cap: some allocations fall outside it, and
    aggregates can briefly exceed it before they spill. Workers share memory
    between tasks, so keep it low. preserve_insertion_order=false is what
    keeps large scans and loads bounded; row order in the lake is meaningless.
    """
    import duckdb

    con = duckdb.connect()
    con.execute(f"SET preserve_insertion_order = false; SET threads = {int(threads)};")
    con.execute(f"SET memory_limit = {_quote(memory_limit)}")
    if temp_directory is not None:
        con.execute(f"SET temp_directory = {_quote(str(temp_directory))}")
    return con


def _create_s3_secret(con: duckdb.DuckDBPyConnection, s3: S3Secret) -> None:
    parts = [
        "TYPE s3",
        f"KEY_ID {_quote(s3.key_id)}",
        f"SECRET {_quote(s3.secret)}",
        f"REGION {_quote(s3.region)}",
    ]
    if s3.session_token:
        parts.append(f"SESSION_TOKEN {_quote(s3.session_token)}")
    if s3.endpoint:
        parts += [f"ENDPOINT {_quote(s3.endpoint)}", "URL_STYLE 'path'", f"USE_SSL {str(s3.use_ssl).lower()}"]
    con.execute(f"CREATE OR REPLACE SECRET lake_s3 ({', '.join(parts)})")


def connect_lake(
    cfg: LakeConfig,
    *,
    memory_limit: str = "1GB",
    threads: int = 4,
    temp_directory: str | Path | None = None,
    read_only: bool = False,
) -> duckdb.DuckDBPyConnection:
    """A limited connection with the lake attached as `lake`."""
    con = limited_connection(memory_limit, threads, temp_directory)
    con.execute("INSTALL ducklake; LOAD ducklake;")
    if cfg.catalog.startswith("postgres:"):
        con.execute("INSTALL postgres; LOAD postgres;")
    if cfg.data_path.startswith("s3://"):
        con.execute("INSTALL httpfs; LOAD httpfs;")
        if cfg.s3 is not None:
            _create_s3_secret(con, cfg.s3)
    # See DATA_INLINING_ROW_LIMIT above; this is the only place the lake is attached.
    options = [
        f"DATA_PATH {_quote(cfg.data_path)}",
        f"METADATA_SCHEMA {_quote(cfg.metadata_schema)}",
        f"DATA_INLINING_ROW_LIMIT {DATA_INLINING_ROW_LIMIT}",
    ]
    if read_only:
        options.append("READ_ONLY")
    con.execute(f"ATTACH {_quote('ducklake:' + cfg.catalog)} AS {LAKE} ({', '.join(options)})")
    return con


def ensure_catalog_schema(cfg: LakeConfig, reader_role: str = "cast_api_read") -> None:
    """Create the Postgres schema holding the catalog tables, if the catalog is in Postgres.

    DuckLake creates its metadata tables on first attach but not the schema. The reader role
    (cast-api) gets USAGE and SELECT on it; the grant is skipped where the role does not exist
    (local dev) and is repeated on every call, which covers tables created after the first one.
    """
    if not cfg.catalog.startswith("postgres:"):
        return
    import psycopg
    from psycopg import sql

    schema, role = sql.Identifier(cfg.metadata_schema), sql.Identifier(reader_role)
    with psycopg.connect(cfg.catalog.removeprefix("postgres:"), autocommit=True) as pg:
        pg.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(schema))
        if pg.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", [reader_role]).fetchone():
            for stmt in (
                "GRANT USAGE ON SCHEMA {s} TO {r}",
                "GRANT SELECT ON ALL TABLES IN SCHEMA {s} TO {r}",
                "ALTER DEFAULT PRIVILEGES IN SCHEMA {s} GRANT SELECT ON TABLES TO {r}",
            ):
                pg.execute(sql.SQL(stmt).format(s=schema, r=role))


def lake_config_from_airflow(
    *,
    pg_conn_id: str | None = None,
    aws_conn_id: str | None = None,
    bucket: str | None = None,
    prefix: str = "stlt_dashboards/lake/",
) -> LakeConfig:
    """Build a LakeConfig from the Airflow connections the other pipelines use."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg.conninfo import make_conninfo

    import dags.common.core.constants as GLOBAL_CONST

    pg = PostgresHook(postgres_conn_id=pg_conn_id or GLOBAL_CONST.PG_CONN_ID)
    conn = pg.get_connection(pg.get_conn_id())
    dsn = make_conninfo(
        host=conn.host, port=conn.port or 5432, dbname=conn.schema, user=conn.login, password=conn.password
    )

    s3_hook = S3Hook(aws_conn_id=aws_conn_id or GLOBAL_CONST.AWS_CONN_ID)
    creds = s3_hook.get_credentials()
    endpoint = urlparse(s3_hook.get_conn().meta.endpoint_url)
    is_aws = endpoint.hostname is None or endpoint.hostname.endswith("amazonaws.com")
    s3 = S3Secret(
        key_id=creds.access_key,
        secret=creds.secret_key,
        session_token=creds.token,
        region=s3_hook.region_name or "us-east-1",
        endpoint=None if is_aws else endpoint.netloc,
        use_ssl=endpoint.scheme != "http",
    )
    return LakeConfig(
        catalog=f"postgres:{dsn}",
        data_path=f"s3://{bucket or GLOBAL_CONST.AWS_S3_BUCKET}/{prefix.strip('/')}/",
        s3=s3,
    )
