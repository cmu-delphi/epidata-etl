# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "boto3>=1.42.87",
#     "duckdb>=1.5.1",
#     "httpx>=0.28.1",
#     "jinja2>=3.1.6",
#     "paramiko>=4.0.0",
#     "pendulum>=3.2.0",
#     "polars>=1.39.3",
#     "psycopg2-binary>=2.9.11",
#     "typer>=0.24.1",
# ]
# ///
"""Versioning write + read benchmark CLI.

Reads all credentials from the environment (load them via direnv/.envrc).

A single profile selects both the Postgres target and the S3 bucket/AWS creds
for a command (any given command uses one or the other):

  profile   PG env prefix   AWS profile              S3 bucket
    local   LOCAL_*         (minio, via AWS_* env)   localdev
    dev     DEV_*           delphi-etl-development   delphi-source-stash-test
    prod    PROD_*          delphi-etl-production    delphi-data-ops-s3-production

Each PG profile requires HOST, USER, PASSWORD, DATABASE; PORT is optional (default 5432).
Default profile is local.
"""

import contextlib
import csv
import datetime
import gzip
import hashlib
import json
import multiprocessing
import os
import re
import subprocess
import sys
import textwrap
import time
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from enum import Enum
from functools import partial
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent.parent))

import typer

app = typer.Typer(help="Versioning write+read benchmark.")

# ---------------------------------------------------------------------------
# Config — edit to target a different pipeline/table
# ---------------------------------------------------------------------------
DB_NAME = "postgres"
TEST_DB_NAME = "versioning_testing"

# Compose service name for the data Postgres — resolved to a container at call
# time via `_compose_container`. Only used by dump/load (docker pg_dump/restore).
DATA_POSTGRES_SERVICE = "data-postgres"
PG_USER = "postgres"

DAG_SCHEMA = "claims_data"
SUB_SOURCE = "outpatient_ov"
VERSIONED_SCHEMA = f"{DAG_SCHEMA}_versioned"
VERSIONED_TABLE = f"{VERSIONED_SCHEMA}.{SUB_SOURCE}"
AUDIT_TABLE = f"{VERSIONED_SCHEMA}.{SUB_SOURCE}_audit"
PIPELINE_RUN_SCHEMA = "versioning"
PIPELINE_RUNS_TABLE = f"{PIPELINE_RUN_SCHEMA}.pipeline_runs"
RUN_QUEUE_TABLE = f"{PIPELINE_RUN_SCHEMA}.run_queue"

PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
ALL_COLUMNS = ["signal", "geo_type", "geo_value", "fill_method", "time_value", "value"]
VALUE_COLUMNS = ["value"]
COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
}
# Approximately the same.
VALUE_TOLERANCE = 1e-8

# Already set up 2026-04-06.
DEFAULT_LONG_TABLE = f"{DAG_SCHEMA}.long_outpatient_ov__2021_10_18t19_51"

DUMP_DIR = Path(__file__).parent / "testbed_dumps"
SQL_DIR = Path(__file__).parents[1] / "include" / "sql" / "common" / "versioning"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
# Unified profile: selects PG creds (PROFILE_PREFIXES) and S3 config (PROFILE_AWS).
class Profile(str, Enum):
    local = "local"
    dev = "dev"
    prod = "prod"


PROFILE_PREFIXES: dict[Profile, str] = {
    Profile.local: "LOCAL",
    Profile.dev: "DEV",
    Profile.prod: "PROD",
}

PROFILE_OPTION = typer.Option(
    Profile.local,
    "--profile",
    help="Profile (local | dev | prod).",
)


def _get_creds(profile: Profile) -> dict:
    env = os.environ
    prefix = PROFILE_PREFIXES[profile]
    required = [f"{prefix}_HOST", f"{prefix}_USER", f"{prefix}_PASSWORD"]
    missing = [k for k in required if not env.get(k)]
    if missing:
        typer.echo(
            f"Missing env vars for profile '{profile.value}' (load them via direnv): {', '.join(missing)}", err=True
        )
        raise typer.Exit(1)
    return {
        "host": env[f"{prefix}_HOST"],
        "user": env[f"{prefix}_USER"],
        "password": env[f"{prefix}_PASSWORD"],
        "port": int(env.get(f"{prefix}_PORT") or 5432),
        "database": env.get(f"{prefix}_DATABASE") or "postgres",
    }


def _get_conn(profile: Profile = Profile.local):
    import psycopg2

    creds = _get_creds(profile)
    return psycopg2.connect(
        host=creds["host"],
        port=creds["port"],
        user=creds["user"],
        password=creds["password"],
        dbname=creds["database"],
        connect_timeout=5,
        keepalives=1,
        keepalives_idle=60,
        keepalives_interval=15,
        keepalives_count=4,
    )


def _render_sql(template_path: Path, params: dict) -> str:
    from jinja2 import Environment, FileSystemLoader

    env = Environment(loader=FileSystemLoader(template_path.parent), keep_trailing_newline=True)
    tmpl = env.get_template(template_path.name)
    return tmpl.render(params=params)


def _explain_analyze(cursor, name: str, sql: str, *, buffers: bool = True):
    explain_prefix = "EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)" if buffers else "EXPLAIN (ANALYZE, FORMAT TEXT)"
    t = time.perf_counter()
    cursor.execute(f"{explain_prefix} {sql}")
    elapsed = (time.perf_counter() - t) * 1000
    rows = cursor.fetchall()
    print(f"\n{'=' * 80}")
    print(f"  {name}  ({elapsed:.1f} ms wall time)")
    print(f"{'=' * 80}")
    for row in rows:
        print(row[0])
    print()


def _strip_set_stmts(cursor, sql: str) -> str:
    """Execute SET statements and return the SQL with them removed (EXPLAIN can't handle multi-statement)."""
    for m in re.finditer(r"SET\s+[^;]+;[^\n]*\n", sql):
        cursor.execute(m.group(0))
    return re.sub(r"SET\s+[^;]+;[^\n]*\n", "", sql)


def _extract_inner_select(sql: str) -> str:
    """Pull the inner SELECT out of CREATE TEMPORARY TABLE ... AS (...)."""
    return sql.replace("CREATE TEMPORARY TABLE previous_version ON COMMIT DROP AS (", "", 1).rstrip().removesuffix(");")


def _prepare_enrich_for_explain(cursor, sql: str) -> str:
    """Execute DROP/ANALYZE preamble and return an EXPLAIN-able SELECT (no INTO)."""
    lines = sql.splitlines(keepends=True)
    remaining = []
    for line in lines:
        stripped = line.lstrip()
        if stripped.startswith("DROP TABLE") or stripped.startswith("ANALYZE") or stripped.upper().startswith("SET "):
            cursor.execute(line.strip())
        else:
            remaining.append(line)
    select_sql = "".join(remaining)
    # SELECT * INTO TEMPORARY TABLE _enriched FROM enriched_raw_table
    # -> SELECT * FROM enriched_raw_table
    return re.sub(r"SELECT \* INTO TEMPORARY TABLE \w+ FROM", "SELECT * FROM", select_sql)


def _run_silent(cursor, name: str, sql: str):
    t = time.perf_counter()
    cursor.execute(sql)
    elapsed = (time.perf_counter() - t) * 1000
    print(f"  {name}: {cursor.rowcount} rows, {elapsed:.1f} ms")


def _get_column_pg_types(cursor, schema: str, table: str, columns: list[str]) -> dict[str, str]:
    """Return {column: pg_type_name} for the given columns on a table."""
    cursor.execute(
        """
        SELECT a.attname, t.typname
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_type t ON t.oid = a.atttypid
        WHERE n.nspname = %s AND c.relname = %s AND a.attname = ANY(%s) AND a.attnum > 0
        """,
        (schema, table, columns),
    )
    return {row[0]: row[1] for row in cursor.fetchall()}


def _build_join_preds(cursor, keys: list[str], source_alias: str, main_alias: str) -> str:
    """Build ON predicate string, casting source columns to match versioned table types (e.g. ENUMs)."""
    versioned_schema, versioned_table = VERSIONED_TABLE.split(".", 1)
    col_types = _get_column_pg_types(cursor, versioned_schema, versioned_table, keys)
    preds = []
    for k in keys:
        pg_type = col_types.get(k, "text")
        # ENUMs won't match varchar without an explicit cast on the source side.
        if pg_type not in ("varchar", "text", "date", "float8", "int4", "int8", "bool", "timestamp", "timestamptz"):
            preds.append(f"{main_alias}.{k} = {source_alias}.{k}::{pg_type}")
        else:
            preds.append(f"{main_alias}.{k} = {source_alias}.{k}")
    return " AND ".join(preds)


def _resolve_long_table(long_table: str | None) -> str:
    return long_table if long_table is not None else DEFAULT_LONG_TABLE


def _resolve_report_ts(cursor, report_ts_nominal: str | None) -> str:
    if report_ts_nominal is not None:
        return report_ts_nominal
    cursor.execute(
        f"SELECT max(report_ts_nominal) + interval '1 day' FROM {PIPELINE_RUNS_TABLE} WHERE dag_name = '{DAG_SCHEMA}'"
    )
    return str(cursor.fetchone()[0])


def _compose_container(service: str) -> str:
    """Resolve a running container by its Compose service label.

    Astro appends a hash to the Compose project, so container names aren't stable —
    the service label is. Mirrors the `_cid` recipe in the Justfile.
    """
    result = subprocess.run(
        ["docker", "ps", "-qf", f"label=com.docker.compose.service={service}", "-f", "name=delphi-etl"],
        capture_output=True,
        text=True,
    )
    containers = result.stdout.split()
    if result.returncode != 0 or not containers:
        raise RuntimeError(
            f"No running container for Compose service '{service}' (name match 'delphi-etl'). "
            "Is the local Astro stack running?"
        )
    return containers[0]


def _docker_exec(cmd: str, timeout: int = 600) -> str:
    result = subprocess.run(
        ["docker", "exec", _compose_container(DATA_POSTGRES_SERVICE), "bash", "-c", cmd],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if result.returncode != 0:
        raise RuntimeError(f"docker exec failed:\n{result.stderr}")
    return result.stdout


def _psql(sql: str, db: str = DB_NAME) -> str:
    escaped = sql.replace("'", "'\\''")
    return _docker_exec(f"psql -U {PG_USER} -d {db} -c '{escaped}'")


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------
@app.command()
def dump(
    long_table: str = typer.Option(
        ..., help="Fully qualified long table, e.g. claims_data.long_outpatient_ov__2020_07_20t07_50"
    ),
):
    """Dump versioned tables, pipeline_runs, and the long table to disk."""
    DUMP_DIR.mkdir(parents=True, exist_ok=True)
    tables = [PIPELINE_RUNS_TABLE, VERSIONED_TABLE, AUDIT_TABLE, long_table]
    table_flags = " ".join(f"--table='{t}'" for t in tables)
    dump_file = DUMP_DIR / "testbed.dump"
    container_path = "/tmp/testbed.dump"

    print(f"Dumping: {', '.join(tables)}")
    _docker_exec(
        f"pg_dump -U {PG_USER} -d {DB_NAME} --format=custom {table_flags} -f {container_path}",
        timeout=1200,
    )
    subprocess.run(
        ["docker", "cp", f"{_compose_container(DATA_POSTGRES_SERVICE)}:{container_path}", str(dump_file)], check=True
    )
    print(f"Saved to {dump_file} ({dump_file.stat().st_size / 1024 / 1024:.1f} MB)")
    (DUMP_DIR / "long_table.txt").write_text(long_table)


@app.command()
def load(
    db: str = typer.Option("versioning_testbed", help="Target database name"),
):
    """Load dump into a local test database (creates DB if needed)."""
    dump_file = DUMP_DIR / "testbed.dump"
    if not dump_file.exists():
        typer.echo(f"No dump at {dump_file}. Run `dump` first.", err=True)
        raise typer.Exit(1)

    existing = _psql(f"SELECT 1 FROM pg_database WHERE datname = '{db}'")
    if "(0 rows)" in existing:
        print(f"Creating database {db}...")
        _psql(f"CREATE DATABASE {db}")
    else:
        print(f"Database {db} already exists, restoring into it...")

    for schema in sorted({DAG_SCHEMA, VERSIONED_SCHEMA, PIPELINE_RUN_SCHEMA}):
        _psql(f"CREATE SCHEMA IF NOT EXISTS {schema}", db=db)

    container_path = "/tmp/testbed.dump"
    subprocess.run(
        ["docker", "cp", str(dump_file), f"{_compose_container(DATA_POSTGRES_SERVICE)}:{container_path}"], check=True
    )
    print("Restoring...")
    out = _docker_exec(
        f"pg_restore -U {PG_USER} -d {db} --clean --if-exists --no-owner --no-privileges {container_path}",
        timeout=1200,
    )
    if out.strip():
        print(out)

    result = _psql(f"SELECT count(*) FROM {VERSIONED_TABLE}", db=db)
    print(f"Versioned row count: {result.strip().splitlines()[-2].strip()}")


@app.command()
def dump_table(
    table: str = typer.Argument(..., help="Schema-qualified table, e.g. sleepcycle.sleepcycle_long_<file_ts>"),
    output: Optional[Path] = typer.Option(
        None, "--output", "-o", help="Output path (default: <schema>_<table>.parquet)"
    ),
    query: Optional[str] = typer.Option(None, help="Override the SELECT (default: SELECT * FROM <table>)"),
    profile: Profile = PROFILE_OPTION,
):
    """Dump a table to a Parquet file for notebook inspection (e.g. marimo)."""
    import polars as pl

    out = output or Path(f"{table.replace('.', '_')}.parquet")
    sql = query or f"SELECT * FROM {table}"
    with contextlib.closing(_get_conn(profile)) as conn:
        df = pl.read_database(sql, connection=conn)
    df.write_parquet(out)
    typer.echo(f"Wrote {df.height} rows x {df.width} cols to {out} ({out.stat().st_size / 1024 / 1024:.1f} MB)")


@app.command()
def info(
    profile: Profile = PROFILE_OPTION,
):
    """Show table sizes and basic stats."""
    conn = _get_conn(profile)
    with conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {VERSIONED_TABLE}")
        v_count = cur.fetchone()[0]
        cur.execute(f"SELECT count(*) FROM {VERSIONED_TABLE} WHERE report_ts_nominal_end IS NULL")
        open_count = cur.fetchone()[0]
        cur.execute(f"SELECT MAX(report_ts_nominal_start) FROM {VERSIONED_TABLE} WHERE report_ts_nominal_end IS NULL")
        max_report_date = cur.fetchone()[0]
        # cur.execute(f"SELECT count(*), pg_size_pretty(pg_total_relation_size('{long_table}')) FROM {long_table}")
        # long_count, long_size = cur.fetchone()
        cur.execute(f"SELECT pg_size_pretty(pg_total_relation_size('{VERSIONED_TABLE}'))")
        versioned_size = cur.fetchone()[0]

    print(f"Versioned rows:   {v_count:,}  ({versioned_size})")
    print(f"Open rows:        {open_count:,}")
    print(f"Max report date:  {max_report_date}")
    # print(f"Load table rows:  {long_count:,}  ({long_size})")
    conn.close()


@app.command()
def copy_db(
    target: str = typer.Option(TEST_DB_NAME, help="Target database name to create"),
    source: str = typer.Option(None, help="Source database (default: profile's DATABASE)"),
    profile: Profile = PROFILE_OPTION,
):
    """Copy a database server-side using CREATE DATABASE ... TEMPLATE.

    Connects via template1 (can't copy a DB you're connected to), terminates
    other connections to the source, then runs the copy. Safe to re-run —
    drops the target first if it already exists.
    """
    import psycopg2

    creds = _get_creds(profile)
    if source is None:
        source = creds["database"]
    # Must connect to a different DB to copy the source.
    conn = psycopg2.connect(
        host=creds["host"],
        port=creds["port"],
        user=creds["user"],
        password=creds["password"],
        dbname="template1",
    )
    conn.autocommit = True
    with conn.cursor() as cur:
        # Drop target if it already exists.
        cur.execute(f"SELECT 1 FROM pg_database WHERE datname = '{target}'")
        if cur.fetchone():
            print(f"Dropping existing database {target}...")
            cur.execute(f"DROP DATABASE {target}")

        # Terminate other connections to the source so it can be used as a template.
        print(f"Terminating connections to {source}...")
        cur.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            f"WHERE datname = '{source}' AND pid <> pg_backend_pid()"
        )

        print(f"Copying {source} -> {target} (this may take a while)...")
        t = time.perf_counter()
        cur.execute(f"CREATE DATABASE {target} TEMPLATE {source}")
        elapsed = time.perf_counter() - t
        print(f"Done in {elapsed:.1f}s.")
    conn.close()


ENUM_COLUMNS = ["signal", "geo_type", "fill_method"]
BLOCKING_VIEWS = [
    f"{VERSIONED_SCHEMA}.metadata_{SUB_SOURCE}_time_value",
    f"{VERSIONED_SCHEMA}.metadata_{SUB_SOURCE}_other_keys",
    f"{VERSIONED_SCHEMA}.metadata_{SUB_SOURCE}_coverage_crossref",
    f"{VERSIONED_SCHEMA}.metadata_{SUB_SOURCE}_all_versions",
]


@app.command()
def migrate_enum(
    profile: Profile = PROFILE_OPTION,
):
    """Migrate low-cardinality VARCHAR columns to ENUMs on versioned + audit tables.

    Columns migrated: signal, geo_type, geo_value, fill_method.
    Drops the metadata materialized view (which depends on these columns), then
    discovers distinct values per column, creates ENUM types, and ALTERs both
    tables. Triggers are disabled to avoid spurious audit rows. Prints table
    sizes before and after.
    """
    tables = [VERSIONED_TABLE, AUDIT_TABLE]

    def _table_size(cur, table: str) -> str:
        cur.execute(f"SELECT pg_size_pretty(pg_total_relation_size('{table}'))")
        return cur.fetchone()[0]

    conn = _get_conn(profile)
    conn.autocommit = True
    with conn.cursor() as cur:
        # Sizes before.
        print("Before:")
        for t in tables:
            print(f"  {t}: {_table_size(cur, t)}")

        # Drop views/materialized views that depend on the columns being altered.
        # Try MATERIALIZED VIEW first; Postgres errors if you use DROP VIEW on a mat view.
        print("\nDropping dependent views...")
        for view in BLOCKING_VIEWS:
            cur.execute(
                "SELECT relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                f"WHERE n.nspname || '.' || c.relname = '{view}'"
            )
            row = cur.fetchone()
            if row is None:
                print(f"  Not found (skipping): {view}")
                continue
            kind = row[0]
            if kind == "r":
                print(f"  Plain table, does not block the ALTER (skipping): {view}")
                continue
            drop_cmd = "DROP MATERIALIZED VIEW" if kind == "m" else "DROP VIEW"
            cur.execute(f"{drop_cmd} {view} CASCADE")
            print(f"  Dropped: {view}")

        # Discover values and create ENUM types.
        enum_types: dict[str, str] = {}  # column -> type name
        for col in ENUM_COLUMNS:
            enum_type = f"outpatient_ov_{col}_enum"
            cur.execute(f"SELECT DISTINCT {col} FROM {VERSIONED_TABLE} ORDER BY {col}")
            values = [row[0] for row in cur.fetchall()]
            print(f"\n  {col}: {len(values)} value(s): {values}")
            cur.execute(f"DROP TYPE IF EXISTS {enum_type} CASCADE")
            values_sql = ", ".join(f"'{v}'" for v in values)
            cur.execute(f"CREATE TYPE {enum_type} AS ENUM ({values_sql})")
            enum_types[col] = enum_type

        # ALTER both tables — triggers off to avoid spurious audit inserts.
        for table in tables:
            print(f"\nMigrating {table}...")
            cur.execute(f"ALTER TABLE {table} DISABLE TRIGGER ALL")
            alters = ", ".join(
                f"ALTER COLUMN {col} TYPE {enum_types[col]} USING {col}::{enum_types[col]}" for col in ENUM_COLUMNS
            )
            cur.execute(f"ALTER TABLE {table} {alters}")
            cur.execute(f"ALTER TABLE {table} ENABLE TRIGGER ALL")
            print("  Done.")

        # Sizes after.
        print("\nAfter:")
        for t in tables:
            print(f"  {t}: {_table_size(cur, t)}")

    conn.close()


# Columns the versioned table has beyond the primary keys — needed for the covering INCLUDE.
# ctid is intentionally absent: it's a system column, can't be stored in an index.
VERSIONED_EXTRA_COLUMNS = [
    "report_ts_nominal_start",
    "report_ts_nominal_end",
    "value",
    "pipeline_run_id",
    "report_ts_actual",
    "is_deleted",
    "comments",
]

COVERING_INDEX_NAME = f"{SUB_SOURCE}_open_versions_covering_idx"
PARTIAL_INDEX_NAME = f"{SUB_SOURCE}_open_versions_idx"


@app.command()
def cast_long_table(
    long_table: str = typer.Option(None, help="Fully qualified long table to cast (defaults to DEFAULT_LONG_TABLE)"),
    profile: Profile = PROFILE_OPTION,
):
    """Cast long table key columns to match the versioned table's types (e.g. ENUMs).

    Only needed on the test DB where migrate-enum has been run. Lets all the
    ingest SQL templates work without any cast hackery.
    """
    long_table = _resolve_long_table(long_table)
    long_schema, long_tname = long_table.split(".", 1)
    versioned_schema, versioned_tname = VERSIONED_TABLE.split(".", 1)

    conn = _get_conn(profile)
    conn.autocommit = True
    with conn.cursor() as cur:
        versioned_types = _get_column_pg_types(cur, versioned_schema, versioned_tname, PRIMARY_KEYS)
        long_types = _get_column_pg_types(cur, long_schema, long_tname, PRIMARY_KEYS)

        mismatches = {k: versioned_types[k] for k in PRIMARY_KEYS if versioned_types.get(k) != long_types.get(k)}
        if not mismatches:
            print("No type mismatches found — nothing to do.")
            return

        print(f"Casting columns on {long_table}:")
        alters = ", ".join(
            f"ALTER COLUMN {col} TYPE {pg_type} USING {col}::{pg_type}" for col, pg_type in mismatches.items()
        )
        for col, pg_type in mismatches.items():
            print(f"  {col}: {long_types.get(col)} -> {pg_type}")
        cur.execute(f"ALTER TABLE {long_table} {alters}")
        print("Done.")
    conn.close()


@app.command()
def migrate_covering_index(profile: Profile = PROFILE_OPTION):
    """Replace the partial open-versions index with a covering index (INCLUDE all non-key columns).

    The goal is an index-only scan for previous_version — Postgres should be able to serve
    the full SELECT from the index without touching the heap (except for ctid, see bench-previous-version).
    Safe to re-run: drops COVERING_INDEX_NAME if it exists before recreating.
    """
    include_cols = ", ".join(VERSIONED_EXTRA_COLUMNS)
    key_cols = ", ".join(PRIMARY_KEYS)
    full_table = VERSIONED_TABLE

    conn = _get_conn(profile)
    conn.autocommit = True
    with conn.cursor() as cur:
        # Show sizes before.
        cur.execute(f"SELECT pg_size_pretty(pg_relation_size('{full_table}'))")
        print(f"Table heap size: {cur.fetchone()[0]}")
        for idx in [PARTIAL_INDEX_NAME, COVERING_INDEX_NAME]:
            cur.execute(
                f"SELECT pg_size_pretty(pg_relation_size(c.oid)) "
                f"FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                f"WHERE c.relname = '{idx}' AND n.nspname = '{VERSIONED_SCHEMA}'"
            )
            row = cur.fetchone()
            if row:
                print(f"  {idx}: {row[0]}")

        # Drop covering index if it already exists (idempotent).
        cur.execute(
            f"SELECT 1 FROM pg_indexes WHERE schemaname = '{VERSIONED_SCHEMA}' AND indexname = '{COVERING_INDEX_NAME}'"
        )
        if cur.fetchone():
            print(f"\nDropping existing {COVERING_INDEX_NAME}...")
            cur.execute(f"DROP INDEX {VERSIONED_SCHEMA}.{COVERING_INDEX_NAME}")

        print(f"\nCreating covering index {COVERING_INDEX_NAME}...")
        print(f"  Keys:    {key_cols}")
        print(f"  Include: {include_cols}")
        t = time.perf_counter()
        cur.execute(f"""
            CREATE INDEX {COVERING_INDEX_NAME}
            ON {full_table} ({key_cols})
            INCLUDE ({include_cols})
            WHERE report_ts_nominal_end IS NULL
        """)
        elapsed = time.perf_counter() - t
        print(f"  Done in {elapsed:.1f}s.")

        # Show sizes after.
        for idx in [PARTIAL_INDEX_NAME, COVERING_INDEX_NAME]:
            cur.execute(
                f"SELECT pg_size_pretty(pg_relation_size(c.oid)) "
                f"FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                f"WHERE c.relname = '{idx}' AND n.nspname = '{VERSIONED_SCHEMA}'"
            )
            row = cur.fetchone()
            if row:
                print(f"  {idx}: {row[0]}")

    conn.close()


@app.command()
def bench_previous_version(
    long_table: str = typer.Option(None, help="Fully qualified source table"),
    report_ts_nominal: str = typer.Option(None, help="Nominal timestamp (defaults to max + 1 day)"),
    profile: Profile = PROFILE_OPTION,
):
    """EXPLAIN ANALYZE the previous_version join in two variants.

    Variant A (with ctid): mirrors the actual SQL — ctid forces a heap visit even with a
    covering index. Expect 'Index Scan', not 'Index Only Scan'.

    Variant B (without ctid): confirms the covering index enables a pure 'Index Only Scan'.
    If this is materially faster, we should drop ctid from previous_version and switch
    ingest-update.sql to use PK lookup.
    """
    long_table = _resolve_long_table(long_table)
    conn = _get_conn(profile)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            report_ts_nominal = _resolve_report_ts(cur, report_ts_nominal)
            _run_silent(cur, "ANALYZE source", f"ANALYZE {long_table}")
            _run_silent(cur, "ANALYZE versioned", f"ANALYZE {VERSIONED_TABLE}")

            source = long_table
            join_preds = _build_join_preds(cur, PRIMARY_KEYS, "keys", "main")

            # Variant A: with ctid (what the real query does).
            sql_with_ctid = f"""
                SELECT main.*, main.ctid AS row_ctid
                FROM {source} AS keys
                INNER JOIN {VERSIONED_TABLE} AS main
                ON {join_preds} AND main.report_ts_nominal_end IS NULL
            """
            cur.execute("SET enable_mergejoin = off")
            _explain_analyze(cur, "previous_version WITH ctid (current impl)", sql_with_ctid)

            # Variant B: without ctid — should trigger Index Only Scan.
            all_cols = ", ".join(f"main.{c}" for c in PRIMARY_KEYS + VERSIONED_EXTRA_COLUMNS)
            sql_without_ctid = f"""
                SELECT {all_cols}
                FROM {source} AS keys
                INNER JOIN {VERSIONED_TABLE} AS main
                ON {join_preds} AND main.report_ts_nominal_end IS NULL
            """
            cur.execute("SET enable_mergejoin = off")
            _explain_analyze(cur, "previous_version WITHOUT ctid (index-only candidate)", sql_without_ctid)

    finally:
        conn.rollback()
        conn.close()


@app.command()
def list_indexes(profile: Profile = PROFILE_OPTION):
    """List all indexes on the versioned table."""
    conn = _get_conn(profile)
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT i.indexname, pg_size_pretty(pg_relation_size(c.oid)), i.indexdef "
            f"FROM pg_indexes i "
            f"JOIN pg_class c ON c.relname = i.indexname "
            f"JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = i.schemaname "
            f"WHERE i.schemaname = '{VERSIONED_SCHEMA}' AND i.tablename = '{SUB_SOURCE}' "
            f"ORDER BY i.indexname"
        )
        rows = cur.fetchall()
        if not rows:
            print("No indexes found.")
        for name, size, defn in rows:
            print(f"  {name} ({size})\n    {defn}")
    conn.close()


@app.command()
def bench_write(
    long_table: str = typer.Option(None, help="Fully qualified load table (defaults to saved or DEFAULT_LONG_TABLE)"),
    report_ts_nominal: str = typer.Option(None, help="Nominal timestamp (defaults to max + 1 day)"),
    use_ctid: bool = typer.Option(
        True,
        help="Use ctid for UPDATE (current impl). Pass --no-use-ctid to use PK lookup (ingest-update2.sql) instead.",
    ),
    profile: Profile = PROFILE_OPTION,
):
    """EXPLAIN ANALYZE each ingest step against the table as-is (transaction rolled back)."""
    long_table = _resolve_long_table(long_table)

    conn = _get_conn(profile)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            report_ts_nominal = _resolve_report_ts(cur, report_ts_nominal)
            print(f"\n{'#' * 80}")
            print("  BENCH WRITE")
            print(f"  long_table:        {long_table}")
            print(f"  report_ts_nominal: {report_ts_nominal}")
            print(f"{'#' * 80}")

            cur.execute(f"SELECT count(*) FROM {long_table}")
            print(f"\n  Source rows:   {cur.fetchone()[0]:,}")
            cur.execute(f"SELECT count(*) FROM {VERSIONED_TABLE}")
            print(f"  Versioned rows: {cur.fetchone()[0]:,}")

            print("\n  --- ANALYZE ---")
            _run_silent(cur, "ANALYZE source", f"ANALYZE {long_table}")
            _run_silent(cur, "ANALYZE versioned", f"ANALYZE {VERSIONED_TABLE}")

            base_params = {
                "pipeline_run_schema": PIPELINE_RUN_SCHEMA,
                "dag_schema": DAG_SCHEMA,
                "source_table_name": long_table.split(".", 1)[1],
                "primary_keys": PRIMARY_KEYS,
                "all_columns": ALL_COLUMNS,
                "column_types": COLUMN_TYPES,
                "value_columns": VALUE_COLUMNS,
                "value_tolerance": VALUE_TOLERANCE,
                "report_ts_nominal": report_ts_nominal,
                "report_ts_actual": "2099-01-01 00:00:00",
                "raw_file_name": "bench_dummy",
                "sub_source": SUB_SOURCE,
                "userid": "bench",
                "version_history_comment": "bench run",
                "add_versioning_debug_comments": False,
                "is_backfill": True,
                "time_window_days": -1,
                "time_window_column": "time_value",
            }

            # Step 1: setup
            setup_sql = _render_sql(SQL_DIR / "ingest-setup.sql", base_params)
            print("\n  --- Step 1: setup ---")
            t = time.perf_counter()
            cur.execute(setup_sql)
            row = cur.fetchone()
            elapsed = (time.perf_counter() - t) * 1000
            is_latest, current_pipeline_id, next_pipeline_ts = row
            print(f"  setup: {elapsed:.1f} ms")
            print(f"    is_latest={is_latest}, pipeline_id={current_pipeline_id}, next_ts={next_pipeline_ts}")

            params = base_params | {
                "current_pipeline_id": current_pipeline_id,
                "next_pipeline_ts": str(next_pipeline_ts) if next_pipeline_ts is not None else None,
            }

            # Step 2: previous_version
            cur.execute("SET enable_mergejoin = off")
            prev_sql = _render_sql(SQL_DIR / "ingest-previous-version.sql", params)
            print("\n  --- Step 2: previous_version ---")
            prev_body = _strip_set_stmts(cur, prev_sql)
            _explain_analyze(cur, "Step 2: previous_version (inner SELECT)", _extract_inner_select(prev_body))
            _run_silent(cur, "create previous_version", prev_sql)
            cur.execute("SELECT count(*) FROM previous_version")
            print(f"    previous_version rows: {cur.fetchone()[0]:,}")

            # Step 3: index previous_version
            # print("\n  --- Step 3: index previous_version ---")
            # _run_silent(cur, "index previous_version", f"CREATE INDEX ON previous_version ({', '.join(PRIMARY_KEYS)})")

            # Step 4: enrich
            enrich_sql = _render_sql(SQL_DIR / "ingest-enrich.sql", params)
            print("\n  --- Step 4: enrich ---")
            enrich_explain_sql = _prepare_enrich_for_explain(cur, enrich_sql)
            _explain_analyze(cur, "Step 4: enrich (inner SELECT)", enrich_explain_sql)
            _run_silent(cur, "create _enriched", enrich_sql)
            cur.execute("SELECT case_type, count(*) FROM _enriched GROUP BY case_type ORDER BY case_type")
            for case_type, cnt in cur.fetchall():
                print(f"    {case_type}: {cnt:,}")

            # Step 5a: UPDATE
            update_sql_file = "ingest-update.sql" if use_ctid else "ingest-update2.sql"
            update_label = f"Step 5a: UPDATE existing rows ({'ctid' if use_ctid else 'PK lookup'})"
            _explain_analyze(cur, update_label, _render_sql(SQL_DIR / update_sql_file, params))

            # Step 5b: INSERT
            _explain_analyze(cur, "Step 5b: INSERT new rows", _render_sql(SQL_DIR / "ingest-insert.sql", params))

            # Step 6: DELETE (patches only)
            if is_latest != 1:
                _explain_analyze(
                    cur,
                    "Step 6: DELETE invalid rows",
                    _render_sql(SQL_DIR / "ingest-delete.sql", params | {"current_pipeline_id": current_pipeline_id}),
                )
            else:
                print("  Step 6: DELETE skipped (is_latest=1)")

    finally:
        conn.rollback()
        conn.close()
        print("\n  (Transaction rolled back — no changes persisted)")


READ_BENCH_COLUMNS = [
    "report_ts_nominal_start",
    "signal",
    "geo_type",
    "geo_value",
    "fill_method",
    "time_value",
    "value",
]

# Default ASOF dates: Jan 1 of every year from 2020 through 2026.
DEFAULT_ASOF_DATES = [f"{year}-01-01" for year in range(2020, 2027)]


@app.command()
def explain_read_latest(profile: Profile = PROFILE_OPTION):
    """EXPLAIN ANALYZE the latest-snapshot read.

    'Latest' = the currently-open version of every row, which in this SCD2
    schema is report_ts_nominal_end IS NULL (start is always populated).
    """
    cols = ", ".join(READ_BENCH_COLUMNS)
    sql = textwrap.dedent(f"""\
        SELECT {cols}
        FROM {VERSIONED_TABLE}
        WHERE report_ts_nominal_end IS NULL
    """)
    conn = _get_conn(profile)
    try:
        with conn.cursor() as cur:
            _explain_analyze(cur, "Latest snapshot (open versions)", sql)
    finally:
        conn.rollback()
        conn.close()


@app.command()
def explain_read_asof(
    asof: list[str] = typer.Option(
        None,
        "--asof",
        help="ASOF date(s); repeat the flag for multiple. Default: Jan 1 of 2020-2026.",
    ),
    profile: Profile = PROFILE_OPTION,
):
    """EXPLAIN ANALYZE point-in-time (ASOF) reads across a set of dates."""
    dates = asof or DEFAULT_ASOF_DATES
    cols = ", ".join(READ_BENCH_COLUMNS)
    conn = _get_conn(profile)
    try:
        with conn.cursor() as cur:
            for d in dates:
                sql = textwrap.dedent(f"""\
                    SELECT {cols}
                    FROM {VERSIONED_TABLE}
                    WHERE report_ts_nominal_start <= '{d}'::timestamp
                      AND (report_ts_nominal_end > '{d}'::timestamp
                           OR report_ts_nominal_end IS NULL)
                """)
                _explain_analyze(cur, f"ASOF snapshot @ {d}", sql)
    finally:
        conn.rollback()
        conn.close()


@app.command()
def explain_read_history(
    geo_value: str = typer.Option("CA", help="geo_value to look up"), profile: Profile = PROFILE_OPTION
):
    """EXPLAIN ANALYZE a full version history read for a geo_value."""
    conn = _get_conn(profile)
    with conn.cursor() as cur:
        sql = textwrap.dedent(f"""\
            SELECT *
            FROM {VERSIONED_TABLE}
            WHERE geo_value = '{geo_value}'
            ORDER BY signal, fill_method, time_value, report_ts_nominal_start
        """)
        _explain_analyze(cur, f"Full history geo_value={geo_value}", sql)
    conn.rollback()
    conn.close()


@app.command()
def vacuum(analyze: bool = typer.Option(True, help="Also run ANALYZE"), profile: Profile = PROFILE_OPTION):
    """VACUUM (and optionally ANALYZE) the versioned and audit tables, then print sizes."""
    tables = [VERSIONED_TABLE, AUDIT_TABLE]
    verb = "VACUUM ANALYZE" if analyze else "VACUUM"

    conn = _get_conn(profile)
    conn.autocommit = True  # VACUUM can't run inside a transaction
    with conn.cursor() as cur:
        for table in tables:
            print(f"{verb} {table}...", end=" ", flush=True)
            t = time.perf_counter()
            cur.execute(f"{verb} {table}")
            print(f"{time.perf_counter() - t:.1f}s")

        print("\nSizes after vacuum:")
        for table in tables:
            cur.execute(f"SELECT pg_size_pretty(pg_total_relation_size('{table}'))")
            print(f"  {table}: {cur.fetchone()[0]}")
    conn.close()


@app.command()
def grant_permissions(
    dag_id: str = typer.Argument(..., help="DAG id; grants on {dag_id}_versioned + versioning schemas."),
    role: str = typer.Option("cast_api_read", help="Role to grant SELECT to."),
    profile: Profile = PROFILE_OPTION,
):
    """Grant SELECT (incl. future tables) on {dag_id}_versioned + versioning schemas to ROLE."""
    schemas = [f"{dag_id}_versioned", "versioning"]
    conn = _get_conn(profile)
    conn.autocommit = True
    with conn.cursor() as cur:
        for schema in schemas:
            print(f"Granting {role} on {schema}...")
            cur.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO {role}')
            cur.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO {role}')
            cur.execute(f'ALTER DEFAULT PRIVILEGES IN SCHEMA "{schema}" GRANT SELECT ON TABLES TO {role}')
    conn.close()
    print("Done.")


@app.command()
def size_breakdown(profile: Profile = PROFILE_OPTION):
    """Break down table sizes into heap, toast, and indexes for versioned + audit tables."""
    tables = [VERSIONED_TABLE, AUDIT_TABLE]

    conn = _get_conn(profile)
    with conn.cursor() as cur:
        for table in tables:
            schema, tname = table.split(".", 1)
            cur.execute(f"""
                SELECT
                    pg_size_pretty(pg_relation_size('{table}'))           AS heap,
                    pg_size_pretty(pg_relation_size('{table}', 'vm'))     AS visibility_map,
                    pg_size_pretty(pg_relation_size('{table}', 'fsm'))    AS free_space_map,
                    pg_size_pretty(pg_table_size('{table}')
                        - pg_relation_size('{table}'))                    AS toast,
                    pg_size_pretty(pg_indexes_size('{table}'))            AS indexes,
                    pg_size_pretty(pg_total_relation_size('{table}'))     AS total
            """)
            heap, vm, fsm, toast, indexes, total = cur.fetchone()
            print(f"\n{table}")
            print(f"  heap:    {heap}")
            print(f"  toast:   {toast}")
            print(f"  indexes: {indexes}")
            print(f"  total:   {total}")

            # Also show live vs dead tuple counts from pg_stat_user_tables.
            cur.execute(f"""
                SELECT n_live_tup, n_dead_tup, last_vacuum, last_analyze
                FROM pg_stat_user_tables
                WHERE schemaname = '{schema}' AND relname = '{tname}'
            """)
            row = cur.fetchone()
            if row:
                live, dead, last_vac, last_analyze = row
                print(f"  live tuples:  {live:,}")
                print(f"  dead tuples:  {dead:,}")
                print(f"  last vacuum:  {last_vac}")
                print(f"  last analyze: {last_analyze}")
    conn.rollback()
    conn.close()


@app.command()
def dequeue(
    before: str = typer.Argument(help="Delete entries with a pull timestamp before this datetime (YYYYMMDDTHHMM)"),
    dag_id: str = typer.Option(None, help="Filter by dag_id (default: all)"),
    dry_run: bool = typer.Option(True, help="Print matching rows without deleting"),
    profile: Profile = PROFILE_OPTION,
):
    """Delete run_queue entries with a pull timestamp (stored in report_ts_nominal) before a given datetime.

    Defaults to a dry run — pass --no-dry-run to actually delete.
    """
    ts = f"{before[:8]} {before[9:11]}:{before[11:13]}"  # YYYYMMDDTHHMM -> YYYY-MM-DD HH:MM

    conn = _get_conn(profile)
    conn.autocommit = True
    with conn.cursor() as cur:
        where = f"report_ts_nominal < '{ts}'::timestamp"
        if dag_id:
            where += f" AND dag_id = '{dag_id}'"

        cur.execute(
            f"SELECT dag_id, source, queue_key, report_ts_nominal FROM {RUN_QUEUE_TABLE} WHERE {where} ORDER BY report_ts_nominal"
        )
        rows = cur.fetchall()

        if not rows:
            print("No matching rows.")
            return

        print(f"{'DRY RUN — ' if dry_run else ''}{'Would delete' if dry_run else 'Deleting'} {len(rows)} row(s):")
        for dag, source, key, ts_val in rows:
            print(f"  {dag} / {source} / {key}  @  {ts_val}")

        if not dry_run:
            cur.execute(f"DELETE FROM {RUN_QUEUE_TABLE} WHERE {where}")
            print(f"Deleted {cur.rowcount} row(s).")
    conn.close()


# Matches dated snapshot tables like foo__2021_10_18t19_51 (underscore + 4 digits _ 2 _ 2 + 't').
SNAPSHOT_DATE_RE = re.compile(r"__(\d{4})_(\d{2})_(\d{2})t")
# Snapshot tables whose names start with these prefixes are kept (not candidates for nuke).
NUKE_KEEP_PREFIXES = ("long_",)


@app.command()
def nuke_snapshots(
    before: str = typer.Argument(..., help="Drop tables with date < YYYYMMDD"),
    schema: str = typer.Option(DAG_SCHEMA, help="Schema to scan"),
    dry_run: bool = typer.Option(True, help="Print matching tables without dropping"),
    profile: Profile = PROFILE_OPTION,
):
    """Drop dated snapshot tables in SCHEMA older than a cutoff.

    Skips tables whose names start with any NUKE_KEEP_PREFIXES (default: 'long_').
    """
    conn = _get_conn(profile)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT tablename FROM pg_tables WHERE schemaname = %s", (schema,))
            tables = [row[0] for row in cur.fetchall()]

            to_drop = []
            for table in tables:
                if table.startswith(NUKE_KEEP_PREFIXES):
                    continue
                m = SNAPSHOT_DATE_RE.search(table)
                if m and f"{m[1]}{m[2]}{m[3]}" < before:
                    to_drop.append(table)

            if not to_drop:
                typer.echo("No tables to drop.")
                return

            typer.echo(f"{'[DRY RUN] ' if dry_run else ''}Dropping {len(to_drop)} tables:")
            for table in to_drop:
                typer.echo(f"  {schema}.{table}")

            if not dry_run:
                for table in to_drop:
                    cur.execute(f'DROP TABLE IF EXISTS "{schema}"."{table}" CASCADE')
                typer.echo("Done.")
    finally:
        conn.close()


def _sftp_connect():
    import paramiko

    required = ["CLAIMS_HOST", "CLAIMS_USER", "CLAIMS_PASS"]
    missing = [k for k in required if not os.getenv(k)]
    if missing:
        typer.echo(f"Missing env vars (load them via direnv): {', '.join(missing)}", err=True)
        raise typer.Exit(1)
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    client.connect(
        hostname=os.getenv("CLAIMS_HOST"),
        port=2222,
        username=os.getenv("CLAIMS_USER"),
        password=os.getenv("CLAIMS_PASS"),
        timeout=5,
    )
    return client


@app.command()
def sftp_list(
    n: int = typer.Option(10, help="Number of recent files to show (ignored when --start-date/--end-date are set)"),
    start_date: Optional[str] = typer.Option(None, help="Show files on or after this date (YYYY-MM-DD)"),
    end_date: Optional[str] = typer.Option(None, help="Show files on or before this date (YYYY-MM-DD)"),
    source_filter: Optional[str] = typer.Option(None, "--source", help="Filter by group: inpatient or outpatient"),
):
    """List recent files on the Vendor SFTP server, with per-year counts."""
    from collections import defaultdict

    import pendulum
    from dags.delphi_claims_data.utils.claims_utils import parse_claims_ftp_filename

    if source_filter and source_filter not in ("inpatient", "outpatient"):
        typer.echo(f"--source must be 'inpatient' or 'outpatient', got '{source_filter}'")
        raise typer.Exit(1)

    client = _sftp_connect()
    sftp = client.open_sftp()
    sftp.chdir("/claims/receiving")

    parsed = []
    for f in sftp.listdir_attr():
        try:
            meta = parse_claims_ftp_filename(f)
            if meta:
                parsed.append((meta.date, meta.source, f.filename, f.st_size))
        except ValueError:
            continue
    client.close()
    parsed.sort(key=lambda x: x[0], reverse=True)

    if start_date:
        start_dt = pendulum.parse(start_date)
        parsed = [(d, s, fn, sz) for d, s, fn, sz in parsed if d >= start_dt]
    if end_date:
        end_dt = pendulum.parse(end_date)
        parsed = [(d, s, fn, sz) for d, s, fn, sz in parsed if d <= end_dt]
    if source_filter:
        parsed = [(d, s, fn, sz) for d, s, fn, sz in parsed if source_filter in s.lower()]

    display = parsed if (start_date or end_date) else parsed[:n]

    if parsed:
        print(f"Min date: {parsed[-1][0].format('YYYY-MM-DD')}  Max date: {parsed[0][0].format('YYYY-MM-DD')}")

    for date, source, filename, size in display:
        print(f"{date.format('YYYY-MM-DD HH:mm')}  {source:30s}  {size:>12,}  {filename}")
    print(f"\nShowing {len(display)} of {len(parsed)} matched files")

    seen = set()
    counts: dict = defaultdict(lambda: defaultdict(int))
    for date, source, filename, _ in parsed:
        key = (source, date.format("YYYY-MM-DDTHH:mm"))
        if key in seen:
            continue
        seen.add(key)
        group = "inpatient" if "inpatient" in source.lower() else "outpatient"
        counts[date.year][group] += 1

    print("\nFiles per year per group (chunks deduplicated):")
    for year in sorted(counts):
        parts = "  ".join(f"{g}: {counts[year][g]}" for g in sorted(counts[year]))
        print(f"  {year}  {parts}")


@app.command()
def sftp_download(filename: str = typer.Argument(help="Filename to download from /claims/receiving")):
    """Download a single file from the Vendor SFTP server."""
    client = _sftp_connect()
    sftp = client.open_sftp()
    sftp.chdir("/claims/receiving")
    sftp.get(filename, filename)
    client.close()
    print(f"Downloaded {filename}")


@app.command()
def sftp_list_date(date_str: str = typer.Argument(help="Date to list files for (YYYY-MM-DD)")):
    """List Vendor SFTP files for a specific date."""
    import pendulum
    from dags.delphi_claims_data.utils.claims_utils import parse_claims_ftp_filename

    target_date = pendulum.from_format(date_str, "YYYY-MM-DD")
    client = _sftp_connect()
    sftp = client.open_sftp()
    sftp.chdir("/claims/receiving")

    matches = []
    for f in sftp.listdir_attr():
        try:
            meta = parse_claims_ftp_filename(f)
            if meta and meta.date.date() == target_date.date():
                matches.append((meta.date, meta.source, f.filename, f.st_size))
        except ValueError:
            continue
    client.close()
    matches.sort(key=lambda x: x[0])

    for date, source, fname, size in matches:
        print(f"{date.format('YYYY-MM-DD HH:mm')}  {source:30s}  {size:>12,}  {fname}")
    print(f"\n{len(matches)} file(s) on {date_str}")


PARQUET_SORT_ORDERS: dict[str, str | None] = {
    "unsorted": None,
    "week_end": "week_end",
    "trend_source, week_end": "trend_source, week_end",
    "trend_source, geography, week_end": "trend_source, geography, week_end",
    "trend_source, county, week_end": "trend_source, county, week_end",
    "trend_source, week_end, county": "trend_source, week_end, county",
    "week_end, trend_source, county": "week_end, trend_source, county",
    "county, week_end": "county, week_end",
    "fips, week_end": "fips, week_end",
}


@app.command()
def parquet_sort_bench(
    s3_uri: str = typer.Option(
        "s3://localdev/nssp/20250613/github_20250613T191332.csv.gz",
        help="Source CSV URI (read via duckdb httpfs / S3).",
    ),
    s3_endpoint: str = typer.Option("localhost:9000", help="S3-compatible endpoint (default: local minio)."),
    s3_key: str = typer.Option("localdev", help="S3 access key."),
    s3_secret: str = typer.Option("localdev4321!", help="S3 secret."),
    s3_use_ssl: bool = typer.Option(False, help="Use SSL against the S3 endpoint."),
):
    """Compare Parquet file sizes under different sort orders (NSSP CSV source, DuckDB)."""
    import tempfile

    import duckdb

    conn = duckdb.connect(":memory:")
    conn.execute(f"""
        CREATE SECRET aws_secret (
            TYPE S3,
            KEY_ID '{s3_key}',
            SECRET '{s3_secret}',
            ENDPOINT '{s3_endpoint}',
            URL_STYLE 'path',
            USE_SSL {str(s3_use_ssl).lower()}
        );
    """)

    conn.execute(f"""
        CREATE TABLE raw AS
        SELECT
            ari_threshold_classification,
            county,
            covid_threshold_classification,
            ed_trends_ari,
            ed_trends_covid,
            ed_trends_influenza,
            ed_trends_rsv,
            fips,
            geography,
            hsa,
            hsa_counties,
            hsa_nci_id,
            influenza_threshold_classification,
            TRY_CAST(percent_visits_ari AS DOUBLE) AS percent_visits_ari,
            TRY_CAST(percent_visits_covid AS DOUBLE) AS percent_visits_covid,
            TRY_CAST(percent_visits_influenza AS DOUBLE) AS percent_visits_influenza,
            TRY_CAST(percent_visits_rsv AS DOUBLE) AS percent_visits_rsv,
            rsv_threshold_classification,
            trend_source,
            TRY_CAST(week_end AS DATE) AS week_end,
        FROM read_csv('{s3_uri}', all_varchar=true)
    """)
    row_count = conn.execute("SELECT count(*) FROM raw").fetchone()[0]
    col_names = [desc[0] for desc in conn.execute("SELECT * FROM raw LIMIT 0").description]
    print(f"Loaded {row_count:,} rows, columns: {col_names}\n")

    results: list[tuple[str, int]] = []
    with tempfile.TemporaryDirectory() as tmpdir:
        for label, order_by in PARQUET_SORT_ORDERS.items():
            out = Path(tmpdir) / f"{label.replace(', ', '_')}.parquet"
            if order_by:
                query = f"COPY (SELECT * FROM raw ORDER BY {order_by}) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            else:
                query = f"COPY raw TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            conn.execute(query)
            results.append((label, out.stat().st_size))

    results.sort(key=lambda x: x[1])
    best = results[0][1]
    print(f"{'Sort order':<50} {'Size':>12} {'vs best':>10}")
    print("-" * 74)
    for label, size in results:
        print(f"{label:<50} {size:>10,} B {size / best:>9.2f}x")


@app.command()
def count_lines(filename: str = typer.Argument(help="Path to a gzip file")):
    """Count lines in a gzip file (sanity-check that it isn't corrupted)."""
    row_count = 0
    with gzip.open(filename, "rt") as f:
        for _ in f:
            row_count += 1
    print(f"{filename}: {row_count} lines (including header), not corrupted")


DAG_PROCESSOR_SERVICE = "dag-processor"

# Airflow metadata DB — exposed on localhost:5432 by the local compose.
AIRFLOW_META_DSN = dict(host="localhost", port=5432, user="postgres", password="postgres", dbname="postgres")


# Profile -> (aws credentials profile name, S3 bucket).
# aws_profile=None means "use default IAM creds" (after clearing AWS_* env vars);
# local goes to minio (see _aws_session).
PROFILE_AWS: dict[Profile, tuple[str | None, str]] = {
    Profile.local: (None, "localdev"),
    Profile.dev: ("delphi-etl-development", "delphi-source-stash-test"),
    Profile.prod: ("delphi-etl-production", "delphi-data-ops-s3-production"),
}

# AWS_* env vars that .envrc / direnv tend to inject; we clear them for dev/prod so boto3
# falls back to the default IAM creds in ~/.aws/credentials.
AWS_ENV_VARS_TO_CLEAR = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_ENDPOINT_URL",
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
)

# Local minio creds — match docker-compose.override.yml and parquet_sort_bench defaults.
LOCAL_MINIO_ENDPOINT = "http://localhost:9000"
LOCAL_MINIO_KEY = "localdev"
LOCAL_MINIO_SECRET = "localdev4321!"


@contextlib.contextmanager
def _aws_session(profile: Profile):
    """Yield (boto3.Session, s3_client, bucket) for PROFILE.

    For non-local profiles, AWS_* env vars are cleared so boto3 reads ~/.aws/credentials.
    For local, the s3 client is wired against minio (endpoint + creds).
    The Session is yielded too for callers that need raw credentials (e.g. polars storage_options).
    """
    import boto3

    aws_profile, bucket = PROFILE_AWS[profile]
    env_backup: dict[str, str | None] = {}
    if profile != Profile.local:
        env_backup = {k: os.environ.pop(k, None) for k in AWS_ENV_VARS_TO_CLEAR}
    try:
        session = boto3.Session(profile_name=aws_profile) if aws_profile else boto3.Session()
        if profile == Profile.local:
            client = session.client(
                "s3",
                endpoint_url=LOCAL_MINIO_ENDPOINT,
                aws_access_key_id=LOCAL_MINIO_KEY,
                aws_secret_access_key=LOCAL_MINIO_SECRET,
            )
        else:
            client = session.client("s3")
        yield session, client, bucket
    finally:
        for k, v in env_backup.items():
            if v is not None:
                os.environ[k] = v


@app.command()
def list_delphi_buckets(
    prefix: str = typer.Argument("", help="Key prefix to list under the bucket."),
    profile: Profile = PROFILE_OPTION,
):
    """List objects in the delphi S3 bucket for the chosen profile.

    See PROFILE_AWS for the profile -> (aws credentials profile, bucket) map.
    Non-local profiles clear AWS_* env vars so boto3 reads ~/.aws/credentials.
    """
    with _aws_session(profile) as (_session, s3, bucket):
        aws_profile, _ = PROFILE_AWS[profile]
        label = f"[aws:{aws_profile}] " if aws_profile else ""
        print(f"{label}Listing s3://{bucket}/{prefix}")
        paginator = s3.get_paginator("list_objects_v2")
        total = 0
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents") or []:
                ts = obj["LastModified"].strftime("%Y-%m-%d %H:%M")
                print(f"  {ts}  {obj['Size']:>14,}  {obj['Key']}")
                total += 1
        print(f"\n{total} object(s).")


@app.command()
def check_buildnumber(
    directory: Path = typer.Argument(..., help="Directory of *.csv.gz files to scan."),
):
    """Print n_unique(buildnumber) for each csv.gz in DIRECTORY (case-insensitive column)."""
    import polars as pl

    files = sorted(Path(directory).glob("*.csv.gz"))
    if not files:
        typer.echo(f"No .csv.gz files in {directory}", err=True)
        raise typer.Exit(1)
    for file in files:
        df = pl.read_csv(file, schema_overrides={"hsa_nci_id": pl.Utf8, "fips": pl.Utf8})
        col = next((c for c in df.columns if c.lower() == "buildnumber"), None)
        if col:
            print(f"{file.name} {df.n_unique(col)}")
        else:
            print(f"{file.name} No buildnumber column")


@app.command()
def read_s3_file(
    key: str = typer.Argument(..., help="S3 key (or full s3:// URI). Parquet/CSV/CSV.gz dispatched by extension."),
    profile: Profile = PROFILE_OPTION,
    schema: bool = typer.Option(False, "--schema", help="Print schema only."),
):
    """Read a CSV/CSV.gz/Parquet from the profile's S3 bucket via polars."""
    import polars as pl

    _, bucket = PROFILE_AWS[profile]
    uri = key if key.startswith("s3://") else f"s3://{bucket}/{key}"

    lower = uri.lower()
    if lower.endswith(".parquet"):
        reader = pl.read_parquet
    elif lower.endswith(".csv") or lower.endswith(".csv.gz"):
        # Eager read_csv falls back to fsspec for cloud URIs; scan_csv reads
        # cloud storage natively via object_store, matching read_parquet.
        reader = lambda src, **kw: pl.scan_csv(src, **kw).collect()  # noqa: E731
    else:
        typer.echo(f"Unsupported extension for {uri}", err=True)
        raise typer.Exit(1)

    if profile == Profile.local:
        df = reader(uri, storage_options={"endpoint_url": LOCAL_MINIO_ENDPOINT})
    else:
        # The read must happen inside _aws_session: it clears AWS_ENDPOINT_URL
        # (local minio) from the env, which object_store would otherwise pick up.
        with _aws_session(profile) as (session, _client, _bucket):
            creds = session.get_credentials().get_frozen_credentials()
            storage_options = {
                "aws_access_key_id": creds.access_key,
                "aws_secret_access_key": creds.secret_key,
                "aws_region": session.region_name or "us-east-1",
            }
            if creds.token:
                storage_options["aws_session_token"] = creds.token
            df = reader(uri, storage_options=storage_options)
    print(df.schema if schema else df)


@app.command()
def s3_download(
    key: str = typer.Argument(..., help="S3 key (under the profile's bucket)."),
    local_path: Path = typer.Argument(..., help="Local destination file."),
    profile: Profile = PROFILE_OPTION,
):
    """Download S3_KEY from the profile's bucket to LOCAL_PATH."""
    with _aws_session(profile) as (_session, s3, bucket):
        s3.download_file(bucket, key, str(local_path))
        print(f"Downloaded s3://{bucket}/{key} -> {local_path}")


@app.command()
def s3_upload(
    local_path: Path = typer.Argument(..., help="Local source file."),
    key: str = typer.Argument(..., help="S3 key (under the profile's bucket)."),
    profile: Profile = PROFILE_OPTION,
):
    """Upload LOCAL_PATH to S3_KEY in the profile's bucket."""
    with _aws_session(profile) as (_session, s3, bucket):
        s3.upload_file(str(local_path), bucket, key)
        print(f"Uploaded {local_path} -> s3://{bucket}/{key}")


@app.command()
def s3_list_keys(
    pattern: str = typer.Argument(..., help="Prefix or glob-like pattern (e.g. nssp/*/*)."),
    profile: Profile = PROFILE_OPTION,
):
    """List S3 keys under the profile's bucket, optionally filtered by a fnmatch pattern."""
    import fnmatch

    with _aws_session(profile) as (_session, s3, bucket):
        literal_prefix = pattern.split("*", 1)[0] if "*" in pattern else pattern
        is_glob = any(c in pattern for c in "*?[")
        paginator = s3.get_paginator("list_objects_v2")
        total = 0
        for page in paginator.paginate(Bucket=bucket, Prefix=literal_prefix):
            for obj in page.get("Contents") or []:
                key = obj["Key"]
                if is_glob and not fnmatch.fnmatch(key, pattern):
                    continue
                print(key)
                total += 1
        print(f"\n{total} key(s).", file=sys.stderr)


# ---------------------------------------------------------------------------
# S3 sync — a small rsync-like primitive over the profile system. Endpoints are
# either a local path or "<profile>:<prefix>" (e.g. prod:geomap/).
# ---------------------------------------------------------------------------
def _parse_s3_location(loc: str) -> tuple[Optional[Profile], str]:
    """Parse a sync endpoint: '<profile>:<prefix>' -> (Profile, prefix); else (None, local_path)."""
    head, sep, tail = loc.partition(":")
    if sep:
        with contextlib.suppress(ValueError):
            return Profile(head), tail
    return None, loc


def _norm_prefix(prefix: str) -> str:
    """Normalize an S3 prefix to '' or a trailing-slash 'dir/' form for key joining."""
    prefix = prefix.lstrip("/")
    if prefix and not prefix.endswith("/"):
        prefix += "/"
    return prefix


def _remote_objects(client, bucket: str, prefix: str) -> dict[str, dict]:
    """Return {key: object_summary} for every object under PREFIX."""
    out: dict[str, dict] = {}
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents") or []:
            out[obj["Key"]] = obj
    return out


def _local_md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _gz_content_md5(fh) -> str:
    """md5 of the decompressed bytes of a gzip stream."""
    h = hashlib.md5()
    with gzip.GzipFile(fileobj=fh) as gz:
        for chunk in iter(lambda: gz.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _differs(local_path: Path, remote_obj: Optional[dict], fetch=None) -> bool:
    """True if LOCAL_PATH should be (re)transferred vs REMOTE_OBJ (missing/size/ETag mismatch).

    For .gz keys whose size matches but ETag does not, FETCH(key) -> file-like is
    used to compare decompressed content, since re-gzipping the same bytes changes
    the header (and hence the ETag) without changing the data.
    """
    if remote_obj is None or not local_path.exists():
        return True
    if remote_obj["Size"] != local_path.stat().st_size:
        return True
    etag = remote_obj["ETag"].strip('"')
    # Multipart ETags aren't a plain md5 of the object, and the part size that
    # produced them isn't recoverable — fall back to the size match above (same
    # heuristic `aws s3 sync` uses when it can't compare content).
    if "-" in etag:
        return False
    if _local_md5(local_path) == etag:
        return False
    if fetch is None or not remote_obj["Key"].endswith(".gz"):
        return True
    with open(local_path, "rb") as fh:
        local_hash = _gz_content_md5(fh)
    return _gz_content_md5(fetch(remote_obj["Key"])) != local_hash


def _s3_fetcher(client, bucket: str):
    """Return fetch(key) -> streaming body for _differs' content comparison."""
    return lambda key: client.get_object(Bucket=bucket, Key=key)["Body"]


# Per-file upload-sync actions. add/update both transfer; splitting them lets the
# --by-dir view flag *changed* files (surprising in a raw archive) apart from new ones.
SYNC_ACTIONS = ("add", "update", "skip", "delete")


def _plan_sync_up(
    files: list[Path], base: Path, prefix: str, remote: dict[str, dict], *, delete: bool, fetch=None
) -> list[tuple[str, str, Optional[Path]]]:
    """Reconcile local FILES against REMOTE into a [(key, action, local_path)] plan.

    action is one of add (new key), update (key exists, content differs), skip
    (identical), delete (remote key with no local counterpart; only when delete).
    """
    plan: list[tuple[str, str, Optional[Path]]] = []
    wanted: set[str] = set()
    for f in sorted(files):
        key = prefix + f.relative_to(base).as_posix()
        wanted.add(key)
        obj = remote.get(key)
        if obj is None:
            plan.append((key, "add", f))
        elif _differs(f, obj, fetch):
            plan.append((key, "update", f))
        else:
            plan.append((key, "skip", f))
    if delete:
        for key in sorted(set(remote) - wanted):
            plan.append((key, "delete", None))
    return plan


def _render_sync_plan(plan: list[tuple[str, str, Optional[Path]]], *, by_dir: bool) -> None:
    """Print the plan: streaming (transfers first, deletes last) or grouped by directory."""
    if not by_dir:
        for key, action, _ in plan:
            verb = "upload" if action in ("add", "update") else action
            print(f"  {verb:6} {key}")
        return
    groups: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for key, action, _ in plan:
        directory, _, name = key.rpartition("/")
        groups[directory].append((name, action))
    for directory in sorted(groups):
        rows = sorted(groups[directory])
        counts = Counter(a for _, a in rows)
        summary = " ".join(f"{a}={counts[a]}" for a in SYNC_ACTIONS if counts[a])
        print(f"\n{directory}/  ({summary})")
        for name, action in rows:
            print(f"  {action:7} {name}")


def _sync_up(
    src: Path, patterns: list[str], profile: Profile, prefix: str, *, delete: bool, dry_run: bool, by_dir: bool = False
) -> None:
    """Sync a local file/dir up to PROFILE's bucket under PREFIX."""
    if src.is_file():
        files, base = [src], src.parent
    elif src.is_dir():
        files = sorted({f for pat in patterns for f in src.glob(pat) if f.is_file()})
        base = src
    else:
        typer.echo(f"No such file or directory: {src}", err=True)
        raise typer.Exit(1)

    prefix = _norm_prefix(prefix)
    with _aws_session(profile) as (_s, client, bucket):
        remote = _remote_objects(client, bucket, prefix)
        plan = _plan_sync_up(files, base, prefix, remote, delete=delete, fetch=_s3_fetcher(client, bucket))
        _render_sync_plan(plan, by_dir=by_dir)
        counts = Counter(a for _, a, _ in plan)
        print("\n  " + "  ".join(f"{a}={counts[a]}" for a in SYNC_ACTIONS))
        if dry_run:
            return
        for key, action, local in plan:
            if action in ("add", "update"):
                print(f"  -> upload {key}")
                client.upload_file(str(local), bucket, key)
            elif action == "delete":
                print(f"  -> delete {key}")
                client.delete_object(Bucket=bucket, Key=key)


def _sync_down(profile: Profile, prefix: str, dest: Path, *, delete: bool, dry_run: bool) -> None:
    """Sync PROFILE's bucket PREFIX down to local DEST directory."""
    prefix = _norm_prefix(prefix)
    with _aws_session(profile) as (_s, client, bucket):
        remote = _remote_objects(client, bucket, prefix)
        wanted: set[Path] = set()
        for key, obj in sorted(remote.items()):
            rel = key[len(prefix) :]
            if not rel or key.endswith("/"):  # the prefix placeholder, or a zero-byte dir marker
                continue
            target = dest / rel
            wanted.add(target)
            if _differs(target, obj, _s3_fetcher(client, bucket)):
                print(f"  download {key} -> {target}")
                if not dry_run:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    client.download_file(bucket, key, str(target))
            else:
                print(f"  skip     {key}")
        if delete and dest.is_dir():
            for f in dest.rglob("*"):
                if f.is_file() and f not in wanted:
                    print(f"  delete   {f}")
                    if not dry_run:
                        f.unlink()


def _sync_across(src: Profile, src_prefix: str, dst: Profile, dst_prefix: str, *, delete: bool, dry_run: bool) -> None:
    """Sync one bucket prefix to another.

    Within one bucket each object is a server-side copy. Across buckets it is staged
    through a temp file, since the two profiles have separate credentials.
    """
    import tempfile

    src_prefix, dst_prefix = _norm_prefix(src_prefix), _norm_prefix(dst_prefix)
    with _aws_session(src) as (_s, src_client, src_bucket):
        src_objs = _remote_objects(src_client, src_bucket, src_prefix)
        with _aws_session(dst) as (_s2, dst_client, dst_bucket):
            same_bucket = src_bucket == dst_bucket
            if same_bucket and (dst_prefix.startswith(src_prefix) or src_prefix.startswith(dst_prefix)):
                typer.echo(f"{src_prefix!r} and {dst_prefix!r} overlap in one bucket.", err=True)
                raise typer.Exit(1)
            dst_objs = _remote_objects(dst_client, dst_bucket, dst_prefix)
            wanted: set[str] = set()
            for key, obj in sorted(src_objs.items()):
                rel = key[len(src_prefix) :]
                if not rel or key.endswith("/"):  # the prefix placeholder, or a zero-byte dir marker
                    continue
                dst_key = dst_prefix + rel
                wanted.add(dst_key)
                existing = dst_objs.get(dst_key)
                if existing and existing["Size"] == obj["Size"] and existing["ETag"] == obj["ETag"]:
                    print(f"  skip   {dst_key}")
                    continue
                print(f"  copy   {key} -> {dst_key}")
                if dry_run:
                    continue
                if same_bucket:
                    dst_client.copy({"Bucket": src_bucket, "Key": key}, dst_bucket, dst_key)
                else:
                    with tempfile.NamedTemporaryFile() as tmp:
                        src_client.download_file(src_bucket, key, tmp.name)
                        dst_client.upload_file(tmp.name, dst_bucket, dst_key)
            if delete:
                for key in sorted(set(dst_objs) - wanted):
                    print(f"  delete {key}")
                    if not dry_run:
                        dst_client.delete_object(Bucket=dst_bucket, Key=key)


@app.command()
def s3_sync(
    source: str = typer.Argument(..., help="Local path or '<profile>:<prefix>' (e.g. prod:geomap/)."),
    dest: str = typer.Argument(..., help="Local path or '<profile>:<prefix>'."),
    pattern: list[str] = typer.Option(
        ["**/*"],
        "--pattern",
        help="Glob(s) applied when SOURCE is a local dir; repeat the flag. Recursive by default ('**/*').",
    ),
    delete: bool = typer.Option(False, help="Delete destination entries with no source counterpart (rsync --delete)."),
    by_dir: bool = typer.Option(
        False,
        "--by-dir",
        help="Group the plan by directory, tagging each file add/update/skip/delete (local->bucket uploads only).",
    ),
    dry_run: bool = typer.Option(True, help="Plan only. Pass --no-dry-run to apply."),
):
    """Sync files between a local directory and/or profile buckets.

    Each of SOURCE and DEST is either a local path or '<profile>:<prefix>'.
    Supersedes the old mirror_key (bucket->bucket) by also handling local<->bucket.
    Transfers only changed objects (size + md5/ETag; for .gz keys with a size match
    but ETag mismatch, the decompressed content is compared); --delete prunes extras.
    --by-dir regroups an upload plan per directory so you can see, per snapshot
    date, exactly what is added/updated/skipped/deleted. Defaults to a dry run;
    pass --no-dry-run to apply.
    """
    src_profile, src_loc = _parse_s3_location(source)
    dst_profile, dst_loc = _parse_s3_location(dest)

    print(f"{'[DRY RUN] ' if dry_run else ''}{source} -> {dest}")
    if src_profile is None and dst_profile is None:
        typer.echo("At least one of SOURCE/DEST must be a '<profile>:<prefix>' S3 location.", err=True)
        raise typer.Exit(1)
    if by_dir and src_profile is not None:
        typer.echo("--by-dir applies to local->bucket uploads only; ignoring for this direction.", err=True)
    if src_profile is None:
        _sync_up(Path(src_loc), pattern, dst_profile, dst_loc, delete=delete, dry_run=dry_run, by_dir=by_dir)
    elif dst_profile is None:
        _sync_down(src_profile, src_loc, Path(dst_loc), delete=delete, dry_run=dry_run)
    else:
        _sync_across(src_profile, src_loc, dst_profile, dst_loc, delete=delete, dry_run=dry_run)
    print("\n(Dry run — nothing changed.)" if dry_run else "\nDone.")


# ---------------------------------------------------------------------------
# Raw-file manifests — renames and deletes recorded as a CSV in tools/raw_fixes/
# (action, key, new_key, size, md5, reason) and applied to a bucket or a local
# mirror. See docs/REPORT_TIME.md, "Fixing raw file timestamps".
# ---------------------------------------------------------------------------
class _LocalStore:
    """A local directory laid out like the bucket (e.g. _local/prod_bucket_mirror)."""

    def __init__(self, root: Path):
        self.root = root

    def stat(self, keys: set[str]) -> dict[str, tuple[int, str]]:
        """{key: (size, md5)} for the KEYS that exist."""
        return {k: (p.stat().st_size, _local_md5(p)) for k in keys if (p := self.root / k).is_file()}

    def rename(self, key: str, new_key: str) -> None:
        (self.root / new_key).parent.mkdir(parents=True, exist_ok=True)
        (self.root / key).rename(self.root / new_key)

    def delete(self, key: str) -> None:
        (self.root / key).unlink()


class _S3Store:
    """A profile's bucket. A rename is a server-side copy followed by a delete."""

    def __init__(self, client, bucket: str):
        self.client, self.bucket = client, bucket

    def stat(self, keys: set[str]) -> dict[str, tuple[int, str]]:
        """{key: (size, ETag)} for the KEYS that exist. Multipart ETags contain a '-'."""
        out = {}
        for prefix in sorted({k.split("/", 1)[0] + "/" for k in keys}):
            for key, obj in _remote_objects(self.client, self.bucket, prefix).items():
                if key in keys:
                    out[key] = (obj["Size"], obj["ETag"].strip('"'))
        return out

    def rename(self, key: str, new_key: str) -> None:
        self.client.copy({"Bucket": self.bucket, "Key": key}, self.bucket, new_key)
        self.client.delete_object(Bucket=self.bucket, Key=key)

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=key)


def _matches(found: tuple[int, str] | None, size: int, md5: str) -> bool:
    """True when FOUND is the object the manifest row describes (size, and md5 unless multipart)."""
    return found is not None and found[0] == size and ("-" in found[1] or found[1] == md5)


def _plan_manifest(rows: list[dict], found: dict[str, tuple[int, str]], *, allow_missing: bool) -> list[tuple[str, dict]]:
    """Classify each row as do, done, missing or error. Done rows make a rerun safe."""
    plan = []
    for row in rows:
        size, md5 = int(row["size"]), row["md5"]
        src, dst = found.get(row["key"]), found.get(row["new_key"]) if row["new_key"] else None
        if row["action"] not in ("rename", "delete"):
            status = "error: unknown action"
        elif src is not None and not _matches(src, size, md5):
            status = "error: object changed since the manifest was written"
        elif row["action"] == "delete":
            status = "do" if src else "done"
        elif src and dst:
            status = "error: both key and new_key exist"
        elif src:
            status = "do"
        elif _matches(dst, size, md5):
            status = "done"
        elif dst:
            status = "error: new_key exists with other content"
        else:
            status = "missing" if allow_missing else "error: key not found"
        plan.append((status, row))
    return plan


@app.command()
def s3_apply_manifest(
    manifest: Path = typer.Argument(..., help="Manifest CSV, e.g. tools/raw_fixes/2026-10-13_nhsn_stamps.csv."),
    target: str = typer.Argument(..., help="Local bucket root (e.g. _local/prod_bucket_mirror) or '<profile>:'."),
    allow_missing: bool = typer.Option(False, help="Skip rows whose key isn't at TARGET, e.g. in a partial mirror."),
    dry_run: bool = typer.Option(True, help="Plan only. Pass --no-dry-run to apply."),
):
    """Apply a raw-file manifest of renames and deletes to a bucket or a local mirror.

    Every row is checked before anything changes. A key must still have the size and
    md5 the manifest recorded, so the change only touches the files the generator
    looked at. Rows already applied count as done, so a rerun is safe.
    """
    with open(manifest, newline="") as fh:
        rows = list(csv.DictReader(fh))
    profile, loc = _parse_s3_location(target)

    with contextlib.ExitStack() as stack:
        if profile is None:
            store = _LocalStore(Path(loc))
        else:
            _s, client, bucket = stack.enter_context(_aws_session(profile))
            store = _S3Store(client, bucket)
        found = store.stat({r["key"] for r in rows} | {r["new_key"] for r in rows if r["new_key"]})
        plan = _plan_manifest(rows, found, allow_missing=allow_missing)

        for status, row in plan:
            arrow = f" -> {row['new_key']}" if row["new_key"] else ""
            print(f"  {status:8} {row['action']:6} {row['key']}{arrow}")
        counts = Counter(s.split(":")[0] for s, _ in plan)
        print("\n  " + "  ".join(f"{s}={counts[s]}" for s in ("do", "done", "missing", "error")))
        if counts["error"]:
            typer.echo("Errors found; nothing changed.", err=True)
            raise typer.Exit(1)
        if dry_run:
            print("\n(Dry run — nothing changed.)")
            return
        for status, row in plan:
            if status != "do":
                continue
            if row["action"] == "rename":
                store.rename(row["key"], row["new_key"])
            else:
                store.delete(row["key"])
        print(f"\nApplied {counts['do']} change(s).")


CROSSWALK_DIR = Path(__file__).parents[1] / "tests" / "data" / "full" / "geomap"
CROSSWALK_KEY_PREFIX = "geomap"
# Only the geomap DAG's build inputs — never the parquet outputs the DAG writes
# in-bucket (it overwrites those itself), nor the stale/derived files alongside them.
CROSSWALK_PATTERNS = ["geocorr_*.csv", "geocorr_*.csv.gz", "census_regions_divisions.csv"]
CROSSWALK_BACKUP_DIR = Path(__file__).parent / "geomap_backups"


CROSSWALK_DOWNLOAD_PROFILE = Profile.dev


@app.command()
def crosswalk_sync(
    download: bool = typer.Option(
        False,
        "--download/--upload",
        help="Direction. Default uploads local inputs to buckets; --download pulls a bucket's prefix into DIRECTORY.",
    ),
    directory: Path = typer.Option(CROSSWALK_DIR, help="Local directory of crosswalk files."),
    prefix: str = typer.Option(CROSSWALK_KEY_PREFIX, help="Key prefix under each bucket."),
    pattern: list[str] = typer.Option(
        CROSSWALK_PATTERNS, "--pattern", help="Glob pattern(s); upload only. Repeat the flag for multiple."
    ),
    profile: list[Profile] = typer.Option(
        None,
        "--profile",
        help=(
            "Profile(s); repeat the flag. Upload default: every non-local profile. "
            f"Download default: {CROSSWALK_DOWNLOAD_PROFILE.value} (single source)."
        ),
    ),
    delete: bool = typer.Option(False, help="Prune destination entries under the prefix with no source counterpart."),
    backup: bool = typer.Option(True, help="On upload, back up each bucket's prefix under geomap_backups/ first."),
    dry_run: bool = typer.Option(True, help="Plan only. Pass --no-dry-run to apply."),
):
    """Sync the geomap crosswalk inputs between the local dir and the delphi S3 buckets.

    Upload (default): fan the DAG's build inputs (raw geocorr_* exports +
    census_regions_divisions.csv — never the parquet outputs the DAG overwrites
    in-bucket) out to every non-local profile, backing up each remote prefix to
    geomap_backups/ first.

    Download (--download): pull the *entire* prefix (inputs, parquets, sources/)
    from a single profile (default dev) down into DIRECTORY, creating
    it if needed. The --pattern filter applies to uploads only.

    Both directions use the shared, diff-based s3_sync core. Defaults to a dry
    run; pass --no-dry-run to apply.
    """
    if download:
        if len(profile) > 1:
            typer.echo("Download pulls from a single profile; pass at most one --profile.", err=True)
            raise typer.Exit(1)
        src = profile[0] if profile else CROSSWALK_DOWNLOAD_PROFILE
        _, bucket = PROFILE_AWS[src]
        print(f"{'[DRY RUN] ' if dry_run else ''}s3://{bucket}/{_norm_prefix(prefix)} -> {directory}/")
        directory.mkdir(parents=True, exist_ok=True)
        _sync_down(src, prefix, directory, delete=delete, dry_run=dry_run)
        print("\n(Dry run — nothing downloaded.)" if dry_run else "\nDownload complete.")
        return

    targets = profile or [p for p in Profile if p != Profile.local]
    timestamp = datetime.datetime.now().strftime("%Y%m%dT%H%M%S")

    for p in targets:
        aws_profile, bucket = PROFILE_AWS[p]
        label = f"[aws:{aws_profile}] " if aws_profile else ""
        print(f"\n{'[DRY RUN] ' if dry_run else ''}{label}{p.value} -> s3://{bucket}/{_norm_prefix(prefix)}")
        if backup:
            backup_dir = CROSSWALK_BACKUP_DIR / f"{p.value}_{timestamp}"
            print(f"  backup -> {backup_dir}/")
            _sync_down(p, prefix, backup_dir, delete=False, dry_run=dry_run)
        _sync_up(directory, pattern, p, prefix, delete=delete, dry_run=dry_run)

    print("\n(Dry run — nothing uploaded.)" if dry_run else "\nUpload complete.")


ASTRO_BASE_URL = "https://cmdhym5wh1gmf01nbj7h2af1m.1m.astronomer.run/d7h2af1m"


@app.command()
def astro_task_timings(
    dag_id: str = typer.Argument(..., help="DAG ID (e.g. claims_data, nssp)"),
    task_id: str = typer.Argument(..., help="Fully qualified task ID (dot-separated for task groups)"),
    limit: int = typer.Option(100, help="Page limit"),
):
    """Fetch task instance timings across all DAG runs from the Astronomer deployment.

    Requires ASTRO_FORECASTING_DEPLOY_TOKEN in the environment.
    """
    import json

    import httpx

    token = os.getenv("ASTRO_FORECASTING_DEPLOY_TOKEN")
    if not token:
        typer.echo("Missing ASTRO_FORECASTING_DEPLOY_TOKEN in env (load it via direnv)", err=True)
        raise typer.Exit(1)

    r = httpx.get(
        f"{ASTRO_BASE_URL}/api/v2/dags/{dag_id}/dagRuns/~/taskInstances/~",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        params={"task_id": task_id, "page_limit": limit},
        timeout=60,
    )
    r.raise_for_status()
    print(json.dumps(r.json(), indent=2))


@app.command()
def read_postgres_queries(profile: Profile = PROFILE_OPTION):
    """Show non-idle queries on the target Postgres (wait events, duration, truncated SQL)."""
    conn = _get_conn(profile)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT pid, state, wait_event_type, wait_event,
                       now() - query_start AS duration,
                       left(query, 120) AS query
                FROM pg_stat_activity
                WHERE state != 'idle' AND pid != pg_backend_pid()
                ORDER BY duration DESC
            """)
            rows = cur.fetchall()
            if not rows:
                print("No non-idle queries.")
                return
            print(f"{'pid':>7}  {'state':<10}  {'wait':<25}  {'duration':>12}  query")
            for pid, state, wet, we, dur, q in rows:
                wait = f"{wet or '-'}:{we or '-'}"
                print(f"{pid:>7}  {state:<10}  {wait:<25}  {str(dur):>12}  {q}")
    finally:
        conn.close()


@app.command()
def execute_on_postgres(
    sql: str = typer.Argument(..., help="SQL to execute. Pass '-' to read from stdin."),
    profile: Profile = PROFILE_OPTION,
    write: bool = typer.Option(False, "--write", help="Commit instead of rolling back (required for DDL/DML)."),
):
    """Execute arbitrary SQL on the target Postgres and print results.

    Read-only by default (rolls back). Pass --write to commit.
    """
    if sql == "-":
        sql = sys.stdin.read()
    conn = _get_conn(profile)
    if write:
        conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            # Surface WARNINGs (e.g. non-owner VACUUM/ANALYZE silently skips the table).
            for notice in conn.notices:
                typer.echo(notice.rstrip(), err=True)
            if cur.description is None:
                print(f"{cur.rowcount} row(s) affected.")
                return
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
            if not rows:
                print("(no rows)")
                return
            widths = [max(len(str(c)), max((len(str(r[i])) for r in rows), default=0)) for i, c in enumerate(cols)]
            fmt = "  ".join(f"{{:<{w}}}" for w in widths)
            print(fmt.format(*cols))
            print("  ".join("-" * w for w in widths))
            for row in rows:
                print(fmt.format(*[str(v) for v in row]))
    finally:
        if not write:
            conn.rollback()
        conn.close()


@app.command()
def kill_postgres_queries(
    profile: Profile = PROFILE_OPTION,
    pid: int = typer.Option(None, help="Kill only this specific PID."),
    like: str = typer.Option(None, help="Only kill queries whose text matches this LIKE pattern."),
    dry_run: bool = typer.Option(True, help="Print matching queries without killing."),
):
    """Terminate all active (non-idle) queries on the target Postgres.

    Skips pg_backend_pid() and queries mentioning pg_stat_activity (self-introspection).
    """
    conn = _get_conn(profile)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            where = "state = 'active' AND pid != pg_backend_pid() AND query NOT LIKE '%%pg_stat_activity%%'"
            params: tuple = ()
            if pid:
                where += " AND pid = %s"
                params = (pid,)
            elif like:
                where += " AND query LIKE %s"
                params = (like,)
            cur.execute(
                f"SELECT pid, now() - query_start AS duration, left(query, 120) FROM pg_stat_activity "
                f"WHERE {where} ORDER BY duration DESC",
                params,
            )
            rows = cur.fetchall()
            if not rows:
                print("No active queries to kill.")
                return
            print(
                f"{'[DRY RUN] ' if dry_run else ''}Targeting {len(rows)} active quer{'y' if len(rows) == 1 else 'ies'}:"
            )
            for pid_, dur, q in rows:
                print(f"  pid={pid_}  dur={dur}  {q}")
            if not dry_run:
                cur.execute(
                    f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE {where}",
                    params,
                )
                print(f"Terminated {cur.rowcount} backend(s).")
    finally:
        conn.close()


@app.command()
def nuke_runs(
    dag_id: str = typer.Argument(..., help="DAG ID to kill running runs/tasks for"),
):
    """Fail all running DAG runs + tasks and terminate matching active queries (local Airflow metadata DB)."""
    import psycopg2

    conn = psycopg2.connect(**AIRFLOW_META_DSN)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("UPDATE dag_run SET state = 'failed' WHERE dag_id = %s AND state = 'running'", (dag_id,))
            dag_runs = cur.rowcount
            cur.execute(
                "UPDATE task_instance SET state = 'failed' WHERE dag_id = %s "
                "AND state IN ('running', 'queued', 'scheduled', 'up_for_retry', 'deferred')",
                (dag_id,),
            )
            tasks = cur.rowcount
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid != pg_backend_pid() "
                "AND state = 'active' AND query LIKE %s AND query NOT LIKE '%%pg_stat_activity%%'",
                (f"%{dag_id}%",),
            )
            killed = cur.rowcount
            print(f"Failed {dag_runs} dag_runs, {tasks} task_instances; terminated {killed} active queries.")
    finally:
        conn.close()


def _grep_dag_logs(dag_id: str, needle: str) -> list[tuple[str, str]]:
    """Grep dag-processor logs for `needle`; yield (run_id_token, json_line) pairs.

    run_id_token is the raw `run_id=...` fragment from the log path, matching
    the original bash pipeline.
    """
    script = textwrap.dedent(f"""\
        for f in $(grep -rl {needle!r} /usr/local/airflow/logs/dag_id={dag_id}/ --include='*.log'); do
          run_id=$(echo "$f" | grep -oP 'run_id=[^/]+')
          grep {needle!r} "$f" | while read -r line; do
            echo "${{run_id}}|$line"
          done
        done
    """)
    result = subprocess.run(
        ["docker", "exec", _compose_container(DAG_PROCESSOR_SERVICE), "bash", "-c", script],
        capture_output=True,
        text=True,
        check=True,
    )
    out = []
    for line in result.stdout.splitlines():
        if "|" not in line:
            continue
        run_id, payload = line.split("|", 1)
        out.append((run_id, payload))
    return out


def _write_csv(columns: list[str], rows: list[list], output: Path | None) -> None:
    import csv
    import sys

    stream = open(output, "w", newline="") if output else sys.stdout
    try:
        writer = csv.writer(stream)
        writer.writerow(columns)
        writer.writerows(rows)
    finally:
        if output:
            stream.close()
            print(f"Wrote {len(rows)} rows to {output}", file=sys.stderr)


@app.command()
def extract_timings(
    dag_id: str = typer.Argument(..., help="DAG ID to scan logs for (e.g. nssp, claims_data)"),
    output: Path = typer.Option(None, help="Write CSV here (default: stdout)."),
):
    """Extract 'SQL completed' step timings from dag-processor logs into CSV."""
    import json

    columns = ["run_id", "report_ts_nominal", "raw_file_name", "timestamp", "step_name", "duration_ms", "rowcount"]
    rows: list[list] = []
    for run_id, payload in _grep_dag_logs(dag_id, "SQL completed"):
        try:
            d = json.loads(payload)
        except json.JSONDecodeError:
            continue
        rows.append(
            [
                run_id,
                d.get("report_ts_nominal") or "",
                d.get("raw_file_name") or "",
                d.get("timestamp", ""),
                d.get("name", ""),
                d.get("duration_ms", ""),
                d.get("rowcount", ""),
            ]
        )
    rows.sort(key=lambda r: r[3])  # timestamp
    _write_csv(columns, rows, output)


@app.command()
def extract_table_stats(
    dag_id: str = typer.Argument(..., help="DAG ID to scan logs for (e.g. nssp, claims_data)"),
    output: Path = typer.Option(None, help="Write CSV here (default: stdout)."),
):
    """Extract 'table_stats' records (row_count + total_bytes) from dag-processor logs into CSV."""
    import json

    columns = ["run_id", "report_ts_nominal", "table_name", "row_count", "total_bytes", "timestamp"]
    rows: list[list] = []
    for run_id, payload in _grep_dag_logs(dag_id, "table_stats"):
        try:
            d = json.loads(payload)
        except json.JSONDecodeError:
            continue
        rows.append(
            [
                run_id,
                d.get("report_ts_nominal") or "",
                d.get("table_name") or "",
                d.get("row_count", 0),
                d.get("total_bytes", 0),
                d.get("timestamp", ""),
            ]
        )
    rows.sort(key=lambda r: r[5])  # timestamp
    _write_csv(columns, rows, output)


@app.command()
def check_time_windows(
    start_date: str = typer.Option("2024-01-01", help="Inclusive start date (YYYY-MM-DD)"),
    end_date: str = typer.Option("2024-04-01", help="Exclusive end date (YYYY-MM-DD)"),
    monthly_snapshots: bool = typer.Option(False, help="Enable monthly_snapshots mode"),
    source_filter: str = typer.Option("both", help="Source filter: both, inpatient_adm, outpatient_ov"),
    rebuild_constraints: bool = typer.Option(False),
):
    """Test get_relevant_file_dicts time_window_days logic against the real FTP server."""
    from unittest.mock import MagicMock, patch

    import pendulum
    from dags.delphi_claims_data.utils.claims_tasks import get_relevant_file_dicts

    paramiko_client = _sftp_connect()
    mock_hook = MagicMock()
    mock_hook.get_conn.return_value = paramiko_client

    with patch("dags.delphi_claims_data.utils.claims_tasks.SSHHook", return_value=mock_hook):
        result = get_relevant_file_dicts.function(
            date_range=(
                pendulum.from_format(start_date, "YYYY-MM-DD"),
                pendulum.from_format(end_date, "YYYY-MM-DD"),
            ),
            params={
                "monthly_snapshots": monthly_snapshots,
                "source_filter": source_filter,
                "rebuild_constraints": rebuild_constraints,
            },
        )

    print(f"\nmonthly_snapshots={monthly_snapshots}, {len(result)} file groups:")
    for entry in result:
        print(
            f"  {entry['date'].isoformat():<32}"
            f"  {entry['source']:<15}"
            f"  time_window_days={entry.get('time_window_days', 'NOT SET'):>5}"
            f"  rebuild={entry.get('rebuild_constraints', False)}"
            f"  make_metadata={entry.get('backfill_make_metadata_tables', False)}"
        )


# ---------------------------------------------------------------------------
# Raw-archive dedup — the canonical version of the logic that was copy-pasted
# into nssp_cli.py and nhsn_cli.py. Two files are duplicates if their data is
# identical over a shared column subset; numeric-looking columns are coerced to
# a canonical float first so that string- vs numeric-typed copies of the same
# snapshot (e.g. socrata parquet vs prod csv) compare equal. The richest (most
# columns) file, dated to the earliest observation, is kept.
#
# The merged nssp/nhsn behaviour is controlled by flags: superset matching
# (nhsn) generalises nssp's identical-schema-only matching; numeric
# normalisation (nssp) was absent from nhsn but is safe (guarded by a
# null-count check); move-to-earliest (nhsn) is opt-in.
# ---------------------------------------------------------------------------
DEDUP_GLOBS = ("**/*.csv", "**/*.csv.gz", "**/*.parquet")
# ID-like columns kept as text: coercing them to float would silently drop
# leading zeros (fips '06075') and could collapse distinct ids into one.
DEDUP_STRING_COLUMNS = frozenset({"fips", "county", "hsa", "hsa_nci_id"})
# Per-source columns dropped before comparing: build/run metadata that varies
# between otherwise-identical snapshots (nssp 'buildnumber') and would block dedup.
# '*' applies to every source. Overridable via --ignore-col 'source:column'.
DEDUP_IGNORE_COLUMNS: dict[str, frozenset[str]] = {"nssp": frozenset({"buildnumber"})}


def _dedup_get_columns(f: Path, ignore: frozenset[str] = frozenset()) -> frozenset[str]:
    import polars as pl

    if f.suffix == ".parquet":
        cols = pl.read_parquet(f, n_rows=0).columns
    else:
        cols = pl.read_csv(f, n_rows=0, null_values=["NA"], infer_schema_length=0).columns
    return frozenset(cols) - ignore


def _dedup_compute_hash(f: Path, cols: list[str], normalize_numeric: bool, string_columns: frozenset[str]) -> str:
    import polars as pl

    if f.suffix == ".parquet":
        df = pl.read_parquet(f, columns=cols)
    else:
        # Read everything as text (infer_schema_length=0): per-column type
        # inference is both unreliable across snapshots (an int-looking column
        # gaining a "2.0" later in the file errors out) and unnecessary, since
        # normalize_numeric re-derives a canonical float below.
        df = pl.read_csv(f, columns=cols, null_values=["NA"], infer_schema_length=0)
    if normalize_numeric:
        casts = {}
        for col in df.columns:
            if col in string_columns:
                continue
            # Never float-normalize a temporal column: a parquet Date/Datetime
            # casts cleanly to an epoch number (e.g. 19581.0), diverging from the
            # same date read as an ISO string from a csv sibling, which str()s to
            # "2023-08-12" either way if left untouched. Skipping keeps the two
            # representations equal so csv/parquet sister files dedup.
            if df[col].dtype.is_temporal():
                continue
            # Only adopt the float cast if it loses nothing (no value that was
            # non-null becomes null) — this skips genuine text columns.
            try:
                cast_col = df[col].cast(pl.Float64, strict=False)
            except Exception:
                continue
            if cast_col.null_count() == df[col].null_count():
                casts[col] = cast_col
        if casts:
            df = df.with_columns(**casts)
    df = df.select(cols).sort(cols)
    sha = hashlib.sha256()
    for row in df.iter_rows():
        sha.update("|".join("" if v is None else str(v) for v in row).encode())
        sha.update(b"\n")
    return sha.hexdigest()


def _dedup_hash_task(task: tuple[Path, tuple[str, ...], bool, frozenset[str]]) -> tuple[Path, tuple[str, ...], str]:
    f, si_key, normalize_numeric, string_columns = task
    return f, si_key, _dedup_compute_hash(f, list(si_key), normalize_numeric, string_columns)


def _dedup_find_components(
    files: list[Path],
    col_sets: dict[Path, frozenset[str]],
    *,
    superset: bool,
    normalize_numeric: bool,
    string_columns: frozenset[str],
) -> dict[Path, list[Path]]:
    """Group files into connected components of mutual duplicates (union-find).

    With superset matching, every file whose columns are a superset of some
    distinct column set Si is hashed on Si; files sharing a hash under any Si are
    unioned, so cross-schema dups (matched on the smaller schema) join the same
    component. Without it, files are matched only on their own full column set.
    """
    if superset:
        distinct = list({col_sets[f] for f in files})
        tasks = [
            (f, tuple(sorted(si)), normalize_numeric, string_columns)
            for si in distinct
            for f in files
            if si <= col_sets[f]
        ]
    else:
        tasks = [(f, tuple(sorted(col_sets[f])), normalize_numeric, string_columns) for f in files]

    print(f"Computing {len(tasks)} hashes in parallel...")
    results: list[tuple[Path, tuple[str, ...], str]] = []
    done = 0
    with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
        for fut in as_completed([pool.submit(_dedup_hash_task, t) for t in tasks]):
            results.append(fut.result())
            done += 1
            if done % 100 == 0 or done == len(tasks):
                print(f"  [{done}/{len(tasks)}] hashes done...")

    parent: dict[Path, Path] = {f: f for f in files}

    def _find(x: Path) -> Path:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    groups: dict[tuple[tuple[str, ...], str], list[Path]] = defaultdict(list)
    for f, si_key, h in results:
        groups[(si_key, h)].append(f)
    for file_list in groups.values():
        for f in file_list[1:]:
            ra, rb = _find(file_list[0]), _find(f)
            if ra != rb:
                parent[rb] = ra

    components: dict[Path, list[Path]] = defaultdict(list)
    for f in files:
        components[_find(f)].append(f)
    return dict(components)


def _dedup_plan(
    components: dict[Path, list[Path]],
    col_sets: dict[Path, frozenset[str]],
    data_dir: Path,
    *,
    move_to_earliest: bool,
) -> tuple[list[Path], list[tuple[Path, Path]], Counter]:
    """Pick keep/delete/move for each duplicate component (richest, earliest date)."""

    def _source(f: Path) -> str:
        return f.relative_to(data_dir).parts[0]

    def _fmt(f: Path) -> str:
        return f"{f.relative_to(data_dir)} [{_source(f)}]"

    def _date(f: Path) -> str:
        return f.parent.name

    to_delete: list[Path] = []
    to_move: list[tuple[Path, Path]] = []
    cross_source_kept: Counter = Counter()

    for comp in components.values():
        if len(comp) <= 1:
            continue
        max_cols = max(len(col_sets[f]) for f in comp)
        keep = min((f for f in comp if len(col_sets[f]) == max_cols), key=_date)
        deletes = [f for f in comp if f != keep]
        is_cross = len({_source(f) for f in comp}) > 1
        if is_cross:
            cross_source_kept[_source(keep)] += 1

        earliest_dir = min(comp, key=_date).parent
        needs_move = move_to_earliest and keep.parent != earliest_dir

        print(f"\n{'Cross-source dup' if is_cross else 'Duplicate set'} ({len(comp)} files):")
        if needs_move:
            new_keep = earliest_dir / keep.name
            print(f"  Keep:   {_fmt(keep)} -> {new_keep.relative_to(data_dir)}")
            to_move.append((keep, new_keep))
        else:
            print(f"  Keep:   {_fmt(keep)}")
        for d in deletes:
            print(f"  Delete: {_fmt(d)}")
            to_delete.append(d)

    return to_delete, to_move, cross_source_kept


def _dedup_apply(to_delete: list[Path], to_move: list[tuple[Path, Path]], data_dir: Path) -> None:
    print(f"\nDeleting {len(to_delete)} duplicate files...")
    for p in to_delete:
        p.unlink()
        print(f"  Deleted: {p.relative_to(data_dir)}")
    if to_move:
        print(f"\nMoving {len(to_move)} files to earlier date directories...")
        for src, dst in to_move:
            if dst.exists():
                print(f"  Warning: destination {dst.relative_to(data_dir)} exists, skipping")
                continue
            dst.parent.mkdir(parents=True, exist_ok=True)
            src.rename(dst)
            print(f"  Moved: {src.relative_to(data_dir)} -> {dst.relative_to(data_dir)}")
    for d in sorted(data_dir.glob("**/"), reverse=True):
        if d.is_dir() and not any(d.iterdir()):
            d.rmdir()
            print(f"  Removed empty directory: {d.relative_to(data_dir)}")


@app.command()
def dedup_archive(
    data_dir: Path = typer.Argument(..., help="Root of the archive (e.g. _local/prod_bucket_mirror)."),
    per_source: bool = typer.Option(
        True, help="Dedup each top-level subdir independently so unrelated schemas never interact."
    ),
    superset: bool = typer.Option(
        True, help="Match on shared column subsets (union-find), not just identical schemas."
    ),
    normalize_numeric: bool = typer.Option(True, help="Coerce numeric-looking columns to float before hashing."),
    string_col: list[str] = typer.Option(
        sorted(DEDUP_STRING_COLUMNS), "--string-col", help="Column(s) kept as text (never numeric-normalized)."
    ),
    ignore_col: list[str] = typer.Option(
        sorted(f"{src}:{col}" for src, cols in DEDUP_IGNORE_COLUMNS.items() for col in cols),
        "--ignore-col",
        help="Columns dropped before comparing, as 'source:column' (or bare 'column' for all sources); repeatable.",
    ),
    move_to_earliest: bool = typer.Option(False, help="Move each kept file into the earliest-dated dir of its set."),
    dry_run: bool = typer.Option(True, help="Plan only. Pass --no-dry-run to apply."),
):
    """Remove duplicate raw-archive files, keeping the richest copy at the earliest date.

    The unified replacement for the per-DAG `dedup` commands in nssp_cli.py /
    nhsn_cli.py. Globs *.csv, *.csv.gz and *.parquet recursively. With
    --per-source (default) each top-level directory under DATA_DIR (e.g. nssp,
    nhsn, nwss) is deduped on its own; pass --no-per-source for one global pass.
    Defaults to a dry run; pass --no-dry-run to apply.
    """
    if not data_dir.exists():
        typer.echo(f"Directory not found: {data_dir}", err=True)
        raise typer.Exit(1)
    string_columns = frozenset(string_col)

    # Build {source -> ignored columns}; bare 'column' (no source) lands under '*'.
    ignore_map: dict[str, set[str]] = defaultdict(set)
    for entry in ignore_col:
        src, sep, col = entry.partition(":")
        ignore_map[src if sep else "*"].add(col if sep else src)

    if per_source:
        groups = {
            sub.name: sorted(f for g in DEDUP_GLOBS for f in sub.glob(g))
            for sub in sorted(p for p in data_dir.iterdir() if p.is_dir())
        }
        groups = {k: v for k, v in groups.items() if v}
    else:
        groups = {"<all>": sorted(f for g in DEDUP_GLOBS for f in data_dir.glob(g))}

    total_files = sum(len(v) for v in groups.values())
    if not total_files:
        print(f"No .csv/.csv.gz/.parquet files found under {data_dir}")
        return
    print(f"Found {total_files} files across {len(groups)} group(s).")

    all_delete: list[Path] = []
    all_move: list[tuple[Path, Path]] = []
    cross_total: Counter = Counter()
    for name, files in groups.items():
        ignored = frozenset(ignore_map.get(name, set()) | ignore_map.get("*", set()))
        print(f"\n{'#' * 60}\n# {name}: {len(files)} files\n{'#' * 60}")
        if ignored:
            print(f"Ignoring columns: {sorted(ignored)}")
        print("Reading column sets...")
        with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
            col_sets = dict(zip(files, pool.map(partial(_dedup_get_columns, ignore=ignored), files)))
        distinct = sorted({len(c) for c in col_sets.values()})
        print(f"Distinct column counts: {distinct}")
        components = _dedup_find_components(
            files, col_sets, superset=superset, normalize_numeric=normalize_numeric, string_columns=string_columns
        )
        to_delete, to_move, cross = _dedup_plan(components, col_sets, data_dir, move_to_earliest=move_to_earliest)
        dup_sets = sum(1 for c in components.values() if len(c) > 1)
        print(f"  {name}: {dup_sets} duplicate set(s), {len(to_delete)} to delete, {len(to_move)} to move")
        all_delete += to_delete
        all_move += to_move
        cross_total += cross

    print(f"\n{'=' * 60}\nSummary:")
    print(f"  Total files:     {total_files}")
    print(f"  Files to delete: {len(all_delete)}")
    print(f"  Files to move:   {len(all_move)}")
    print(f"  Cross-source dup sets: {sum(cross_total.values())}")
    for source, count in sorted(cross_total.items()):
        print(f"    Kept {source}: {count}")

    if not all_delete and not all_move:
        print("\nNo duplicates found.")
        return
    if dry_run:
        print("\n[DRY RUN] No files were modified. Run with --no-dry-run to apply.")
    else:
        _dedup_apply(all_delete, all_move, data_dir)


# ---------------------------------------------------------------------------
# Merge archives — the step after dedup-archive. The merge tree is laid out
# as <source>/<bucket>/<date>/file so per-source dedup can span both buckets;
# this drops the <bucket> level to produce the merged <source>/<date>/file
# layout ready to upload to the single target bucket.
# ---------------------------------------------------------------------------
def _merge_target(data_dir: Path, f: Path) -> Path:
    """Strip the second path component (the bucket) from F's location under DATA_DIR."""
    parts = f.relative_to(data_dir).parts
    return data_dir.joinpath(parts[0], *parts[2:])


def _merge_plan(
    data_dir: Path,
) -> tuple[list[tuple[Path, Path]], list[Path], list[tuple[Path, list[Path]]]]:
    """Plan the bucket-level collapse.

    Returns (moves, redundant, conflicts):
      - moves:     (src, dst) renames into the flattened layout.
      - redundant: extra files that collapse onto a target with byte-identical
                   content — safe to delete (dedup should already have caught
                   these, but two buckets can still hold identical copies).
      - conflicts: (target, srcs) where >1 file collapses onto one target with
                   differing content — left untouched for manual resolution.
    """
    files = sorted(f for f in data_dir.rglob("*") if f.is_file())
    by_target: dict[Path, list[Path]] = defaultdict(list)
    for f in files:
        if len(f.relative_to(data_dir).parts) < 3:
            raise ValueError(f"Path too shallow for <source>/<bucket>/<date>/...: {f.relative_to(data_dir)}")
        by_target[_merge_target(data_dir, f)].append(f)

    moves: list[tuple[Path, Path]] = []
    redundant: list[Path] = []
    conflicts: list[tuple[Path, list[Path]]] = []
    for target, srcs in sorted(by_target.items()):
        if len(srcs) == 1:
            moves.append((srcs[0], target))
            continue
        if len({_local_md5(s) for s in srcs}) == 1:
            moves.append((srcs[0], target))
            redundant += srcs[1:]
        else:
            conflicts.append((target, srcs))
    return moves, redundant, conflicts


@app.command()
def merge_archives(
    data_dir: Path = typer.Argument(..., help="Root of the prod bucket mirror (e.g. _local/prod_bucket_mirror)."),
    dry_run: bool = typer.Option(True, help="Plan only. Pass --no-dry-run to apply."),
):
    """Collapse the per-bucket level: <source>/<bucket>/<date>/file -> <source>/<date>/file.

    Run after dedup-archive --no-dry-run. Each file's second path component (the
    bucket it came from) is dropped. When two survivors collapse onto the same
    target: byte-identical copies keep one and delete the rest; differing content
    is a real conflict, reported and left untouched for manual resolution.
    Defaults to a dry run; pass --no-dry-run to apply.
    """
    if not data_dir.exists():
        typer.echo(f"Directory not found: {data_dir}", err=True)
        raise typer.Exit(1)

    moves, redundant, conflicts = _merge_plan(data_dir)
    if not moves and not redundant:
        print(f"Nothing to flatten under {data_dir}.")
        return

    for src, dst in moves:
        print(f"  move   {src.relative_to(data_dir)} -> {dst.relative_to(data_dir)}")
    for r in redundant:
        print(f"  delete {r.relative_to(data_dir)} (identical copy)")
    for target, srcs in conflicts:
        print(f"\n  CONFLICT {target.relative_to(data_dir)} — {len(srcs)} differing sources, left in place:")
        for s in srcs:
            print(f"    {s.relative_to(data_dir)}")

    print(f"\n{'=' * 60}\nSummary:")
    print(f"  Moves:     {len(moves)}")
    print(f"  Redundant: {len(redundant)}")
    print(f"  Conflicts: {len(conflicts)}")

    if dry_run:
        print("\n[DRY RUN] No files were modified. Run with --no-dry-run to apply.")
        return

    for src, dst in moves:
        if dst.exists():
            print(f"  Warning: destination {dst.relative_to(data_dir)} exists, skipping {src.relative_to(data_dir)}")
            continue
        dst.parent.mkdir(parents=True, exist_ok=True)
        src.rename(dst)
    for r in redundant:
        r.unlink()
    for d in sorted(data_dir.glob("**/"), reverse=True):
        if d.is_dir() and d != data_dir and not any(d.iterdir()):
            d.rmdir()
    print(f"\nDone. Moved {len(moves)}, deleted {len(redundant)} redundant.")
    if conflicts:
        print(f"{len(conflicts)} conflict(s) left in place — resolve manually.")


# ---------------------------------------------------------------------------
# Migration 0012: claims fill_method '' -> 'source' / 'zero'
# See include/sql/migrations/0012_claims_fill_method_source.sql for the intent.
# This driver exists because the tables are billions of rows: it walks ctid
# block ranges in small transactions, drops the fill_method indexes first so
# they are rebuilt once instead of doubling, and prints progress.
# ---------------------------------------------------------------------------
FM_SCHEMA = "claims_data_versioned"
FM_TABLES = ["inpatient_adm", "inpatient_adm_audit", "outpatient_ov", "outpatient_ov_audit"]
FM_CASE = "CASE WHEN geo_type IN ('county', 'hrr') THEN 'source' ELSE 'zero' END"
FM_PLAN_DIR = Path(__file__).parents[1] / "_local" / "migrations"


class MigrateMode(str, Enum):
    plan = "plan"
    trial = "trial"
    run = "run"


def _fm_table_info(cur, table: str) -> dict:
    cur.execute(
        "SELECT pg_get_userbyid(c.relowner), pg_relation_size(c.oid) / current_setting('block_size')::int, c.reltuples::bigint, "
        "pg_has_role(current_user, c.relowner, 'USAGE') "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relname = %s",
        (FM_SCHEMA, table),
    )
    # True heap block count from the file size; pg_class.relpages is a stale planner estimate.
    owner, relpages, reltuples, is_owner = cur.fetchone()
    # rds_superuser members can ALTER tables they do not own, so probe instead of trusting ownership.
    cur.execute("SAVEPOINT fm_probe")
    try:
        cur.execute(f"ALTER TABLE {FM_SCHEMA}.{table} DISABLE TRIGGER USER")
        can_alter = True
    except Exception:
        can_alter = False
    cur.execute("ROLLBACK TO SAVEPOINT fm_probe")
    cur.execute(
        "SELECT count(*) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relname = %s AND NOT t.tgisinternal",
        (FM_SCHEMA, table),
    )
    return {
        "owner": owner,
        "is_owner": is_owner,
        "can_alter": can_alter,
        "relpages": relpages,
        "reltuples": reltuples,
        "triggers": cur.fetchone()[0],
    }


def _fm_index_defs(cur, table: str) -> list[dict]:
    """Indexes on `table` whose key includes fill_method, with the SQL to drop and recreate each."""
    cur.execute(
        "SELECT i.indexname, i.indexdef, x.indisprimary, pg_relation_size(x.indexrelid), "
        "  (SELECT pg_get_constraintdef(con.oid) FROM pg_constraint con WHERE con.conindid = x.indexrelid AND con.contype = 'p') "
        "FROM pg_indexes i JOIN pg_index x ON x.indexrelid = (i.schemaname || '.' || i.indexname)::regclass "
        "WHERE i.schemaname = %s AND i.tablename = %s AND i.indexdef LIKE '%%fill_method%%' "
        "ORDER BY x.indisprimary DESC, i.indexname",
        (FM_SCHEMA, table),
    )
    out = []
    for name, indexdef, is_primary, size, condef in cur.fetchall():
        if is_primary:
            drop = f"ALTER TABLE {FM_SCHEMA}.{table} DROP CONSTRAINT {name}"
            create = f"ALTER TABLE {FM_SCHEMA}.{table} ADD CONSTRAINT {name} {condef}"
        else:
            drop = f"DROP INDEX {FM_SCHEMA}.{name}"
            create = indexdef
        out.append({"name": name, "is_primary": is_primary, "size": size, "drop": drop, "create": create})
    return out


def _fm_index_snapshot(cur, table: str) -> list[tuple]:
    cur.execute(
        "SELECT i.indexname, pg_relation_size(x.indexrelid), x.indisvalid "
        "FROM pg_indexes i JOIN pg_index x ON x.indexrelid = (i.schemaname || '.' || i.indexname)::regclass "
        "WHERE i.schemaname = %s AND i.tablename = %s ORDER BY 1",
        (FM_SCHEMA, table),
    )
    return cur.fetchall()


def _fm_index_exists(cur, name: str) -> bool:
    cur.execute("SELECT 1 FROM pg_indexes WHERE schemaname = %s AND indexname = %s", (FM_SCHEMA, name))
    return cur.fetchone() is not None


def _fm_batch_sql(table: str, lo: int, hi: int) -> str:
    return (
        f"UPDATE {FM_SCHEMA}.{table} SET fill_method = {FM_CASE} "
        f"WHERE ctid >= '({lo},0)'::tid AND ctid < '({hi},0)'::tid AND fill_method = ''"
    )


def _fm_print_notices(conn):
    for notice in conn.notices:
        typer.echo(notice.rstrip(), err=True)
    del conn.notices[:]


def _fmt_secs(s: float) -> str:
    s = int(s)
    return f"{s // 3600}h{(s % 3600) // 60:02d}m{s % 60:02d}s"


def _fm_walk(conn, table: str, relpages: int, batch_blocks: int, vacuum_every: int, start_block: int) -> int:
    """Relabel every row in ctid order, one autocommit UPDATE per block range. Returns rows updated."""
    cur = conn.cursor()
    total_rows = 0
    t0 = time.perf_counter()
    n_batches = 0
    lo = start_block
    while lo < relpages:
        hi = min(lo + batch_blocks, relpages)
        tb = time.perf_counter()
        cur.execute(_fm_batch_sql(table, lo, hi))
        rows = cur.rowcount
        total_rows += rows
        n_batches += 1
        elapsed = time.perf_counter() - t0
        blocks_done = hi - start_block
        rate = blocks_done / elapsed if elapsed else 0
        eta = (relpages - hi) / rate if rate else float("nan")
        print(
            f"[{table}] blocks {hi:,}/{relpages:,} ({100 * hi / relpages:5.2f}%)  "
            f"batch {rows:,} rows in {time.perf_counter() - tb:.1f}s  "
            f"total {total_rows:,} rows  {total_rows / elapsed:,.0f} rows/s  "
            f"elapsed {_fmt_secs(elapsed)}  ETA {_fmt_secs(eta)}",
            flush=True,
        )
        if vacuum_every and n_batches % vacuum_every == 0:
            tv = time.perf_counter()
            # Plain VACUUM: pages only become all-visible once dead line pointers are gone,
            # so INDEX_CLEANUP OFF would make every later pass rescan the whole prefix.
            cur.execute(f"VACUUM {FM_SCHEMA}.{table}")
            _fm_print_notices(conn)
            print(f"[{table}] VACUUM {time.perf_counter() - tv:.1f}s", flush=True)
        lo = hi
    return total_rows


def _fm_trial_once(conn, table: str, lo: int, hi: int, drop_indexes: bool, has_triggers: bool) -> None:
    """Time one batch inside a transaction that is always rolled back."""
    label = "WITHOUT fill_method indexes" if drop_indexes else "WITH indexes"
    print(f"\n=== trial: {table} blocks [{lo:,}, {hi:,}) {label} ===")
    cur = conn.cursor()
    before = _fm_index_snapshot(cur, table)
    conn.rollback()
    try:
        cur.execute("SET LOCAL lock_timeout = '60s'")
        if has_triggers:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{table} DISABLE TRIGGER USER")
        if drop_indexes:
            for idx in _fm_index_defs(cur, table):
                t = time.perf_counter()
                cur.execute(idx["drop"])
                print(f"  {idx['drop']}  ({time.perf_counter() - t:.2f}s)")
        t = time.perf_counter()
        cur.execute("EXPLAIN (ANALYZE, BUFFERS, WAL) " + _fm_batch_sql(table, lo, hi))
        plan = [r[0] for r in cur.fetchall()]
        wall = time.perf_counter() - t
        print("\n".join("  " + line for line in plan))
        print(f"  wall clock: {wall:.1f}s")
    finally:
        conn.rollback()
    after = _fm_index_snapshot(cur, table)
    conn.rollback()
    # Rolled-back index inserts still occupy pages, so sizes may grow a little; names and validity must not change.
    if [(n, v) for n, _, v in before] != [(n, v) for n, _, v in after]:
        typer.echo(f"!!! index set changed after rollback on {table}:\n  {before}\n  {after}", err=True)
        raise typer.Exit(2)
    print(f"  rollback verified: {len(after)} indexes present and valid")
    for (n, b, _), (_, a, _) in zip(before, after):
        if a != b:
            print(f"    {n}: {(a - b) / 2**20:+.1f} MB")


@app.command()
def migrate_claims_fill_method(
    mode: MigrateMode = typer.Argument(
        ..., help="plan: print what would run. trial: timed rolled-back batches. run: do it."
    ),
    profile: Profile = PROFILE_OPTION,
    tables: list[str] = typer.Option(FM_TABLES, "--table", help="Tables to process (repeatable). Default: all four."),
    batch_blocks: int = typer.Option(20_000, help="Heap blocks per UPDATE transaction (8 kB each)."),
    vacuum_every: int = typer.Option(100, help="VACUUM after this many batches (0 = never)."),
    start_block: int = typer.Option(0, help="Resume a run from this heap block."),
    keep_indexes: bool = typer.Option(
        False, help="Do not drop/rebuild the fill_method indexes (much slower, ~2x index growth)."
    ),
    take_ownership: bool = typer.Option(
        False, help="ALTER TABLE ... OWNER TO current role first, so VACUUM is not skipped."
    ),
    final_owner: Optional[str] = typer.Option(
        None, help="Hand each table to this role once it is done (e.g. postgres)."
    ),
    yes: bool = typer.Option(False, "--yes", help="Skip the confirmation prompt in run mode."),
):
    """Migration 0012: rewrite claims fill_method '' -> 'source'/'zero' in resumable ctid batches.

    Rows are relabelled with `WHERE fill_method = ''`, so a batch is idempotent and a killed run
    resumes with --start-block. Index definitions are saved to _local/migrations/ before dropping.
    """
    conn = _get_conn(profile)
    conn.autocommit = False
    cur = conn.cursor()

    infos = {t: _fm_table_info(cur, t) for t in tables}
    idx_defs = {t: _fm_index_defs(cur, t) for t in tables}
    conn.rollback()
    # On a resume the indexes are already dropped, so merge in the definitions saved by the first run.
    for t in tables:
        plan_path = FM_PLAN_DIR / f"0012_{t}_indexes.json"
        if plan_path.exists():
            live = {d["name"] for d in idx_defs[t]}
            saved = [d for d in json.loads(plan_path.read_text()) if d["name"] not in live]
            if saved:
                print(f"{t}: {len(saved)} index definition(s) loaded from {plan_path}")
                idx_defs[t] = idx_defs[t] + saved

    print(
        f"profile={profile.value}  mode={mode.value}  batch_blocks={batch_blocks} ({batch_blocks * 8 // 1024} MB)  vacuum_every={vacuum_every}"
    )
    blocked = []
    for t in tables:
        i = infos[t]
        print(
            f"\n{FM_SCHEMA}.{t}: owner={i['owner']} owned_by_me={i['is_owner']} can_alter={i['can_alter']} "
            f"relpages={i['relpages']:,} rows~{i['reltuples']:,} triggers={i['triggers']} "
            f"batches={-(-i['relpages'] // batch_blocks):,}"
        )
        for idx in idx_defs[t]:
            print(f"  {'PK ' if idx['is_primary'] else 'idx'} {idx['name']}  {idx['size'] / 2**30:,.1f} GB")
        if not i["can_alter"]:
            blocked.append(t)
            print("  !! this role cannot ALTER the table (DISABLE TRIGGER / DROP INDEX)")
        elif not i["is_owner"]:
            print("  !  not owner: VACUUM would silently skip this table unless --take-ownership")
    print(f"\nbatch SQL: {_fm_batch_sql(tables[0], 0, batch_blocks)}")

    if mode == MigrateMode.plan:
        conn.close()
        return

    if mode == MigrateMode.trial:
        t = tables[0]
        i = infos[t]
        mid = i["relpages"] // 2
        _fm_trial_once(conn, t, mid, mid + batch_blocks, drop_indexes=False, has_triggers=bool(i["triggers"]))
        if not keep_indexes:
            lo = mid + 3 * batch_blocks
            _fm_trial_once(conn, t, lo, lo + batch_blocks, drop_indexes=True, has_triggers=bool(i["triggers"]))
        conn.close()
        return

    if blocked:
        typer.echo(f"Refusing to run: this role cannot ALTER {blocked}.", err=True)
        raise typer.Exit(1)
    if not yes and not typer.confirm(f"Run migration 0012 on profile '{profile.value}' for {tables}?"):
        raise typer.Exit(1)

    conn.autocommit = True
    cur = conn.cursor()
    FM_PLAN_DIR.mkdir(parents=True, exist_ok=True)
    for t in tables:
        i = infos[t]
        plan_path = FM_PLAN_DIR / f"0012_{t}_indexes.json"
        if idx_defs[t]:
            plan_path.write_text(json.dumps(idx_defs[t], indent=2))
        print(f"\n##### {t}: {len(idx_defs[t])} index definitions saved to {plan_path}")

        if take_ownership and not i["is_owner"]:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{t} OWNER TO CURRENT_USER")
            print(f"[{t}] owner changed from {i['owner']} to current role")
        if i["triggers"]:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{t} DISABLE TRIGGER USER")
            print(f"[{t}] triggers disabled")
        # A start block past the heap means the walk is already done: rebuild only, never drop.
        if not keep_indexes and start_block < i["relpages"]:
            for idx in idx_defs[t]:
                if _fm_index_exists(cur, idx["name"]):
                    cur.execute(idx["drop"])
                    print(f"[{t}] {idx['drop']}")
                else:
                    print(f"[{t}] already gone: {idx['name']}")

        rows = _fm_walk(conn, t, i["relpages"], batch_blocks, vacuum_every, start_block)
        print(f"[{t}] walk done: {rows:,} rows relabelled")

        if not keep_indexes:
            # Bigger sort memory for the one-off rebuilds; the server default is ~254 MB.
            cur.execute("SET maintenance_work_mem = '2GB'")
            for idx in idx_defs[t]:
                if _fm_index_exists(cur, idx["name"]):
                    print(f"[{t}] already present: {idx['name']}")
                    continue
                tc = time.perf_counter()
                print(f"[{t}] {idx['create']} ...", flush=True)
                cur.execute(idx["create"])
                print(f"[{t}]   built in {_fmt_secs(time.perf_counter() - tc)}")
        if i["triggers"]:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{t} ENABLE TRIGGER USER")
            print(f"[{t}] triggers enabled")

        tv = time.perf_counter()
        cur.execute(f"VACUUM (ANALYZE) {FM_SCHEMA}.{t}")
        _fm_print_notices(conn)
        print(f"[{t}] VACUUM (ANALYZE) {_fmt_secs(time.perf_counter() - tv)}")
        if final_owner:
            cur.execute(f"ALTER TABLE {FM_SCHEMA}.{t} OWNER TO {final_owner}")
            print(f"[{t}] owner set to {final_owner}")
        tc = time.perf_counter()
        cur.execute(f"SELECT count(*) FROM {FM_SCHEMA}.{t} WHERE fill_method = ''")
        print(
            f"[{t}] remaining fill_method='' rows: {cur.fetchone()[0]}  (full scan, {_fmt_secs(time.perf_counter() - tc)})"
        )
    conn.close()


def _strip_delphi_ts(key: str) -> str:
    """Drop the _YYYYMMDDTHHMMSS pull timestamp so parallel pulls of one day compare equal."""
    return re.sub(r"_\d{8}T\d{6}", "", key)


@app.command()
def s3_drift(
    prefix: str = typer.Option("", help="Restrict to one source prefix (e.g. nhsn)."),
    show_keys: bool = typer.Option(False, help="Also print the one-sided keys per prefix."),
):
    """Per-source table of dev vs prod raw keys.

    same_day_pairs counts one-sided keys that differ only by pull timestamp,
    i.e. both environments pulled the same day independently.
    """
    with _aws_session(Profile.dev) as (_s, client, bucket):
        dev = set(_remote_objects(client, bucket, prefix))
    with _aws_session(Profile.prod) as (_s, client, bucket):
        prod = set(_remote_objects(client, bucket, prefix))

    by_prefix: dict[str, tuple[set[str], set[str]]] = defaultdict(lambda: (set(), set()))
    for k in dev:
        by_prefix[k.split("/", 1)[0]][0].add(k)
    for k in prod:
        by_prefix[k.split("/", 1)[0]][1].add(k)

    header = ("prefix", "common", "dev_only", "prod_only", "same_day_pairs")
    rows, one_sided = [], []
    for pre, (d, p) in sorted(by_prefix.items()):
        dev_only, prod_only = d - p, p - d
        pairs = len({_strip_delphi_ts(k) for k in dev_only} & {_strip_delphi_ts(k) for k in prod_only})
        rows.append((pre, *(f"{n:,}" for n in (len(d & p), len(dev_only), len(prod_only), pairs))))
        one_sided += [("dev-only ", k) for k in sorted(dev_only)] + [("prod-only", k) for k in sorted(prod_only)]

    # Markdown table padded to column width; prefix left-aligned, counts right-aligned.
    widths = [max(len(r[i]) for r in [header, *rows]) for i in range(len(header))]

    def fmt(cells):
        return "| " + " | ".join(c.ljust(w) if i == 0 else c.rjust(w) for i, (c, w) in enumerate(zip(cells, widths))) + " |"

    print(fmt(header))
    print("| " + " | ".join("-" * w if i == 0 else "-" * (w - 1) + ":" for i, w in enumerate(widths)) + " |")
    for r in rows:
        print(fmt(r))
    if show_keys and one_sided:
        print()
        for side, k in one_sided:
            print(f"{side}  {k}")


if __name__ == "__main__":
    app()
