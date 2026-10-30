"""`etl pg`: Postgres commands for any profile."""

import contextlib
import re
import sys
from pathlib import Path
from typing import Optional

import typer
from tools.etlkit.output import print_query_result
from tools.etlkit.profiles import PROFILE_OPTION, Profile, get_conn

app = typer.Typer(help="Postgres: ad-hoc SQL, activity, table info.", no_args_is_help=True)

RUN_QUEUE_TABLE = "versioning.run_queue"

# A VACUUM statement at the start of a line. Comments mentioning VACUUM don't match.
_VACUUM_STATEMENT = re.compile(r"^[ \t]*(VACUUM\b[^;]*;?)", re.IGNORECASE | re.MULTILINE)


@app.command()
def sql(
    sql: str = typer.Argument(..., help="SQL to execute. Pass '-' to read from stdin."),
    profile: Profile = PROFILE_OPTION,
    write: bool = typer.Option(False, "--write", help="Commit instead of rolling back (required for DDL/DML)."),
):
    """Execute arbitrary SQL on the target Postgres and print results.

    Read-only by default (rolls back). Pass --write to commit.

    Postgres runs a multi-statement script as one transaction, and VACUUM refuses
    to run inside one. So the script is split at VACUUM statements and the pieces
    run in order, each VACUUM on its own. Without --write, VACUUMs are skipped.
    """
    if sql == "-":
        sql = sys.stdin.read()
    # re.split with a capture group alternates [sql, vacuum, sql, vacuum, ..., sql].
    pieces = _VACUUM_STATEMENT.split(sql)
    conn = get_conn(profile)
    if write:
        conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for i, piece in enumerate(pieces):
                if not piece.strip():
                    continue
                is_vacuum = i % 2 == 1
                if is_vacuum and not write:
                    typer.echo(f"Skipping without --write: {piece.strip()}", err=True)
                    continue
                if is_vacuum:
                    typer.echo(f"-- running: {piece.strip()[:80]}", err=True)
                cur.execute(piece)
                print_query_result(conn, cur)
    finally:
        if not write:
            conn.rollback()
        conn.close()


@app.command()
def ps(profile: Profile = PROFILE_OPTION):
    """Show non-idle queries on the target Postgres (wait events, duration, truncated SQL)."""
    conn = get_conn(profile)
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


def kill_queries(conn, *, pid: int | None = None, like: str | None = None, dry_run: bool = True) -> None:
    """Terminate active queries on CONN's server, optionally only PID or those matching LIKE.

    Skips this connection and queries mentioning pg_stat_activity (self-introspection).
    """
    conn.autocommit = True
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
        print(f"{'[DRY RUN] ' if dry_run else ''}Targeting {len(rows)} active quer{'y' if len(rows) == 1 else 'ies'}:")
        for pid_, dur, q in rows:
            print(f"  pid={pid_}  dur={dur}  {q}")
        if not dry_run:
            cur.execute(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE {where}", params)
            print(f"Terminated {cur.rowcount} backend(s).")


@app.command()
def kill(
    profile: Profile = PROFILE_OPTION,
    pid: int = typer.Option(None, help="Kill only this specific PID."),
    like: str = typer.Option(None, help="Only kill queries whose text matches this LIKE pattern."),
    dry_run: bool = typer.Option(True, help="Print matching queries without killing."),
):
    """Terminate active (non-idle) queries on the target Postgres. Dry run by default."""
    with contextlib.closing(get_conn(profile)) as conn:
        kill_queries(conn, pid=pid, like=like, dry_run=dry_run)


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

    conn = get_conn(profile)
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
    with contextlib.closing(get_conn(profile)) as conn:
        df = pl.read_database(sql, connection=conn)
    df.write_parquet(out)
    typer.echo(f"Wrote {df.height} rows x {df.width} cols to {out} ({out.stat().st_size / 1024 / 1024:.1f} MB)")


def _mb(n: int | None) -> str:
    return "-" if n is None else f"{n / 2**20:,.1f} MB"


@app.command()
def info(
    table: str = typer.Argument(..., help="Schema-qualified table, e.g. nssp_versioned.main"),
    profile: Profile = PROFILE_OPTION,
):
    """Estimated rows, sizes, indexes, and last vacuum/analyze for one table.

    Read-only, and reads only catalog stats: it never scans the table, so it is safe
    on billion-row tables.
    """
    with contextlib.closing(get_conn(profile)) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT c.reltuples::bigint, pg_relation_size(c.oid), "
                "  COALESCE(pg_total_relation_size(NULLIF(c.reltoastrelid, 0)), 0), "
                "  pg_indexes_size(c.oid), pg_total_relation_size(c.oid) "
                "FROM pg_class c WHERE c.oid = to_regclass(%s)",
                (table,),
            )
            row = cur.fetchone()
            if row is None:
                typer.echo(f"No such table: {table}", err=True)
                raise typer.Exit(1)
            est_rows, heap, toast, indexes, total = row
            print(table)
            print(f"  est. rows  {est_rows:,}" if est_rows >= 0 else "  est. rows  (never analyzed)")
            for label, n in (("heap", heap), ("toast", toast), ("indexes", indexes), ("total", total)):
                print(f"  {label:<9}  {_mb(n):>14}")

            cur.execute(
                "SELECT n_live_tup, n_dead_tup, last_vacuum, last_autovacuum, last_analyze, last_autoanalyze "
                "FROM pg_stat_user_tables WHERE relid = to_regclass(%s)",
                (table,),
            )
            stats = cur.fetchone()
            if stats:
                labels = (
                    "live tuples",
                    "dead tuples",
                    "last vacuum",
                    "last autovacuum",
                    "last analyze",
                    "last autoanalyze",
                )
                print()
                for label, v in zip(labels, stats):
                    print(f"  {label:<16}  {f'{v:,}' if isinstance(v, int) else (v or '-')}")

            cur.execute(
                "SELECT i.relname, pg_relation_size(x.indexrelid), x.indisvalid, pg_get_indexdef(x.indexrelid) "
                "FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid "
                "WHERE x.indrelid = to_regclass(%s) ORDER BY pg_relation_size(x.indexrelid) DESC",
                (table,),
            )
            idx = cur.fetchall()
            if idx:
                print(f"\n  {len(idx)} index(es):")
                for name, size, valid, indexdef in idx:
                    print(f"    {name}  {_mb(size)}{'' if valid else '  INVALID'}")
                    print(f"      {indexdef}")
