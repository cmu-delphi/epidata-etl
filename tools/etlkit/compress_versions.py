"""`etl compress-versions`: rebuild broken version chains, one signal at a time.

The SQL is in include/sql/common/versioning/compress_versions.sql (the rule and why) and
compress_versions_estimate.sql (the sampled estimate). This module renders it, runs one
transaction per signal, and prints the counts.

survey: estimate every versioned table, to find the ones that need it.
estimate: per-signal estimate for one table.
apply: compress one table, one signal per transaction (dry run by default).
"""

import csv
import datetime
import time
from dataclasses import dataclass
from pathlib import Path

import jinja2
import typer
from tools.etlkit.profiles import PROFILE_OPTION, PROFILE_PREFIXES, Profile, get_conn, git_user_name
from tools.etlkit.versioned import (
    VersionedTable,
    describe_table,
    discover_tables,
    estimated_rows,
    sample_percent,
)

SQL_DIR = Path(__file__).resolve().parents[2] / "include" / "sql" / "common" / "versioning"
_JINJA = jinja2.Environment(loader=jinja2.FileSystemLoader(SQL_DIR), undefined=jinja2.StrictUndefined)

app = typer.Typer(
    help="Rebuild broken version chains (see include/sql/common/versioning/compress_versions.sql).",
    no_args_is_help=True,
)

SOURCE_ARGUMENT = typer.Argument(..., help="Source, as its dag_schema (e.g. nwss, claims_data).")
TABLE_OPTION = typer.Option("main", "--table", help="Versioned table of the source (its version_table_name).")


def render(template: str, table: VersionedTable, **params) -> str:
    base = {
        "table": table.qualified,
        "dag_schema": table.dag_schema,
        "version_table_name": table.name,
        "key_columns": table.key_columns,
        "value_columns": {column: column in table.float_value_columns for column in table.value_columns},
        "has_signal": table.has_signal,
    }
    return _JINJA.get_template(template).render(params=base | params)


def fetch_last_result(cur, sql: str) -> list[tuple]:
    """Run a multi-statement script and return the rows of its last statement."""
    cur.execute(sql)
    while cur.nextset():
        pass
    return cur.fetchall()


def load_table(cur, source: str, table_name: str) -> VersionedTable:
    return describe_table(cur, f"{source}_versioned", table_name)


def sample_chains(cur, table: VersionedTable, percent: float, seed: int) -> list[tuple[str | None, int, float, float]]:
    """Return (signal, sampled_rows, kept_ratio_sum, updated_ratio_sum) per signal; see compress_versions_estimate.sql."""
    sql = render("compress_versions_estimate.sql", table, sample_percent=percent, seed=seed)
    return [(signal, rows, float(kept), float(updated)) for signal, rows, kept, updated in fetch_last_result(cur, sql)]


@dataclass
class Estimate:
    label: str
    rows: float
    kept: float
    updated: float

    @property
    def deleted(self) -> float:
        return self.rows - self.kept


def estimate_table(cur, table: VersionedTable, sample_rows: int, seed: int) -> tuple[Estimate, list[Estimate], int]:
    """Scale a sample to whole-table and per-signal estimates. Return (total, per_signal, sampled_rows)."""
    est_total = estimated_rows(cur, table)
    per_signal = sample_chains(cur, table, sample_percent(est_total, sample_rows), seed)
    sampled = sum(rows for _, rows, _, _ in per_signal)
    scale = est_total / sampled if sampled else 0.0
    signals = [
        Estimate(str(signal), rows * scale, kept * scale, updated * scale) for signal, rows, kept, updated in per_signal
    ]
    total = Estimate(table.qualified, est_total, sum(est.kept for est in signals), sum(est.updated for est in signals))
    return total, signals, sampled


def print_estimates(estimates: list[Estimate], label_header: str) -> None:
    print(f"{label_header:<55} {'est_rows':>15} {'est_kept':>15} {'est_deleted':>15} {'est_updated':>15} {'kept':>7}")
    for est in estimates:
        kept_share = f"{est.kept / est.rows:>7.1%}" if est.rows else f"{'-':>7}"
        print(
            f"{est.label:<55} {est.rows:>15,.0f} {est.kept:>15,.0f} {est.deleted:>15,.0f} {est.updated:>15,.0f} {kept_share}"
        )


def compress_signal(
    conn,
    table: VersionedTable,
    signal: str | None,
    *,
    dry_run: bool,
    userid: str,
    pipeline_run_schema: str = "versioning",
) -> dict[str, int]:
    """Compress the versions of one signal (None: the whole table) in one transaction. Return the counts.

    Without dry_run, the transaction also writes a table_operations row with userid.
    """
    sql = render(
        "compress_versions.sql",
        table,
        signal=signal,
        dry_run=dry_run,
        userid=userid,
        pipeline_run_schema=pipeline_run_schema,
    )
    try:
        with conn.cursor() as cur:
            (counts,) = fetch_last_result(cur, sql)
            columns = [desc.name for desc in cur.description]
    except Exception:
        conn.rollback()
        raise
    if dry_run:
        conn.rollback()
    else:
        conn.commit()
    return dict(zip(columns, counts))


def list_signals(cur, table: VersionedTable) -> list[str]:
    """Distinct signals by a skip scan, which reads one index entry per signal."""
    cur.execute(
        f"""
        WITH RECURSIVE signals AS (
            (SELECT signal FROM {table.qualified} ORDER BY signal LIMIT 1)
            UNION ALL
            SELECT (SELECT signal FROM {table.qualified} WHERE signal > signals.signal ORDER BY signal LIMIT 1)
            FROM signals WHERE signals.signal IS NOT NULL
        )
        SELECT signal FROM signals WHERE signal IS NOT NULL
        """
    )
    return [row[0] for row in cur.fetchall()]


@app.command()
def estimate(
    source: str = SOURCE_ARGUMENT,
    table_name: str = TABLE_OPTION,
    profile: Profile = PROFILE_OPTION,
    sample_rows: int = typer.Option(20_000, help="Rows to sample. Each one reads its key's full chain."),
    seed: int = typer.Option(42, help="TABLESAMPLE seed, for repeatable estimates."),
):
    """Estimate, per signal, how many rows `apply` would keep, delete and update. Read-only."""
    conn = get_conn(profile)
    conn.read_only = True
    try:
        with conn.cursor() as cur:
            table = load_table(cur, source, table_name)
            started = time.perf_counter()
            total, signals, sampled = estimate_table(cur, table, sample_rows, seed)
    finally:
        conn.rollback()
        conn.close()

    if not sampled:
        typer.echo(f"{table.qualified}: the sample is empty (~{total.rows:,.0f} rows).", err=True)
        raise typer.Exit(1)
    print(f"{table.qualified}: sampled {sampled:,} rows in {time.perf_counter() - started:.0f}s")
    print_estimates([*signals, Estimate("TOTAL", total.rows, total.kept, total.updated)], "signal")
    print("Signals with few sampled rows have wide error. A dry run of `apply` gives exact counts for one signal.")


@app.command()
def survey(
    sources: list[str] = typer.Option([], "--source", help="Limit to these sources (repeatable). Default: all."),
    profile: Profile = PROFILE_OPTION,
    sample_rows: int = typer.Option(10_000, help="Rows to sample per table. Each one reads its key's full chain."),
    seed: int = typer.Option(42, help="TABLESAMPLE seed, for repeatable estimates."),
    out_root: Path = typer.Option(Path("temp/compress_versions_survey"), "--out", help="Directory for the CSV."),
):
    """Estimate every versioned table, to find the ones `apply` would change. Read-only."""
    conn = get_conn(profile)
    conn.read_only = True
    with conn.cursor() as cur:
        tables = [
            (schema, name)
            for schema, name in discover_tables(cur)
            if not sources or schema.removesuffix("_versioned") in sources
        ]
        cur.execute("SELECT current_database(), current_user")
        database, user = cur.fetchone()
    conn.rollback()
    if not tables:
        conn.close()
        typer.echo(
            f"No versioned tables{' for those sources' if sources else ''} in database '{database}' as '{user}'. "
            f"Check {PROFILE_PREFIXES[profile]}_DATABASE (the epi data is in data_ops on dev and prod).",
            err=True,
        )
        raise typer.Exit(1)

    out_root.mkdir(parents=True, exist_ok=True)
    out_path = out_root / f"{profile.value}_{datetime.datetime.now():%Y-%m-%dT%H%M%S}.csv"
    results: list[Estimate] = []
    errors: list[str] = []
    with out_path.open("w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["table", "est_rows", "sampled_rows", "est_kept", "est_deleted", "est_updated", "error"])
        for schema, name in tables:
            typer.echo(f"{schema}.{name}...", err=True)
            try:
                with conn.cursor() as cur:
                    table = describe_table(cur, schema, name)
                    total, _, sampled = estimate_table(cur, table, sample_rows, seed)
                row = [
                    total.label,
                    round(total.rows),
                    sampled,
                    round(total.kept),
                    round(total.deleted),
                    round(total.updated),
                    "",
                ]
                results.append(total)
            except Exception as exc:  # noqa: BLE001 - one bad table must not stop the survey
                row = [f"{schema}.{name}", "", "", "", "", "", f"{type(exc).__name__}: {exc}".splitlines()[0]]
                errors.append(f"{schema}.{name}: {row[-1]}")
            finally:
                conn.rollback()
            writer.writerow(row)
            fh.flush()
    conn.close()

    print_estimates(results, "table")
    for error in errors:
        print(f"ERROR {error}")
    print(f"\nWrote {out_path}")


@app.command()
def apply(
    source: str = SOURCE_ARGUMENT,
    table_name: str = TABLE_OPTION,
    signals: list[str] = typer.Option([], "--signal", help="Signal to compress (repeatable)."),
    all_signals: bool = typer.Option(False, "--all-signals", help="Compress every signal in the table, one at a time."),
    dry_run: bool = typer.Option(True, help="Count only. Pass --no-dry-run to apply."),
    profile: Profile = PROFILE_OPTION,
):
    """Compress the versions of a versioned table, one signal per transaction (see compress_versions.sql). Dry run by default.

    Each signal locks out ingests into the table until its transaction commits.
    """
    if bool(signals) == all_signals:
        typer.echo("Pass --signal (repeatable) or --all-signals, not both.", err=True)
        raise typer.Exit(1)
    userid = git_user_name()
    if not dry_run and not userid:
        typer.echo("Set git config user.name: it identifies you in versioning.table_operations.", err=True)
        raise typer.Exit(1)
    conn = get_conn(profile)
    try:
        with conn.cursor() as cur:
            table = load_table(cur, source, table_name)
            if not table.has_signal:
                typer.echo(f"{table.qualified} has no signal column.", err=True)
                raise typer.Exit(1)
            if all_signals:
                signals = list_signals(cur, table)
        conn.rollback()

        prefix = "[DRY RUN] " if dry_run else ""
        for signal in signals:
            started = time.perf_counter()
            counts = compress_signal(conn, table, signal, dry_run=dry_run, userid=userid or "")
            print(
                f"{prefix}{signal}: {counts['rows_in_scope']:,} rows, keep {counts['kept']:,}, "
                f"delete {counts['deleted']:,}, update {counts['updated']:,} ({time.perf_counter() - started:.0f}s)",
                flush=True,
            )
    finally:
        conn.close()

    if not dry_run:
        print(
            f"\nNext: VACUUM (ANALYZE) {table.qualified}, then run the refresh_metadata_tables DAG "
            f"with dag_schema={table.dag_schema}, version_table_name={table.name}."
        )
