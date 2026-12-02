"""Write pipeline output into the lake and keep the archive in step with it.

The only entry point most callers need is `ingest_run`. The pieces are public
so tests and repairs can use them separately.
"""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from dags.common.pipeline.ducklake.tables import (
    ARCHIVE,
    CANONICAL_COLUMNS,
    SERIES_KEY,
    SNAPSHOT,
    VALUE_COLUMNS,
)

if TYPE_CHECKING:
    import duckdb

log = logging.getLogger(__name__)

_KEY = ", ".join(SERIES_KEY)
_COLS = ", ".join(CANONICAL_COLUMNS)


class SnapshotError(ValueError):
    """The incoming file is not a valid full snapshot."""


class ArchiveMismatchError(RuntimeError):
    """Rebuilding a version from the archive did not reproduce its snapshot."""


def write_snapshot(
    con: duckdb.DuckDBPyConnection,
    parquet_path: str | Path,
    state: str,
    source: str,
    report_time: date,
    file_source: str | None = None,
) -> int:
    """Replace the snapshot for (state, source, report_time) with a canonical parquet file.

    The file's own `source` column must equal `file_source` (default: `source`); the rows are
    stored under `source`, so the lake name can differ from the name inside the file.

    Raises SnapshotError, before writing anything, if the file is empty, has the
    wrong columns, mixes report_times or pipelines, or has duplicate keys.
    """
    con.execute(f"CREATE OR REPLACE TEMP VIEW incoming AS SELECT * FROM read_parquet('{_lit(str(parquet_path))}')")
    columns = tuple(row[0] for row in con.execute("DESCRIBE incoming").fetchall())
    if set(columns) != set(CANONICAL_COLUMNS):
        raise SnapshotError(f"columns {sorted(columns)} are not the canonical columns")
    n_rows = con.execute("SELECT count(*) FROM incoming").fetchone()[0]
    # An empty file would otherwise mark every series as deleted.
    if n_rows == 0:
        raise SnapshotError("snapshot has no rows")
    stray = con.execute(
        "SELECT count(*) FROM incoming WHERE state IS DISTINCT FROM ? OR source IS DISTINCT FROM ? "
        "OR report_time IS DISTINCT FROM ?",
        [state, file_source or source, report_time],
    ).fetchone()[0]
    if stray:
        raise SnapshotError(f"{stray} rows are not for {state}/{file_source or source} at report_time {report_time}")
    dupes = con.execute(
        f"SELECT count(*) FROM (SELECT 1 FROM incoming GROUP BY {_KEY} HAVING count(*) > 1)"
    ).fetchone()[0]
    if dupes:
        raise SnapshotError(f"{dupes} duplicated series keys")

    con.execute(
        f"DELETE FROM {SNAPSHOT} WHERE state = ? AND source = ? AND report_time = ?", [state, source, report_time]
    )
    con.execute(
        f"INSERT INTO {SNAPSHOT} BY NAME "
        f"SELECT {_COLS} FROM (SELECT * REPLACE ('{_lit(source)}' AS source) FROM incoming)"
    )
    return n_rows


def _snapshot_versions(con: duckdb.DuckDBPyConnection, state: str, source: str, since: date) -> list[date]:
    rows = con.execute(
        f"SELECT DISTINCT report_time FROM {SNAPSHOT} WHERE state = ? AND source = ? AND report_time >= ? "
        "ORDER BY report_time",
        [state, source, since],
    ).fetchall()
    return [r[0] for r in rows]


def materialize_version(con: duckdb.DuckDBPyConnection, state: str, source: str, report_time: date) -> int:
    """Add the archive rows for one version: what changed since the previous snapshot.

    A series gets a row when it is new, when its value or value_text differs
    from the previous snapshot, or, as an `is_deleted` row, when it is gone.
    Comparisons are null-safe (a NULL stratum matches a NULL stratum, NULL
    vs a number is a change, NaN equals NaN). Returns the rows added.
    """
    prev = con.execute(
        f"SELECT max(report_time) FROM {SNAPSHOT} WHERE state = ? AND source = ? AND report_time < ?",
        [state, source, report_time],
    ).fetchone()[0]
    on = " AND ".join(f"n.{c} IS NOT DISTINCT FROM p.{c}" for c in SERIES_KEY)
    key_out = ", ".join(f"COALESCE(n.{c}, p.{c}) AS {c}" for c in SERIES_KEY)
    changed = " OR ".join(f"n.{c} IS DISTINCT FROM p.{c}" for c in VALUE_COLUMNS)
    # With no previous snapshot, `p` is empty and every series counts as new.
    prev_filter = "report_time = ?" if prev is not None else "FALSE"
    params = [state, source, report_time, state, source] + ([prev] if prev is not None else [])
    con.execute(
        f"DELETE FROM {ARCHIVE} WHERE state = ? AND source = ? AND report_time = ?", [state, source, report_time]
    )
    con.execute(
        f"""
        INSERT INTO {ARCHIVE} BY NAME
        WITH n AS (SELECT *, TRUE AS _in FROM {SNAPSHOT} WHERE state = ? AND source = ? AND report_time = ?),
             p AS (SELECT *, TRUE AS _in FROM {SNAPSHOT} WHERE state = ? AND source = ? AND {prev_filter})
        SELECT {key_out},
               CAST(? AS TIMESTAMP) AS report_time,
               n.value, n.value_text,
               n._in IS NULL AS is_deleted
        FROM n FULL OUTER JOIN p ON {on}
        WHERE (n._in AND (p._in IS NULL OR {changed})) OR (p._in AND n._in IS NULL)
        """,
        [*params, report_time],
    )
    return con.execute(
        f"SELECT count(*) FROM {ARCHIVE} WHERE state = ? AND source = ? AND report_time = ?",
        [state, source, report_time],
    ).fetchone()[0]


def archive_as_of_sql(state_param: str = "?", source_param: str = "?", as_of_param: str = "?") -> str:
    """SQL for the data as known at a date: latest archive row per series, deletions dropped.

    Takes three parameters in order: state, source, as_of. The same query shape
    is what the API should use for as-of requests.
    """
    return f"""
        SELECT {_KEY}, value, value_text FROM (
            SELECT *, row_number() OVER (PARTITION BY {_KEY} ORDER BY report_time DESC) AS _rn
            FROM {ARCHIVE}
            WHERE state = {state_param} AND source = {source_param} AND report_time <= {as_of_param}
        ) WHERE _rn = 1 AND NOT is_deleted
    """


def verify_version(con: duckdb.DuckDBPyConnection, state: str, source: str, report_time: date) -> None:
    """Check that the archive, read as of report_time, reproduces that snapshot exactly.

    Raises ArchiveMismatchError otherwise. Set operations compare NULLs and NaNs as equal.
    """
    snap = (
        f"SELECT {_KEY}, value, value_text FROM {SNAPSHOT} "
        f"WHERE state = '{_lit(state)}' AND source = '{_lit(source)}' AND report_time = TIMESTAMP '{report_time}'"
    )
    asof = archive_as_of_sql(f"'{_lit(state)}'", f"'{_lit(source)}'", f"TIMESTAMP '{report_time}'")
    missing = con.execute(f"SELECT count(*) FROM (({snap}) EXCEPT ({asof}))").fetchone()[0]
    extra = con.execute(f"SELECT count(*) FROM (({asof}) EXCEPT ({snap}))").fetchone()[0]
    if missing or extra:
        raise ArchiveMismatchError(
            f"{state}/{source} at {report_time}: archive lacks {missing} snapshot rows and has {extra} extra"
        )


def _lit(value: str) -> str:
    return value.replace("'", "''")


def replay_archive(con: duckdb.DuckDBPyConnection, state: str, source: str, from_report_time: date) -> list[date]:
    """Rebuild the archive from stored snapshots, starting at one version.

    Drops archive rows at or after from_report_time and re-derives each
    version in order, verifying each. This is the only way history is patched:
    replace a snapshot, then replay forward from it. No pipeline code re-runs.
    """
    con.execute(
        f"DELETE FROM {ARCHIVE} WHERE state = ? AND source = ? AND report_time >= ?",
        [state, source, from_report_time],
    )
    versions = _snapshot_versions(con, state, source, from_report_time)
    for version in versions:
        added = materialize_version(con, state, source, version)
        verify_version(con, state, source, version)
        log.info("archive %s/%s %s: %d rows", state, source, version, added)
    return versions


def ingest_run(
    con: duckdb.DuckDBPyConnection,
    parquet_path: str | Path,
    state: str,
    source: str,
    report_time: date,
    file_source: str | None = None,
) -> list[date]:
    """Load one pipeline run's canonical output: write the snapshot, then update the archive.

    One transaction, so a failed check leaves the lake untouched. Handles the
    normal append, a re-run of the same report_time, and a snapshot that lands
    before later ones (the later versions are replayed). Returns the replayed versions.
    """
    con.execute("BEGIN")
    try:
        write_snapshot(con, parquet_path, state, source, report_time, file_source)
        versions = replay_archive(con, state, source, report_time)
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    return versions
