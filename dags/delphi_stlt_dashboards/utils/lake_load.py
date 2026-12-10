"""Load one run's canonical output files into the DuckLake."""

from __future__ import annotations

import logging
from datetime import date, datetime, time
from pathlib import Path
from typing import TYPE_CHECKING

from dags.common.pipeline.ducklake.ingest import ingest_run
from dags.common.pipeline.ducklake.tables import CANONICAL_COLUMNS, SNAPSHOT

if TYPE_CHECKING:
    import duckdb

log = logging.getLogger(__name__)

_COMPARED = ", ".join(c for c in CANONICAL_COLUMNS if c != "report_time")


def lake_source(state: str, pipeline: str) -> str:
    """The source name cast-api serves a pipeline's rows under; the files on disk keep the pipeline's own name."""
    return f"stlt_dash_{state}_{pipeline}"


def _report_time(con: duckdb.DuckDBPyConnection, path: Path):
    """The single report_time (a timestamp, or a date for older files) the canonical file carries."""
    times = [row[0] for row in con.execute("SELECT DISTINCT report_time FROM read_parquet(?)", [str(path)]).fetchall()]
    if len(times) != 1:
        raise ValueError(f"{path} must hold exactly one report_time, found {len(times)}")
    # A pipeline that still writes the run date (a Date) versions at midnight UTC of that day.
    return times[0] if isinstance(times[0], datetime) else datetime.combine(times[0], time())


def _repeats_newest_snapshot(
    con: duckdb.DuckDBPyConnection, path: Path, state: str, source: str, report_time
) -> bool:  # `source` is the lake name; the file carries the pipeline name
    """True when the file is a later pull holding exactly the rows of the newest stored snapshot.

    Only a pull after every stored version can be skipped. A rerun or a backfill goes through
    `ingest_run`, since skipping it would leave a stale or missing version.
    """
    latest = con.execute(
        f"SELECT max(report_time) FROM {SNAPSHOT} WHERE state = ? AND source = ?", [state, source]
    ).fetchone()[0]
    if latest is None or report_time <= latest:
        return False
    stored = f"SELECT {_COMPARED} FROM {SNAPSHOT} WHERE state = ? AND source = ? AND report_time = ?"
    incoming = f"SELECT {_COMPARED} FROM (SELECT * REPLACE ('{source}' AS source) FROM read_parquet(?))"
    params = [state, source, latest, str(path)]
    new_only = con.execute(
        f"SELECT count(*) FROM (({incoming}) EXCEPT ({stored}))", [params[3], *params[:3]]
    ).fetchone()[0]
    old_only = con.execute(
        f"SELECT count(*) FROM (({stored}) EXCEPT ({incoming}))", [*params[:3], params[3]]
    ).fetchone()[0]
    return new_only == 0 and old_only == 0


def load_one(
    con: duckdb.DuckDBPyConnection, data_dir: Path, as_of: date, state: str, pipeline: str
) -> tuple[str, datetime | None]:
    """Load one pipeline's canonical file for `as_of` if it holds something the lake does not.

    Returns ("new_data" | "unchanged" | "missing", the file's report_time). Unlike `load_canonical`,
    a file whose report_time the lake already holds is left alone, so a scheduler can call this
    after every pull, including pulls the pipeline skipped because the raw bytes had not changed.
    """
    path = data_dir / "canonical" / state / pipeline / f"canonical_{as_of}.parquet"
    if not path.exists():
        return "missing", None
    source = lake_source(state, pipeline)
    report_time = _report_time(con, path)
    latest = con.execute(
        f"SELECT max(report_time) FROM {SNAPSHOT} WHERE state = ? AND source = ?", [state, source]
    ).fetchone()[0]
    if latest is not None and report_time <= latest:
        return "unchanged", report_time
    if _repeats_newest_snapshot(con, path, state, source, report_time):
        log.info("lake: %s unchanged, skipping %s", source, report_time)
        return "unchanged", report_time
    ingest_run(con, path, state, source, report_time, file_source=pipeline)
    return "new_data", report_time


def load_canonical(con: duckdb.DuckDBPyConnection, data_dir: Path, as_of: date) -> list[str]:
    """Ingest every `canonical/<state>/<source>/canonical_<as_of>.parquet` the run wrote.

    `as_of` (the Eastern run date) only picks the files; each file carries its own report_time.

    A new date whose data is identical to the newest stored snapshot is skipped, so a source
    that updates weekly gets a new version only when it changes. Reruns and backfills always load.
    Returns the lake source names that were loaded.
    """
    loaded = []
    for path in sorted((data_dir / "canonical").glob(f"*/*/canonical_{as_of}.parquet")):
        state, pipeline = path.parts[-3], path.parts[-2]
        source = lake_source(state, pipeline)
        report_time = _report_time(con, path)
        if _repeats_newest_snapshot(con, path, state, source, report_time):
            log.info("lake: %s unchanged, skipping %s", source, report_time)
            continue
        ingest_run(con, path, state, source, report_time, file_source=pipeline)
        loaded.append(source)
    return loaded
