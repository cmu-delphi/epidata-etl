"""Load one run's canonical output files into the DuckLake."""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from dags.common.pipeline.ducklake.ingest import ingest_run
from dags.common.pipeline.ducklake.tables import CANONICAL_COLUMNS, SNAPSHOT

if TYPE_CHECKING:
    import duckdb

log = logging.getLogger(__name__)

_COMPARED = ", ".join(c for c in CANONICAL_COLUMNS if c != "report_time")


def _repeats_newest_snapshot(
    con: duckdb.DuckDBPyConnection, path: Path, state: str, source: str, as_of: date
) -> bool:
    """True when the file is a later date holding exactly the rows of the newest stored snapshot.

    Only a date after every stored version can be skipped. A rerun or a backfill goes through
    `ingest_run`, since skipping it would leave a stale or missing version.
    """
    latest = con.execute(
        f"SELECT max(report_time) FROM {SNAPSHOT} WHERE state = ? AND source = ?", [state, source]
    ).fetchone()[0]
    if latest is None or as_of <= latest:
        return False
    stored = f"SELECT {_COMPARED} FROM {SNAPSHOT} WHERE state = ? AND source = ? AND report_time = ?"
    incoming = f"SELECT {_COMPARED} FROM read_parquet(?)"
    params = [state, source, latest, str(path)]
    new_only = con.execute(f"SELECT count(*) FROM (({incoming}) EXCEPT ({stored}))", [params[3], *params[:3]]).fetchone()[0]
    old_only = con.execute(f"SELECT count(*) FROM (({stored}) EXCEPT ({incoming}))", [*params[:3], params[3]]).fetchone()[0]
    return new_only == 0 and old_only == 0


def load_canonical(con: duckdb.DuckDBPyConnection, data_dir: Path, as_of: date) -> list[str]:
    """Ingest every `canonical/<state>/<source>/canonical_<as_of>.parquet` the run wrote.

    A new date whose data is identical to the newest stored snapshot is skipped, so a source
    that updates weekly gets a new version only when it changes. Reruns and backfills always load.
    Returns the ids (`state/source`) that were loaded.
    """
    loaded = []
    for path in sorted((data_dir / "canonical").glob(f"*/*/canonical_{as_of}.parquet")):
        state, source = path.parts[-3], path.parts[-2]
        if _repeats_newest_snapshot(con, path, state, source, as_of):
            log.info("lake: %s/%s unchanged, skipping %s", state, source, as_of)
            continue
        ingest_run(con, path, state, source, as_of)
        loaded.append(f"{state}/{source}")
    return loaded
