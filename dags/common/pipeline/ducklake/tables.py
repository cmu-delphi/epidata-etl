"""Tables in the DuckLake for state and local dashboard data.

Both tables hold the frozen canonical long schema (see the stlt dashboards
`fiftystate.common.schema`); this file mirrors its columns.

- `snapshot`: every value a pipeline run published, one full snapshot per
  (state, source, report_time). Immutable once written, except that a re-run
  or a patch replaces its own report_time.
- `archive`: the same data as a version history. A row exists only where a
  series' value changed (or disappeared, `is_deleted`) at that report_time, so
  "as of D" is "latest row per series with report_time <= D". It is derived
  from `snapshot` and can always be rebuilt from it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from dags.common.pipeline.ducklake.connection import LAKE

if TYPE_CHECKING:
    import duckdb

SCHEMA = "stlt_dash"
SNAPSHOT = f"{LAKE}.{SCHEMA}.snapshot"
ARCHIVE = f"{LAKE}.{SCHEMA}.archive"

# One series at one reference time. report_time is the version axis.
SERIES_KEY = ("state", "source", "measure", "geo_level", "geo", "stratum", "time_type", "reference_time")
VALUE_COLUMNS = ("value", "value_text")
CANONICAL_COLUMNS = (*SERIES_KEY, "report_time", *VALUE_COLUMNS)

_CANONICAL_DDL = """
    state VARCHAR, source VARCHAR, measure VARCHAR, geo_level VARCHAR, geo VARCHAR,
    stratum VARCHAR, time_type VARCHAR, reference_time DATE, report_time TIMESTAMP,
    value DOUBLE, value_text VARCHAR
"""
# Data for one pipeline is always read and rewritten together.
_PARTITION = "(state, source)"


def _table_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    row = con.execute(
        "SELECT count(*) FROM duckdb_tables() WHERE database_name = ? AND schema_name = ? AND table_name = ?",
        [LAKE, SCHEMA, name],
    ).fetchone()
    return bool(row and row[0])


def ensure_tables(con: duckdb.DuckDBPyConnection) -> None:
    """Create the schema and tables if they don't exist. Safe to call every run."""
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {LAKE}.{SCHEMA}")
    for name, extra in (("snapshot", ""), ("archive", ", is_deleted BOOLEAN")):
        if not _table_exists(con, name):
            con.execute(f"CREATE TABLE {LAKE}.{SCHEMA}.{name} ({_CANONICAL_DDL}{extra})")
            con.execute(f"ALTER TABLE {LAKE}.{SCHEMA}.{name} SET PARTITIONED BY {_PARTITION}")
