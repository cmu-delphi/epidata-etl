"""Did a pull come back smaller than the one before? (docs/STLT_LOCAL_SCHEDULE.md, "Shrinking")

A pull can succeed and still be wrong: a dashboard is redesigned, a table is renamed, and the pipeline
loads half of what it used to without an error. This compares each good pull's size with the previous
good pull's. Pure rules, no I/O beyond reading the canonical file.
"""

from __future__ import annotations

from pathlib import Path

import duckdb

#: Total rows may fall by this share between two pulls before it is called shrinking. Sources that
#: publish a rolling window lose a week as they gain one; a redesign loses far more.
ROWS_DROP = 0.2


def measure_rows(con: duckdb.DuckDBPyConnection, path: Path) -> dict[str, int]:
    """Rows per indicator (`measure`) in one canonical file."""
    rows = con.execute("SELECT measure, count(*) FROM read_parquet(?) GROUP BY measure", [str(path)]).fetchall()
    return {measure: count for measure, count in rows}


def shrink(before: dict[str, int] | None, after: dict[str, int]) -> dict | None:
    """What was lost between two pulls, or None when nothing worth flagging was.

    Flags any indicator that had rows before and has none now, and a fall in total rows of more than
    `ROWS_DROP`. Growth, and a first pull with nothing to compare with, are never flagged.
    """
    if not before:
        return None
    lost = sorted(measure for measure, count in before.items() if count and not after.get(measure))
    rows_before, rows_after = sum(before.values()), sum(after.values())
    fewer_rows = rows_after < rows_before * (1 - ROWS_DROP)
    if not lost and not fewer_rows:
        return None
    return {
        "lost": lost,
        "measures_before": len(before),
        "rows_before": rows_before,
        "rows_after": rows_after,
    }


def describe(found: dict) -> str:
    """One shrink, in words."""
    parts = []
    if found["lost"]:
        names = ", ".join(found["lost"][:3]) + (f" and {len(found['lost']) - 3} more" if len(found["lost"]) > 3 else "")
        parts.append(f"lost {len(found['lost'])} of {found['measures_before']} indicators ({names})")
    if found["rows_after"] < found["rows_before"] * (1 - ROWS_DROP):
        parts.append(f"rows fell from {found['rows_before']:,} to {found['rows_after']:,}")
    return "; ".join(parts)
