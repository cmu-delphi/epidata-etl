"""Per-run metrics extraction — the rows that become validation history.

Metrics are captured in one long-format table (see history.py) at three scopes:
- "raw": whole raw artifact (total bytes, part count, digest)
- "frame": one processed output frame (rows, schema fingerprint, max data date)
- "column": one column of a frame (dtype, null fraction, numeric min/max,
  categorical domain for low-cardinality string columns)

History-derived bands (checks.py) compare a run's metrics against the trailing
history of the same scope/name, avoiding per-source threshold tuning.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime, timezone
from typing import Any

import polars as pl

from fiftystate.common.raw import RawArtifact

# String columns with at most this many distinct values are treated as
# categorical and their sorted domain recorded for drift detection.
MAX_DOMAIN_CARDINALITY = 30
_DOMAIN_VALUE_MAXLEN = 80

# Date-string formats we attempt, in order, when a candidate column is String.
_DATE_FORMATS = ["%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y", "%Y/%m/%d", "%B %d, %Y", "%b %d, %Y", "%B %d, %y", "%b %d, %y"]
_DATE_NAME_RE = re.compile(r"date|week|month", re.IGNORECASE)


def schema_fingerprint(df: pl.DataFrame) -> str:
    """Stable hash of the (column, dtype) set — column order ignored."""
    items = sorted(f"{name}:{dtype}" for name, dtype in df.schema.items())
    return hashlib.sha256("\n".join(items).encode()).hexdigest()[:16]


def _try_parse_dates(series: pl.Series) -> pl.Series | None:
    """Parse a String series to Date; None unless >=80% of non-nulls parse."""
    sample = series.drop_nulls().head(500)
    if sample.is_empty():
        return None
    def parse(s: pl.Series, fmt: str) -> pl.Series:
        # %Y reads a two-digit year like "26" as 26 AD; treat that as no match.
        out = s.str.strptime(pl.Date, fmt, strict=False)
        return out.set(out.dt.year() < 1900, None)

    for fmt in _DATE_FORMATS:
        if parse(sample, fmt).null_count() <= 0.2 * sample.len():
            return parse(series, fmt)
    return None


def detect_date_series(df: pl.DataFrame, override: str | None = None) -> tuple[str, pl.Series] | None:
    """Find the frame's data-date column, returning (name, Date series).

    Preference: explicit `override` (pipeline config) > native Date/Datetime
    columns > String columns whose name mentions date/week/month and whose
    values parse as dates. Returns None if nothing qualifies — callers must
    treat that as "staleness not checkable", never as an error.
    """
    candidates = [c for c in ([override] if override else df.columns) if c in df.columns]
    # Native temporal dtypes win regardless of name.
    for col in candidates:
        dtype = df.schema[col]
        if dtype == pl.Date:
            return col, df[col]
        if isinstance(dtype, pl.Datetime):
            return col, df[col].dt.date()
    for col in candidates:
        if df.schema[col] == pl.String and (override or _DATE_NAME_RE.search(col)):
            parsed = _try_parse_dates(df[col])
            if parsed is not None:
                return col, parsed
    return None


def raw_metric_row(raw: RawArtifact) -> dict[str, Any]:
    return {
        "scope": "raw",
        "name": "",
        "bytes": sum(len(v) for v in raw.parts.values()),
        "n_parts": len(raw.parts),
    }


def _column_metric_row(frame_name: str, col: str, series: pl.Series) -> dict[str, Any]:
    row: dict[str, Any] = {
        "scope": "column",
        "name": f"{frame_name}/{col}",
        "dtype": str(series.dtype),
        "null_frac": (series.null_count() / series.len()) if series.len() else 0.0,
    }
    if series.dtype.is_numeric():
        non_null = series.drop_nulls()
        if not non_null.is_empty():
            row["num_min"] = float(non_null.min())
            row["num_max"] = float(non_null.max())
    elif series.dtype == pl.String:
        n_unique = series.n_unique()
        row["n_unique"] = n_unique
        if n_unique <= MAX_DOMAIN_CARDINALITY:
            values = sorted(v[:_DOMAIN_VALUE_MAXLEN] for v in series.drop_nulls().unique().to_list())
            row["domain"] = json.dumps(values)
    return row


def frame_metric_rows(
    frame_name: str, df: pl.DataFrame, date_column: str | None = None
) -> list[dict[str, Any]]:
    """One frame-scope row plus one column-scope row per column."""
    detected = detect_date_series(df, override=date_column)
    max_date: str | None = None
    if detected is not None:
        max_val = detected[1].drop_nulls().max()
        if max_val is not None:
            max_date = max_val.isoformat()
    frame_row: dict[str, Any] = {
        "scope": "frame",
        "name": frame_name,
        "rows": df.height,
        "schema_fp": schema_fingerprint(df),
        "max_date": max_date,
    }
    rows = [frame_row]
    for col in df.columns:
        rows.append(_column_metric_row(frame_name, col, df[col]))
    return rows


def collect_metric_rows(
    raw: RawArtifact | None,
    frames: dict[str, pl.DataFrame] | None,
    *,
    raw_digest: str | None,
    run_ts: datetime | None = None,
    as_of: date | None = None,
    date_column: str | None = None,
) -> list[dict[str, Any]]:
    """All history rows for one validation run, stamped with run identity."""
    run_ts = run_ts or datetime.now(timezone.utc)
    run_key = (as_of or run_ts.date()).isoformat()
    rows: list[dict[str, Any]] = []
    if raw is not None:
        rows.append(raw_metric_row(raw))
    for name, df in (frames or {}).items():
        rows.extend(frame_metric_rows(name, df, date_column=date_column))
    for row in rows:
        row.update(run_ts=run_ts, run_key=run_key, raw_digest=raw_digest)
    return rows
