"""Validation history store — one long-format parquet per pipeline.

data/validation/history/{state}/{source}.parquet accumulates one batch of
metric rows per validation run (see metrics.py for scopes). Band checks read
the trailing window from here instead of re-scanning raw/processed archives.

Idempotency: rows are keyed by (run_key, raw_digest); re-validating the same
as_of with unchanged raw replaces its rows instead of appending, so repeated
manual runs don't collapse band variance toward zero.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from fiftystate.validation import model

HISTORY_SCHEMA: dict[str, pl.DataType] = {
    "run_ts": pl.Datetime("us", "UTC"),
    "run_key": pl.String,  # as_of (or run date) — replace-key together with raw_digest
    "raw_digest": pl.String,
    "scope": pl.String,  # raw | frame | column
    "name": pl.String,
    "bytes": pl.Int64,
    "n_parts": pl.Int64,
    "rows": pl.Int64,
    "schema_fp": pl.String,
    "max_date": pl.String,
    "dtype": pl.String,
    "null_frac": pl.Float64,
    "num_min": pl.Float64,
    "num_max": pl.Float64,
    "n_unique": pl.Int64,
    "domain": pl.String,  # JSON list for low-cardinality string columns
}


def history_path(state: str, source: str) -> Path:
    return model.VALIDATION_DIR / "history" / state.lower() / f"{source.lower()}.parquet"


def load_history(state: str, source: str) -> pl.DataFrame:
    path = history_path(state, source)
    if not path.exists():
        return pl.DataFrame(schema=HISTORY_SCHEMA)
    return pl.read_parquet(path)


def append_history(state: str, source: str, rows: list[dict[str, Any]]) -> Path:
    """Append (or replace, on matching run_key+raw_digest) one run's metric rows."""
    path = history_path(state, source)
    new = pl.DataFrame(rows, schema=HISTORY_SCHEMA) if rows else pl.DataFrame(schema=HISTORY_SCHEMA)
    existing = load_history(state, source)
    if not existing.is_empty() and not new.is_empty():
        keys = new.select("run_key", "raw_digest").unique()
        # nulls_equal=True: raw_digest is null whenever a run has no RawArtifact
        # (e.g. re-validating from disk with raw=None). Polars anti-joins never
        # match null keys by default, so without this a re-run with the same
        # run_key and a null raw_digest would append instead of replace,
        # duplicating rows and collapsing MAD bands toward the duplicated value.
        existing = existing.join(keys, on=["run_key", "raw_digest"], how="anti", nulls_equal=True)
    combined = pl.concat([existing, new], how="vertical")
    path.parent.mkdir(parents=True, exist_ok=True)
    combined.write_parquet(path, compression="zstd")
    return path


def n_history_runs(history: pl.DataFrame) -> int:
    """Distinct prior validation runs (run_key granularity)."""
    if history.is_empty():
        return 0
    return history.select(pl.col("run_key").n_unique()).item()


def trailing(history: pl.DataFrame, scope: str, name: str, window: int = 30) -> pl.DataFrame:
    """Last `window` runs' rows for one scope/name, oldest -> newest."""
    subset = history.filter((pl.col("scope") == scope) & (pl.col("name") == name)).sort("run_ts")
    return subset.tail(window)


def last_run_rows(history: pl.DataFrame, scope: str) -> pl.DataFrame:
    """All rows of the given scope from the most recent run in history."""
    if history.is_empty():
        return history
    last_key = history.sort("run_ts").select(pl.col("run_key").last()).item()
    return history.filter((pl.col("run_key") == last_key) & (pl.col("scope") == scope))
