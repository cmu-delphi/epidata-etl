"""Fault injectors for calibrating the divergence detector (metrics.py).

Used ONLY to synthetically corrupt known-good weekly (``week_end, value``)
frames and confirm each corruption is caught -- without this the detector's
false-negative rate is unknown, and silent-wrong is the failure mode this
system fears most (see notes/failure-modes.md). Never used on real data paths.
"""

from __future__ import annotations

import random

import polars as pl


def unit_change(df: pl.DataFrame, factor: float = 1000.0) -> pl.DataFrame:
    """Scale values by a constant factor -- stands in for a unit mixup (e.g. count vs rate)."""
    return df.with_columns((pl.col("value") * factor).alias("value"))


def sign_flip(df: pl.DataFrame) -> pl.DataFrame:
    """Negate all values."""
    return df.with_columns((-pl.col("value")).alias("value"))


def truncate_tail(df: pl.DataFrame, n_weeks: int = 8) -> pl.DataFrame:
    """Drop the last n_weeks rows (by week_end order) -- stands in for a stalled scraper."""
    ordered = df.sort("week_end")
    return ordered.head(max(ordered.height - n_weeks, 0))


def staleness(df: pl.DataFrame, n_weeks: int = 8) -> pl.DataFrame:
    """Freeze the value at its value from n_weeks ago for the last n_weeks rows."""
    ordered = df.sort("week_end")
    values = ordered["value"].to_list()
    n = len(values)
    frozen = list(values)
    for i in range(max(n - n_weeks, 0), n):
        source_idx = i - n_weeks
        if source_idx >= 0:
            frozen[i] = values[source_idx]
    return ordered.with_columns(pl.Series("value", frozen))


def cumulative(df: pl.DataFrame) -> pl.DataFrame:
    """Replace incident values with their running sum -- the cumulative-vs-incident mistake."""
    ordered = df.sort("week_end")
    return ordered.with_columns(pl.col("value").cum_sum().alias("value"))


def column_swap(df: pl.DataFrame, rng_seed: int = 0) -> pl.DataFrame:
    """Deterministically shuffle values -- stands in for scraping the wrong column."""
    ordered = df.sort("week_end")
    values = ordered["value"].to_list()
    rng = random.Random(rng_seed)
    shuffled = list(values)
    rng.shuffle(shuffled)
    return ordered.with_columns(pl.Series("value", shuffled))
