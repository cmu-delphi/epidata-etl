"""Temporal + geographic alignment for comparing state-scraped epi signals to federal ones.

Every series is resampled onto a canonical weekly key: ``week_end``, the
Saturday ending the MMWR epi week (MMWR weeks run Sunday-Saturday). All the
``WEEK_CONVENTIONS`` in mapping.py describe how a source's raw date column
maps onto that key; ``to_weekly`` is where that mapping actually happens.
"""

from __future__ import annotations

import datetime
import functools
from pathlib import Path

import polars as pl

DEFAULT_POPULATION_PATH = Path(__file__).parent / "reference" / "state_population.csv"


def mmwr_week_end(dates: pl.Expr) -> pl.Expr:
    """Map a Date expr to the Saturday ending its MMWR week (Sat maps to itself).

    Polars ``dt.weekday()`` is ISO: Monday=1 ... Sunday=7. Days-to-next-Saturday
    is ``(13 - weekday) % 7`` (avoids relying on Python's negative-mod behavior
    inside the expression): weekday=6 (Sat) -> 0; weekday=7 (Sun) -> 6; weekday=1
    (Mon) -> 5.
    """
    offset_days = (13 - dates.dt.weekday()) % 7
    return dates + offset_days * pl.duration(days=1)


def epiweek_to_week_end(epiweek: int) -> datetime.date:
    """Convert a YYYYWW MMWR epiweek int (e.g. 202340) to that week's ending Saturday.

    MMWR week 1 of year Y is the Sun-Sat week containing January 4th of Y
    (equivalently: the first week with >=4 days in Y). Given that, week N's
    ending Saturday is week 1's ending Saturday plus (N - 1) weeks.
    """
    year, week = divmod(epiweek, 100)
    jan4 = datetime.date(year, 1, 4)
    # Python's date.weekday(): Monday=0 ... Sunday=6. Convert to Sunday=0 ... Saturday=6.
    dow_sun0 = (jan4.weekday() + 1) % 7
    week1_end = jan4 + datetime.timedelta(days=6 - dow_sun0)
    return week1_end + datetime.timedelta(weeks=week - 1)


def to_weekly(
    df: pl.DataFrame,
    *,
    date_col: str,
    value_col: str,
    convention: str,
    agg: str,
) -> pl.DataFrame:
    """Resample a raw series onto the canonical ``week_end`` key.

    ``convention`` describes what ``date_col`` means in the source:
      - "mmwr": any day within the MMWR week (daily data groups into weeks this way).
      - "iso": a date labeling an ISO week (Mon-Sun). We take that ISO week's
        ending Sunday and use the Saturday one day earlier as the week_end key.
        This is a documented 1-day skew, not a claim that ISO and MMWR weeks
        coincide -- it is the simplest defensible mapping between the two
        week-numbering systems and should be revisited if precision matters.
      - "week_ending_sat": date_col IS already the week-ending Saturday; we
        still route it through mmwr_week_end to validate/snap it.
      - "week_ending_sun": date_col is a week-ending Sunday; week_end = date - 1 day.

    ``agg`` resolves multiple rows landing in the same week: "mean", "sum", or
    "last" (by date_col order). Null values are dropped before aggregating.
    """
    if convention not in ("mmwr", "iso", "week_ending_sat", "week_ending_sun"):
        raise ValueError(f"unknown convention: {convention!r}")
    if agg not in ("mean", "sum", "last"):
        raise ValueError(f"unknown agg: {agg!r}")

    work = df.select(pl.col(date_col).alias("_date"), pl.col(value_col).alias("_value")).drop_nulls()

    if convention in ("mmwr", "week_ending_sat"):
        work = work.with_columns(mmwr_week_end(pl.col("_date")).alias("week_end"))
    elif convention == "iso":
        # ISO week's ending Sunday: advance to next Monday (weekday 1), then back one day.
        iso_sunday = pl.col("_date") + ((8 - pl.col("_date").dt.weekday()) % 7) * pl.duration(days=1)
        work = work.with_columns((iso_sunday - pl.duration(days=1)).alias("week_end"))
    else:  # week_ending_sun
        work = work.with_columns((pl.col("_date") - pl.duration(days=1)).alias("week_end"))

    if agg == "mean":
        out = work.group_by("week_end").agg(pl.col("_value").mean().alias("value"))
    elif agg == "sum":
        out = work.group_by("week_end").agg(pl.col("_value").sum().alias("value"))
    else:  # last, by date_col order
        out = (
            work.sort("_date")
            .group_by("week_end", maintain_order=True)
            .agg(pl.col("_value").last().alias("value"))
        )

    return out.select(
        pl.col("week_end").cast(pl.Date),
        pl.col("value").cast(pl.Float64),
    ).sort("week_end")


def sum_to_state(df: pl.DataFrame, *, date_col: str, value_col: str, geo_col: str) -> pl.DataFrame:
    """Aggregate county rows to a single state series: sum values per date, drop geo_col."""
    return (
        df.group_by(date_col)
        .agg(pl.col(value_col).sum().alias(value_col))
        .sort(date_col)
        .select(date_col, value_col)
    )


@functools.lru_cache
def load_populations() -> pl.DataFrame:
    """State populations for per-capita normalization.

    Source: 2023 Census population estimates (Vintage 2023, as of July 1
    2023), rounded to the nearest thousand. Columns: state (lowercase 2-letter
    postal code), fips (2-digit string), population (Int64).
    """
    return pl.read_csv(
        DEFAULT_POPULATION_PATH,
        schema_overrides={"state": pl.Utf8, "fips": pl.Utf8, "population": pl.Int64},
    )


def per_capita(df: pl.DataFrame, *, state: str, value_col: str = "value", per: int = 100_000) -> pl.DataFrame:
    """Divide ``value_col`` by the state's population, scaled to a rate per ``per`` people."""
    populations = load_populations()
    row = populations.filter(pl.col("state") == state.lower())
    if row.height == 0:
        raise KeyError(f"unknown state: {state!r}")
    pop = row["population"].item()
    return df.with_columns((pl.col(value_col) / pop * per).alias(value_col))


def align_pair(state_weekly: pl.DataFrame, federal_weekly: pl.DataFrame, *, lag_weeks: int = 0) -> pl.DataFrame:
    """Inner-join two weekly frames on week_end into week_end, value_state, value_federal.

    ``lag_weeks`` shifts the federal series' week_end backward by that many
    weeks before joining. Positive lag = state leads federal by that many
    weeks: state's value at week W is compared against federal's value at
    week W + lag_weeks, by pulling that federal row's key back to W.
    """
    state_side = state_weekly.select(pl.col("week_end"), pl.col("value").alias("value_state"))
    federal_side = federal_weekly.select(
        (pl.col("week_end") - pl.duration(days=7 * lag_weeks)).alias("week_end"),
        pl.col("value").alias("value_federal"),
    )
    return state_side.join(federal_side, on="week_end", how="inner").sort("week_end")
