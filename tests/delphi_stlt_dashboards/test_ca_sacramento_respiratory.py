"""Sacramento County: the 2022/23 and 2023/24 ED seasons from the retired previous-season report.

Its table `SyS` is keyed by MMWR week (40 to 17) and season, with no dates for the older seasons; the pipeline
dates them with the MMWR calendar, and loads them only if the 24/25 column, dated the same way, lands on the
current model's rows.
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl
import pytest

from fiftystate.common.powerbi_http import decode_table
from projects.ca.sacramento_respiratory.pipeline import PRIOR_FILE, check_prior_seasons, prior_seasons


@pytest.fixture(scope="module")
def table() -> pl.DataFrame:
    return decode_table(PRIOR_FILE.read_bytes())


@pytest.fixture(scope="module")
def prior(table: pl.DataFrame) -> pl.DataFrame:
    return prior_seasons(table)


def _value(prior: pl.DataFrame, season: str, week_ending: date, measure: str) -> float:
    row = prior.filter(
        (pl.col("season") == season) & (pl.col("reference_time") == week_ending) & (pl.col("measure") == measure)
    )
    return row["value"].item()


def test_seasons_are_dated_by_the_mmwr_calendar(prior: pl.DataFrame) -> None:
    spans = {
        season: (group["reference_time"].min(), group["reference_time"].max(), group["reference_time"].n_unique())
        for (season,), group in prior.group_by("season")
    }
    assert spans == {
        "22/23": (date(2022, 10, 8), date(2023, 4, 29), 30),
        "23/24": (date(2023, 10, 7), date(2024, 4, 27), 30),
        "24/25": (date(2024, 10, 5), date(2025, 4, 26), 30),
    }
    assert set(prior["reference_time"].dt.weekday()) == {6}  # Saturdays


def test_values_survive_the_parse(prior: pl.DataFrame) -> None:
    # Cells of the frozen table: (season, week) -> week ending.
    assert _value(prior, "22/23", date(2022, 10, 8), "flu_ed_visits_pct") == pytest.approx(0.226156)  # week 40
    assert _value(prior, "23/24", date(2023, 10, 14), "covid_ed_visits_pct") == pytest.approx(1.51)  # week 41
    assert _value(prior, "22/23", date(2023, 1, 7), "rsv_ed_visits_pct") == pytest.approx(0.903517)  # week 1, 2023
    assert _value(prior, "23/24", date(2024, 4, 27), "flu_ed_visits_pct") == pytest.approx(0.646177)  # week 17
    # Percentages, as the current rows are: the current model has 0.619 for this week.
    assert _value(prior, "24/25", date(2024, 10, 12), "covid_ed_visits_pct") == pytest.approx(0.61)
    assert prior.filter(pl.col("season") != "24/25")["value"].null_count() == 0


def _current_from(prior: pl.DataFrame, *, shift_days: int = 0, offset: float = 0.0) -> pl.DataFrame:
    """Current-model rows built from the frozen 24/25 column."""
    return prior.filter((pl.col("season") == "24/25") & pl.col("value").is_not_null()).select(
        pl.col("reference_time") + timedelta(days=shift_days), "measure", pl.col("value") + offset
    )


def test_check_passes_when_24_25_lands_on_the_current_rows(prior: pl.DataFrame) -> None:
    check_prior_seasons(prior, _current_from(prior, offset=0.05))


def test_check_fails_when_the_dating_is_a_week_off(prior: pl.DataFrame) -> None:
    # Each week carries the next week's value, as if the current model were dated a week later.
    current = _current_from(prior).sort("measure", "reference_time").with_columns(
        pl.col("value").shift(-1).over("measure").fill_null(strategy="forward")
    )
    with pytest.raises(RuntimeError, match="differs from the current model"):
        check_prior_seasons(prior, current)


def test_check_fails_when_the_current_model_lacks_24_25(prior: pl.DataFrame) -> None:
    with pytest.raises(RuntimeError, match="has no rows"):
        check_prior_seasons(prior, _current_from(prior, shift_days=7))


def test_check_fails_on_a_scale_change(prior: pl.DataFrame) -> None:
    current = _current_from(prior).with_columns(pl.col("value") / 100)
    with pytest.raises(RuntimeError, match="differs from the current model"):
        check_prior_seasons(prior, current)


def test_a_changed_column_set_fails(table: pl.DataFrame) -> None:
    with pytest.raises(RuntimeError, match="columns changed"):
        prior_seasons(table.drop("RSV 22/23"))
    with pytest.raises(RuntimeError, match="columns changed"):
        prior_seasons(table.with_columns(pl.lit("1").alias("COVID 21/22")))


def test_missing_or_extra_weeks_fail(table: pl.DataFrame) -> None:
    with pytest.raises(RuntimeError, match="one row for each"):
        prior_seasons(table.filter(pl.col("Week") != "52"))
    with pytest.raises(RuntimeError, match="one row for each"):
        prior_seasons(pl.concat([table, table.filter(pl.col("Week") == "52").with_columns(pl.lit("53").alias("Week"))]))


def test_a_start_date_off_the_mmwr_calendar_fails(table: pl.DataFrame) -> None:
    shifted = table.with_columns((pl.col("Start Date").cast(pl.Int64) + 7 * 86_400_000).cast(pl.String))
    with pytest.raises(RuntimeError, match="but MMWR says"):
        prior_seasons(shifted)


def test_an_empty_older_value_fails(table: pl.DataFrame) -> None:
    blank = table.with_columns(pl.when(pl.col("Week") == "45").then(None).otherwise(pl.col("Flu 23/24")).alias("Flu 23/24"))
    with pytest.raises(RuntimeError, match="is empty"):
        prior_seasons(blank)
