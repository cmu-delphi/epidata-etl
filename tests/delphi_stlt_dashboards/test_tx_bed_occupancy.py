"""Texas bed occupancy — the frozen historical file joins the current one without seams.

DSHS left the weeks before 2024-11-02 in a separate item with no RSV column; the pipeline keeps a copy
in its folder. Its rows must come out under the same geo and measure names as the current file's, its
incomplete last week (2024-05-11) must be dropped, and RSV must simply have no rows before 2024-11-02.
"""

from __future__ import annotations

from datetime import date, datetime

import polars as pl
import pytest

from projects.tx.bed_occupancy.pipeline import HISTORY_FILE, pipeline, with_history


def _current(week: datetime) -> pl.DataFrame:
    """A current-file slice: one week, statewide and one region, both bed types."""
    rows = [
        {"week_ending": week, "geo": geo, "bed_type": bed_type, "all_occ": 80.0, "covid_occ": 1.0, "flu_occ": 2.0, "rsv_occ": 0.5}
        for geo in ("Statewide", "PHR 4/5N")
        for bed_type in ("ICU", "Inpatient")
    ]
    return pl.DataFrame(rows)


def _canonical(current: pl.DataFrame) -> pl.DataFrame:
    return pipeline.to_canonical({"bed_occupancy": with_history(current, HISTORY_FILE.read_bytes())}, date(2026, 12, 14))


def test_history_drops_the_incomplete_last_week() -> None:
    frame = with_history(_current(datetime(2024, 11, 2)), HISTORY_FILE.read_bytes())
    weeks = frame["week_ending"].cast(pl.Date).filter(frame["week_ending"].cast(pl.Date) < date(2024, 11, 2))
    assert weeks.min() == date(2022, 11, 26)
    assert weeks.max() == date(2024, 5, 4)
    assert weeks.n_unique() == 76


def test_history_joins_the_current_series() -> None:
    out = _canonical(_current(datetime(2024, 11, 2)))
    history = out.filter(pl.col("reference_time") < date(2024, 11, 2))
    current = out.filter(pl.col("reference_time") == date(2024, 11, 2))
    assert history.height == 76 * 9 * 6
    assert set(zip(history["geo"], history["geo_level"])) >= set(zip(current["geo"], current["geo_level"]))
    assert ("tx", "state") in set(zip(history["geo"], history["geo_level"]))
    assert set(history["measure"]) == set(current["measure"]) - {"rsv_icu_bed_occupancy_pct", "rsv_inpatient_bed_occupancy_pct"}


def test_history_values_survive_the_parse() -> None:
    out = _canonical(_current(datetime(2024, 11, 2)))

    def value(week: date, geo: str, measure: str) -> float:
        return out.filter((pl.col("reference_time") == week) & (pl.col("geo") == geo) & (pl.col("measure") == measure))["value"].item()

    # Cells of the historical file's Data sheet.
    assert value(date(2022, 11, 26), "tx", "inpatient_bed_occupancy_pct") == pytest.approx(79.1)
    assert value(date(2022, 11, 26), "PHR 1", "covid_icu_bed_occupancy_pct") == pytest.approx(2.6)
    assert value(date(2023, 12, 30), "PHR 4/5N", "icu_bed_occupancy_pct") == pytest.approx(87.5)
    assert value(date(2023, 12, 30), "PHR 4/5N", "flu_inpatient_bed_occupancy_pct") == pytest.approx(0.5)


def test_a_current_file_reaching_into_the_history_fails() -> None:
    with pytest.raises(RuntimeError, match="inside the historical weeks"):
        with_history(_current(datetime(2024, 5, 11)), HISTORY_FILE.read_bytes())
