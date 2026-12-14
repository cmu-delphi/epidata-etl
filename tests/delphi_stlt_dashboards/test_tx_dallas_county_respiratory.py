"""Dallas County respiratory dashboard — past seasons from the kept `RSV` and `hospital2` tables.

Those tables are keyed by season and CDC week only, so dates are derived. The county labels the week ending
2026-01-03 (MMWR 2026 week 1) as 2025-26 week 53 and every later week of that season one less than its MMWR
number; the conversion must follow it, and the past rows must join the live series (same measure, geo and
geo level), with a live row winning any overlap.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest

from projects.tx.dallas_county_respiratory.pipeline import (
    _FLU_MEASURES,
    _NREVSS_COLUMNS,
    _NREVSS_PATHOGENS,
    FLU_HISTORY_FILE,
    RSV_HISTORY_FILE,
    _season_series,
    parse_history,
    pipeline,
    season_week_ending,
)

AS_OF = date(2026, 12, 14)


def _history() -> dict[str, pl.DataFrame]:
    return parse_history(RSV_HISTORY_FILE.read_bytes(), FLU_HISTORY_FILE.read_bytes())


@pytest.mark.parametrize(
    ("season", "week", "has_53", "expected"),
    [
        ("2023-2024", 38, False, date(2023, 9, 23)),
        ("2023-2024", 52, False, date(2023, 12, 30)),
        ("2023-2024", 1, False, date(2024, 1, 6)),
        ("2023-2024", 17, False, date(2024, 4, 27)),
        ("2024-2025", 45, False, date(2024, 11, 9)),
        ("2024-2025", 1, False, date(2025, 1, 4)),
        # The county's own dated table (hospital_2) for 2025-26: 52, 53, 1, 12 and 17.
        ("2025-2026", 52, True, date(2025, 12, 27)),
        ("2025-2026", 53, True, date(2026, 1, 3)),
        ("2025-2026", 1, True, date(2026, 1, 10)),
        ("2025-2026", 12, True, date(2026, 3, 28)),
        ("2025-2026", 17, True, date(2026, 5, 2)),
        # The live NREVSS table's first week this season.
        ("2026-2027", 38, False, date(2026, 9, 26)),
    ],
)
def test_season_week_ending(season: str, week: int, has_53: bool, expected: date) -> None:
    assert season_week_ending(season, week, has_week_53=has_53) == expected


def test_season_week_ending_rejects_weeks_outside_the_season() -> None:
    with pytest.raises(ValueError, match="no week 53"):
        season_week_ending("2024-2025", 53, has_week_53=False)
    with pytest.raises(ValueError, match="outside"):
        season_week_ending("2024-2025", 20, has_week_53=False)
    with pytest.raises(ValueError, match="not a season"):
        season_week_ending("2024-2026", 40, has_week_53=False)


def test_kept_seasons_are_complete_and_consecutive() -> None:
    history = _history()
    rsv, flu = history["rsv_history"], history["flu_positivity_2023_24"]
    weeks = {s: g.height for (s,), g in rsv.group_by("season")}
    assert weeks == {"2023-2024": 32, "2024-2025": 32, "2025-2026": 33}
    assert rsv["reference_time"].n_unique() == rsv.height == 97
    assert (rsv["reference_time"].min(), rsv["reference_time"].max()) == (date(2023, 9, 23), date(2026, 5, 2))
    around_new_year = rsv.filter(pl.col("reference_time").is_between(date(2025, 12, 20), date(2026, 1, 17)))
    assert around_new_year["week"].to_list() == [51, 52, 53, 1, 2]
    assert flu.height == 32
    assert (flu["reference_time"].min(), flu["reference_time"].max()) == (date(2023, 9, 23), date(2024, 4, 27))


def test_a_gap_in_a_kept_season_fails() -> None:
    frame = pl.DataFrame({"CDC Week": [str(w) for w in [*range(38, 53), *range(1, 17)]], "x": ["1"] * 31})
    with pytest.raises(RuntimeError, match="expected"):
        _season_series(frame, "2023-2024", {"value": "x"}, "RSV")


def test_kept_tables_swapped_fail() -> None:
    with pytest.raises(RuntimeError, match="changed shape"):
        parse_history(FLU_HISTORY_FILE.read_bytes(), RSV_HISTORY_FILE.read_bytes())


def _ms(day: date) -> str:
    return str(int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp() * 1000))


def _live_frames(nrevss_week: date) -> dict[str, pl.DataFrame]:
    """One week of each live table; NREVSS's RSV positives are 999 so a win is visible."""
    nrevss_cols = [f"{p} {c}" for p in _NREVSS_PATHOGENS for c in _NREVSS_COLUMNS]
    nrevss = {c: ["0.5" if c.endswith("Percent Positive") else "10"] for c in nrevss_cols} | {
        "RSV Total Positives": ["999"],
        "Week Ending": [_ms(nrevss_week)],
    }
    return {
        "ili_ed_daily": pl.DataFrame({"Date": [_ms(date(2026, 11, 1))], "Data": ["50"]}),
        "flu_hospital_labs": pl.DataFrame({c: ["0.1" if c == "% positive" else "5"] for c in _FLU_MEASURES} | {"Week Ending": [_ms(date(2026, 11, 28))]}),
        "flu_positivity_history": pl.DataFrame({"% Positive Test": ["0.02"], "Week Ending Date": ["4/26/2025"]}),
        "nrevss": pl.DataFrame(nrevss),
    }


def _value(out: pl.DataFrame, week: date, measure: str, geo: str) -> float:
    return out.filter((pl.col("reference_time") == week) & (pl.col("measure") == measure) & (pl.col("geo") == geo))["value"].item()


def test_past_seasons_join_the_live_series() -> None:
    out = pipeline.to_canonical(_live_frames(date(2026, 11, 28)) | _history(), AS_OF)
    live = out.filter(pl.col("reference_time") == date(2026, 11, 28))
    past = out.filter(pl.col("reference_time") < date(2024, 5, 1))
    expected = {
        "rsv_positive_test_count": ("Dallas-Fort Worth", "state_region"),
        "rsv_test_positivity_pct": ("Dallas-Fort Worth", "state_region"),
        "flu_test_positivity_pct": ("48113", "county"),
    }
    assert set(past.select("measure", "geo", "geo_level").unique().rows()) == {(m, *g) for m, g in expected.items()}
    for measure, geo in expected.items():
        assert geo in live.filter(pl.col("measure") == measure).select("geo", "geo_level").rows()
    rsv = out.filter(pl.col("measure") == "rsv_positive_test_count")
    assert rsv.height == 97 + 1
    # The county's dashboard of 2026-04-06 shows week 12 ending 3/28/2026 with 106 positives (7.7%);
    # its 2024-25 week 45 report (ending 11/9/2024) shows 297 (16.9%).
    assert _value(out, date(2026, 3, 28), "rsv_positive_test_count", "Dallas-Fort Worth") == 106
    assert _value(out, date(2026, 3, 28), "rsv_test_positivity_pct", "Dallas-Fort Worth") == pytest.approx(7.65896)
    assert _value(out, date(2024, 11, 9), "rsv_positive_test_count", "Dallas-Fort Worth") == 297
    assert _value(out, date(2026, 1, 3), "rsv_positive_test_count", "Dallas-Fort Worth") == 323
    assert _value(out, date(2026, 1, 10), "rsv_positive_test_count", "Dallas-Fort Worth") == 242
    assert _value(out, date(2023, 9, 23), "flu_test_positivity_pct", "48113") == pytest.approx(1.56021452949781)
    assert _value(out, date(2024, 4, 27), "flu_test_positivity_pct", "48113") == pytest.approx(2.227934875749786)
    assert out.filter(pl.col("measure") == "flu_test_positivity_pct", pl.col("geo") == "48113")["reference_time"].min() == date(2023, 9, 23)


def test_a_live_row_wins_the_overlap() -> None:
    week = date(2026, 1, 3)
    out = pipeline.to_canonical(_live_frames(week) | _history(), AS_OF)
    assert _value(out, week, "rsv_positive_test_count", "Dallas-Fort Worth") == 999
    assert _value(out, week, "rsv_test_positivity_pct", "Dallas-Fort Worth") == pytest.approx(50)
    assert out.filter(pl.col("measure") == "rsv_positive_test_count").height == 97
