"""Los Angeles RESPWatch: the 2023-24 laboratory counts from the frozen copy of the viruses model's `Summary`.

The current table (`Summary (2)`) holds one season. The frozen file adds the 2023-24 season's test counts,
counts only: that season's positivity stays the series published from the other tables, the counts must
agree with it, the current table wins any overlap, and the file's first four weeks (the tail of 2022-23,
which disagree with the published positivity) are left out.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone

import polars as pl
import pytest

from projects.ca.los_angeles_respwatch.pipeline import (
    _CENSUS_MEASURES,
    _DEATH_MEASURES,
    _LAB_FLU_TYPES,
    _LAB_HISTORY,
    _LAB_VIRUSES,
    _PIC_MEASURES,
    LAB_2023_24_FILE,
    lab_tests_2023_24,
    pipeline,
)

REPORT = date(2026, 12, 14)
LAB_COUNTS = {measure for v in _LAB_VIRUSES for measure in (f"{v}_positive_test_count", f"{v}_test_count")} | set(
    _LAB_FLU_TYPES.values()
)


def _ms(day: date) -> str:
    return str(int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp() * 1000))


def _text(rows: list[dict[str, str]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema={column: pl.String for column in rows[0]})


def _season_table(frozen: pl.DataFrame) -> pl.DataFrame:
    """The season-comparison table's 2023-24 columns, as fractions computed from the frozen counts."""
    columns = {"flu": "Flu 2023-24", "rsv": "RSV 2023-24", "covid": "COVID 2023-24"}
    return frozen.select(
        pl.col("MMWR Week").alias("MMWR week"),
        *[
            (pl.col(_LAB_VIRUSES[v][0]).cast(pl.Float64) / pl.col(_LAB_VIRUSES[v][1]).cast(pl.Float64)).cast(pl.String).alias(c)
            for v, c in columns.items()
        ],
    )


def _frames(current_week: date = date(2026, 10, 10)) -> dict[str, pl.DataFrame]:
    """One row of every pulled table, the season-comparison table for 2023-24, and the frozen counts."""
    frozen = lab_tests_2023_24(LAB_2023_24_FILE.read_bytes())
    lab_columns = [c for columns in _LAB_VIRUSES.values() for c in columns] + list(_LAB_FLU_TYPES)
    week = _ms(date(2026, 10, 10))
    return {
        "lab_tests": _text([{"End Date": _ms(current_week), **{c: "0.5" if "%" in c else "1000" for c in lab_columns}}]),
        "lab_positivity_history": _text([{"End": _ms(date(2023, 9, 30)), **{c: "0.01" for c in _LAB_HISTORY}}]),
        "lab_positivity_by_season": _season_table(frozen),
        "wastewater": _text([{"Week ending date": week, **{v: "0.0001" for v in ["COVID-19", "RSV", "Influenza A", "Influenza B"]}}]),
        "wastewater_history": _text([{"Week": "45", "Covid 2023-2024": "0.0001"}]),
        "ed_visits": _text([{"CDCWeek": "45", "Disease": "Covid", "2023-2024": "0.01"}]),
        "hosp_census": _text([{"Week Ending": week, **{c: "10" for c in _CENSUS_MEASURES}}]),
        "hosp_admissions": _text([{"MMWR Week": "45", "Covid 2023-2024": "10"}]),
        "deaths": _text([{"Week Ending Date": week, **{c: "1" for c in _DEATH_MEASURES}}]),
        "pic_deaths": _text([{"Week ending date": "10/10/2026", **{c: "1" for c in _PIC_MEASURES}}]),
        "pic_mortality": _text([{"Week Ending Date": week, "Observed PIC mortality": "5"}]),
        "misc": _text([{"Month": _ms(date(2026, 9, 1)), "Confirmed Cases": "1"}]),
        "lab_tests_2023_24": frozen,
    }


def _value(out: pl.DataFrame, week: date, measure: str) -> float:
    return out.filter((pl.col("reference_time") == week) & (pl.col("measure") == measure))["value"].item()


def test_frozen_file_is_the_copy_the_readme_records() -> None:
    digest = hashlib.sha256(LAB_2023_24_FILE.read_bytes()).hexdigest()
    assert digest in (LAB_2023_24_FILE.parent / "README.md").read_text()


def test_frozen_table_keeps_the_2023_24_season() -> None:
    frozen = lab_tests_2023_24(LAB_2023_24_FILE.read_bytes())
    assert frozen.height == 52
    assert sorted(frozen["MMWR Week"].cast(pl.Int32).to_list()) == list(range(1, 53))
    assert frozen["End Date"].cast(pl.Int64).min() == int(_ms(date(2023, 10, 7)))
    assert frozen["End Date"].cast(pl.Int64).max() == int(_ms(date(2024, 9, 28)))


def test_counts_are_added_and_positivity_is_untouched() -> None:
    out = pipeline.to_canonical(_frames(), REPORT)
    season = out.filter(pl.col("reference_time").is_between(date(2023, 10, 7), date(2024, 9, 28)))
    counts = season.filter(pl.col("measure").is_in(LAB_COUNTS))
    assert set(counts["measure"]) == LAB_COUNTS
    assert counts.height == 52 * len(LAB_COUNTS)
    # Only flu, RSV and SARS-CoV-2 have positivity for that season, one value a week, from the season table.
    positivity = season.filter(pl.col("measure").str.ends_with("_test_positivity_pct"))
    assert sorted(set(positivity["measure"])) == ["covid_test_positivity_pct", "flu_test_positivity_pct", "rsv_test_positivity_pct"]
    assert positivity.height == 3 * 52
    # Cells of the frozen table.
    assert _value(out, date(2023, 10, 7), "flu_test_count") == 3839
    assert _value(out, date(2023, 12, 23), "flu_a_positive_test_count") == 2154
    # Nothing before the season's first week: the tail of 2022-23 disagrees with the published positivity.
    assert out.filter(pl.col("measure").is_in(LAB_COUNTS) & (pl.col("reference_time") < date(2023, 10, 7))).is_empty()


def test_the_current_table_wins_an_overlap() -> None:
    out = pipeline.to_canonical(_frames(current_week=date(2024, 9, 28)), REPORT)
    assert _value(out, date(2024, 9, 28), "flu_test_count") == 1000
    assert _value(out, date(2024, 9, 21), "flu_test_count") == 3019


def test_counts_disagreeing_with_the_published_positivity_fail() -> None:
    frames = _frames()
    season = frames["lab_positivity_by_season"]
    frames["lab_positivity_by_season"] = season.with_columns(
        pl.when(pl.col("MMWR week") == "45").then(pl.lit("0.5")).otherwise(pl.col("RSV 2023-24")).alias("RSV 2023-24")
    )
    with pytest.raises(RuntimeError, match="rsv counts disagree"):
        pipeline.to_canonical(frames, REPORT)


def test_a_frozen_file_of_another_shape_fails() -> None:
    body = json.loads(LAB_2023_24_FILE.read_bytes())
    rows = body["results"][0]["result"]["data"]["dsr"]["DS"][0]["PH"][0]["DM0"]
    del rows[-1]
    with pytest.raises(RuntimeError, match="expected 56 Saturdays"):
        lab_tests_2023_24(json.dumps(body).encode())
