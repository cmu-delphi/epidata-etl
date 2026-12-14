"""San Francisco: COVID-19 test history from the retired daily dataset (nfpa-mg4g).

Days are summed into Sunday-to-Saturday weeks keyed by the Saturday, only complete weeks count, the current
weekly dataset wins from its first week on, and positivity divides by all tests (indeterminate included), as
the current dataset does, not by positive plus negative as the archive's own `pct` column does.
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl

from projects.ca.san_francisco_respiratory.pipeline import _ARCHIVE, archive_daily, archive_weeks, pipeline

FIRST_CURRENT = date(2025, 7, 5)
REPORT = date(2026, 12, 14)


def _daily(first: date, days: int, tests: int, pos: int, indeterminate: int = 0) -> pl.DataFrame:
    rows = [
        {
            "specimen_collection_date": (first + timedelta(days=i)).strftime("%Y/%m/%d"),
            "tests": str(tests),
            "pos": str(pos),
            "neg": str(tests - pos - indeterminate),
            "indeterminate": str(indeterminate),
            "pct": "0.000",
        }
        for i in range(days)
    ]
    return pl.DataFrame(rows, schema={column: pl.String for column in rows[0]})


def _text(rows: list[dict[str, str]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema={column: pl.String for column in rows[0]})


def test_archive_weeks_sums_complete_weeks_before_the_current_dataset():
    # Thursday 2025-06-19 to Saturday 2025-07-05: a partial week, a complete one (ending 06-28), and the
    # week ending 07-05, which the current dataset covers.
    daily = _daily(date(2025, 6, 19), 17, tests=10, pos=2, indeterminate=1)
    weeks = archive_weeks(daily, before=FIRST_CURRENT)
    assert weeks.to_dicts() == [
        {
            "week_end_date": "2025/06/28",
            "respiratory_virus": "COVID-19",
            "total_tests": "70",
            "positive_tests": "14",
            "positivity_rate": "0.2",  # 14 / 70, not 14 / (14 + 49)
        }
    ]


def _first_current_week() -> dict[str, pl.DataFrame]:
    """The three current datasets with only their first week, the COVID-19 row of each."""
    week = {"week_end_date": "2025/07/05", "respiratory_virus": "COVID-19"}
    current = {
        **week,
        "total_tests": "1278",
        "positive_tests": "95",
        "positivity_rate": "0.07433489827856",
        "activity_level": "Moderate",
    }
    hosp = {**week, "new_admissions": "1", "admission_rate_per_100k": "0.1", "activity_level": "Low"}
    vacc = {**week, "new_recipients": "1", "cumulative_recipients": "1", "sf_coverage_estimate": "1"}
    return {"hosp_admissions": _text([hosp]), "test_results": _text([current]), "vaccinations": _text([vacc])}


def test_history_from_the_saved_archive_stops_where_the_current_dataset_starts():
    canonical = pipeline.to_canonical(_first_current_week(), as_of=REPORT)
    tests = canonical.filter(pl.col("measure") == "covid_test_count").sort("reference_time")
    assert tests["reference_time"].to_list() == [date(2020, 3, 7) + timedelta(weeks=i) for i in range(279)]
    assert set(tests["time_type"]) == {"week"}
    got = {
        (row["measure"], row["reference_time"]): row["value"]
        for row in canonical.filter(pl.col("reference_time") >= date(2025, 6, 28)).iter_rows(named=True)
        if row["measure"] in ("covid_test_count", "covid_positive_test_count", "covid_test_positivity_pct")
    }
    assert got == {
        ("covid_test_count", date(2025, 6, 28)): 1346.0,  # the archive, days 06-22..06-28
        ("covid_positive_test_count", date(2025, 6, 28)): 84.0,
        ("covid_test_positivity_pct", date(2025, 6, 28)): 84 / 1346 * 100,
        ("covid_test_count", FIRST_CURRENT): 1278.0,  # the current dataset
        ("covid_positive_test_count", FIRST_CURRENT): 95.0,
        ("covid_test_positivity_pct", FIRST_CURRENT): 7.433489827856,
    }


def test_saved_archive_matches_the_current_dataset_on_its_first_week():
    # The frozen copy beside the pipeline: weekly sums for 2025-06-29..07-05 equal the current dataset's
    # COVID-19 row for the week ending 2025-07-05 (1,278 tests, 95 positive).
    weeks = archive_weeks(pl.read_csv(_ARCHIVE, infer_schema_length=0), before=date(2100, 1, 1))
    assert weeks["week_end_date"][0] == "2020/03/07"
    row = weeks.filter(pl.col("week_end_date") == "2025/07/05").row(0, named=True)
    assert (row["total_tests"], row["positive_tests"]) == ("1278", "95")


def test_archive_daily_positivity_is_of_all_tests_and_absent_without_tests():
    daily = pl.concat(
        [_daily(date(2025, 6, 19), 1, tests=8, pos=2, indeterminate=2), _daily(date(2025, 6, 20), 1, tests=0, pos=0)]
    )
    days = archive_daily(daily)
    assert days.select("day", "tests", "pos", "positivity_pct").to_dicts() == [
        {"day": date(2025, 6, 19), "tests": 8, "pos": 2, "positivity_pct": 25.0},  # 2 / 8, not 2 / (2 + 4)
        {"day": date(2025, 6, 20), "tests": 0, "pos": 0, "positivity_pct": None},
    ]


def test_daily_series_keep_their_own_dates_and_names():
    # Every day of the saved archive, under names apart from the weekly measures, on the day itself (nothing is
    # moved to a week's Saturday), including the weeks the current dataset also covers.
    canonical = pipeline.to_canonical(_first_current_week(), as_of=REPORT)
    daily = canonical.filter(pl.col("time_type") == "day")
    weekly = canonical.filter(pl.col("time_type") == "week")
    assert set(daily["measure"]) == {
        "covid_daily_test_count",
        "covid_daily_positive_test_count",
        "covid_daily_test_positivity_pct",
    }
    assert not set(weekly["measure"]) & set(daily["measure"])
    every_day = [date(2020, 3, 1) + timedelta(days=i) for i in range(2401)]
    for measure in sorted(set(daily["measure"])):  # the archive has no day without tests
        assert (
            daily.filter(pl.col("measure") == measure).sort("reference_time")["reference_time"].to_list() == every_day
        )

    def value(measure: str, first: date, last: date) -> float:
        return daily.filter((pl.col("measure") == measure) & pl.col("reference_time").is_between(first, last))[
            "value"
        ].sum()

    # The week ending 2025-07-05, day by day, adds up to the current dataset's 1,278 tests and 95 positives.
    assert value("covid_daily_test_count", date(2025, 6, 29), FIRST_CURRENT) == 1278
    assert value("covid_daily_positive_test_count", date(2025, 6, 29), FIRST_CURRENT) == 95
    day = date(2025, 8, 21)  # a Thursday
    pct = value("covid_daily_test_positivity_pct", day, day)
    assert pct == value("covid_daily_positive_test_count", day, day) / value("covid_daily_test_count", day, day) * 100
