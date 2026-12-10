"""Ventura County: the two conversions that are easy to get wrong.

The dashboard's "ED visits" count every record of the day whatever its disposition, while its "hospital
admissions" are the records with disposition `Hospitalization` alone. And the vaccine table writes a
day before 1970 as ISO text, not epoch milliseconds, and leaves a vaccine with no count null.
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import polars as pl
import pytest

from projects.ca.ventura_respiratory.pipeline import pipeline

REPORT = date(2026, 12, 10)


def _ms(day: date) -> str:
    return str(int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp() * 1000))


def _text(rows: list[dict[str, str | None]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema={column: pl.String for column in rows[0]})


def _frames(day: date) -> dict[str, pl.DataFrame]:
    def record(disposition: str, covid: str, total: str) -> dict[str, str | None]:
        return {
            "Int_Disposition": disposition,
            "Date": _ms(day),
            "Respiratory Illness": covid,
            "RSV": "0",
            "Influenza": "0",
            "COVID": covid,
            "Total Records": total,
        }

    deaths = {
        "DATE OF DEATH": _ms(day),
        "Influenza Deaths": "0",
        "RSV Deaths": "0",
        "COVID Deaths": "1",
        "Respiratory Deaths": "1",
        "Total Deaths": "20",
    }
    vaccines = [
        {"DATE": "1924-10-06T00:00:00", "COVID_RECIP_COUNT": None, "RSV_RECIP_COUNT": None, "INFLUENZA_RECIP_COUNT": "1"},
        {"DATE": _ms(day), "COVID_RECIP_COUNT": "206", "RSV_RECIP_COUNT": "78", "INFLUENZA_RECIP_COUNT": None},
    ]
    return {
        "epicenter": _text([record("ED Visit", "2", "700"), record("Hospitalization", "1", "100"), record("Unknown", "4", "50")]),
        "deaths": _text([deaths]),
        "vaccines": _text(vaccines),
    }


def _values(canonical: pl.DataFrame) -> dict[str, float]:
    return dict(zip(canonical["measure"], canonical["value"], strict=True))


def test_ed_visits_sum_every_disposition_and_admissions_are_one_of_them() -> None:
    day = date(2026, 12, 3)
    canonical = pipeline.to_canonical(_frames(day), as_of=REPORT)
    values = _values(canonical)
    assert values["covid_ed_visits_count"] == 7
    assert values["ed_visit_count"] == 850
    assert values["covid_hosp_admission_count"] == 1
    assert values["hosp_admission_count"] == 100
    assert canonical["reference_time"].unique().to_list() == [day]
    assert canonical["geo"].unique().to_list() == ["06111"]


def test_vaccine_day_before_1970_is_read_and_dropped_and_a_null_count_is_not_a_zero() -> None:
    values = _values(pipeline.to_canonical(_frames(date(2026, 12, 3)), as_of=REPORT))
    assert values["covid_vaccine_recipient_count"] == 206
    assert values["rsv_vaccine_recipient_count"] == 78
    assert "flu_vaccine_recipient_count" not in values


def test_an_unknown_disposition_fails() -> None:
    frames = _frames(date(2026, 12, 3))
    frames["epicenter"] = frames["epicenter"].with_columns(
        pl.col("Int_Disposition").replace({"Unknown": "Transferred"})
    )
    with pytest.raises(RuntimeError, match="dispositions"):
        pipeline.to_canonical(frames, as_of=REPORT)
