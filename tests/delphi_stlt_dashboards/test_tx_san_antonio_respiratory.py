"""San Antonio (Bexar County) — the two conversions that decide which published value is loaded.

The department appends to its tables at every upload and uploads a corrected week again without
removing the first attempt (some first attempts were percentages over 100). The pipeline keeps the
last upload of a week and refuses a value that is not a fraction.
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from projects.tx.san_antonio_respiratory.pipeline import fraction_to_pct, latest_upload, pipeline

WEEK = "1729900800000"  # 2024-10-26, a Saturday


def test_latest_upload_wins_whatever_the_row_order() -> None:
    rows = pl.DataFrame(
        {
            "endofweek": [WEEK, WEEK, WEEK],
            "Disease": ["COVID-19"] * 3,
            "Percentages": ["0.00241", "1.63802", None],
            "upload_time": ["1730803116777", "1730798683230", "1730802796943"],
        }
    )
    assert latest_upload(rows, ["endofweek", "Disease"])["Percentages"].to_list() == ["0.00241"]


def test_latest_upload_reads_iso_text_times() -> None:
    rows = pl.DataFrame({"week_ending": [WEEK, WEEK], "texas": ["0.02", "0.03"], "upload_time": ["2026-10-28T12:09:37", "2026-10-28T11:50:58"]})
    assert latest_upload(rows, ["week_ending"])["texas"].to_list() == ["0.02"]


def test_a_value_that_is_not_a_fraction_fails() -> None:
    assert fraction_to_pct(pl.DataFrame({"p": ["0.4052"]}), "p", name="t")["p"].to_list() == pytest.approx([40.52])
    with pytest.raises(RuntimeError, match="not a fraction"):
        fraction_to_pct(pl.DataFrame({"p": ["6.30159"]}), "p", name="t")


def test_covid_positivity_starts_at_its_first_positive_week() -> None:
    empty = {
        "ed_visits": pl.DataFrame(schema={c: pl.String for c in ["Seasons", "Disease", "endofweek", "Percentages", "upload_time"]}),
        "ili": pl.DataFrame(schema={c: pl.String for c in ["Seasons", "Percentages", "Week_Ending", "upload_time"]}),
        "flu_types": pl.DataFrame(schema={c: pl.String for c in ["Week_Ending", "Hospital Lab", "Value", "upload_time"]}),
        "sentinel": pl.DataFrame(schema={c: pl.String for c in ["Week_Ending", "total_a", "total_b", "percent_positive", "upload_time"]}),
        "texas_ili": pl.DataFrame(schema={c: pl.String for c in ["week_ending", "texas", "upload_time"]}),
    }
    weeks = ["1583539200000", "1584144000000", "1584748800000"]  # Saturdays 2020-03-07, -14, -21
    labs = pl.DataFrame(
        {
            "Week_Ending": weeks * 2,
            "Disease": ["COVID-19"] * 3 + ["Flu"] * 3,
            "Percentages": ["0", "0.00146", "0", "0", "0.1", "0"],
            "upload_time": ["1729875379550"] * 6,
        }
    )
    out = pipeline.to_canonical({**empty, "hospital_labs": labs}, date(2026, 12, 10))
    covid = out.filter(pl.col("measure") == "covid_test_positivity_pct").sort("reference_time")
    assert covid["reference_time"].to_list() == [date(2020, 3, 14), date(2020, 3, 21)]
    assert covid["value"].to_list() == pytest.approx([0.146, 0.0])
    assert out.filter(pl.col("measure") == "flu_test_positivity_pct").height == 3
