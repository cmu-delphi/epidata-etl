"""Harris County respiratory dashboard — new NREVSS season tables must not be ignored.

The county adds an NREVSS table per season and the pipeline reads tables by name. A schema listing an NREVSS
table the pipeline does not read must stop the run, naming the table; other unknown tables only warn.
"""

from __future__ import annotations

import json
import logging

import pytest

from projects.tx.harris_county_respiratory.pipeline import check_model_tables

#: The model's tables on the pull of 2026-12-13 (date tables abbreviated to one of each kind).
TODAY = [
    "DateTableTemplate_bb4728fa-6b6c-4d32-a1cc-d0d4edbffea0",
    "LocalDateTable_f847794e-e109-40fc-bdef-3d82180bf89c",
    "covid_essence_week_ending_counts",
    "flu_executive_summary",
    "flu_nrevss_week_ending_counts_24",
    "rsv_nrevss_week_ending_25",
    "rsv_nrevss_week_ending_24",
    "Legend for Levels",
    "flu_map",
    "flu_nrevss_week_ending_counts_25",
    "rsv_nrevss_week_ending_counts",
    "rsv_essence_week_ending_counts",
    "Flu_RSV_Percent_Levels",
    "report refresh date time",
    "flu_essence_week_ending_counts (2)",
    "flu_student_absent_week_ending_counts (2)",
    "flu_nedss_week_ending_counts (2)",
    "flu_nrevss_week_ending_counts (2)",
]


def _schema(names: list[str]) -> bytes:
    return json.dumps({"schemas": [{"schema": {"Entities": [{"Name": n, "Properties": []} for n in names]}}]}).encode()


def test_todays_schema_passes_quietly(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        check_model_tables(_schema(TODAY))
    assert not caplog.records


@pytest.mark.parametrize("new", ["flu_nrevss_week_ending_counts_26", "rsv_nrevss_week_ending_26", "RSV_NREVSS_2026"])
def test_new_nrevss_table_fails_naming_it(new: str) -> None:
    with pytest.raises(RuntimeError, match=new):
        check_model_tables(_schema([*TODAY, new]))


def test_unrelated_new_table_only_warns(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        check_model_tables(_schema([*TODAY, "covid_wastewater_levels"]))
    assert "covid_wastewater_levels" in caplog.text
