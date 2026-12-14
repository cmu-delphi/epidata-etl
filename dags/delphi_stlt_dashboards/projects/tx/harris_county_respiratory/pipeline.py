"""Harris County (TX) — respiratory dashboard (Power BI).

Page: https://publichealth.harriscountytx.gov/About/Offices/Office-of-Epidemiology-Surveillance-Emerging-Diseases/Communicable-Emerging-Disease-Program/respiratory-Viruses
Whole tables of the report's data model are queried over plain HTTP
(`fiftystate.common.powerbi_http`, no browser).
Tables, measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import date
from typing import ClassVar

import polars as pl

from fiftystate.common.pipeline import Pipeline
from fiftystate.common.powerbi_http import SCHEMA_PART, decode_table, fetch_tables
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_in_progress_weeks,
    drop_key_conflicts,
    epoch_ms_to_date_expr,
    finalize_canonical,
    melt_to_canonical,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.tx.harris_county_respiratory")

_PAGE_URL = (
    "https://publichealth.harriscountytx.gov/About/Offices/Office-of-Epidemiology-Surveillance-Emerging-Diseases"
    "/Communicable-Emerging-Disease-Program/respiratory-Viruses"
)
_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiMTc5ZWVhZGEtOWZhYi00NjhkLWJjY2UtY2U0Mjk2ZjNiYjQzIiwidCI6IjBkOWJjNzljLTU4"
    "MWItNDQ3Ny1hY2Y3LThkNzBkZDNlNTU1YSJ9"
)

_COUNTY_FIPS = "48201"
#: NREVSS tests come from "participating laboratories in the Houston Area", not the county.
_NREVSS_REGION = "Houston area"

#: Frame -> (table of the model, its week-ending column, column -> measure). All values are loaded as published;
#: percentages are already on a 0-100 scale.
_COUNTY_TABLES: dict[str, tuple[str, str, dict[str, str]]] = {
    "ili_visits": ("flu_essence_week_ending_counts (2)", "Week Ending", {"Encounter_Count": "ili_visit_count"}),
    "rsv_visits": ("rsv_essence_week_ending_counts", "Week Ending", {"Encounter_Count": "rsv_visit_count"}),
    "covid_visits": ("covid_essence_week_ending_counts", "Week Ending", {"Encounter_Count": "covid_visit_count"}),
    "visit_shares": (
        "Flu_RSV_Percent_Levels",
        "Week_Ending",
        {"% ILI to Facility": "ili_visits_pct", "% RSV to Facility": "rsv_visits_pct"},
    ),
    "flu_positive_tests": ("flu_nedss_week_ending_counts (2)", "Week Ending", {"counts": "flu_positive_test_count"}),
    "summary": ("flu_executive_summary", "Week Ending", {"# Flu associated Pediatric Death": "flu_pediatric_death_count"}),
}
_FLU_SUBTYPES: dict[str, str] = {
    "Total Tested": "flu_test_count",
    "H1N1+": "flu_a_h1n1_test_positivity_pct",
    "H3N2 +": "flu_a_h3n2_test_positivity_pct",
    "A unk+": "flu_a_unsubtyped_test_positivity_pct",
    "B+": "flu_b_test_positivity_pct",
}
_NREVSS_TABLES: dict[str, tuple[str, str, dict[str, str]]] = {
    "flu_positivity": ("flu_nrevss_week_ending_counts (2)", "week_ending", {"Percent": "flu_test_positivity_pct"}),
    "rsv_positivity": ("rsv_nrevss_week_ending_counts", "week_ending", {"percent": "rsv_test_positivity_pct"}),
    "flu_subtypes_2024": ("flu_nrevss_week_ending_counts_24", "week_ending", _FLU_SUBTYPES),
    "flu_subtypes_2025": ("flu_nrevss_week_ending_counts_25", "week_ending", _FLU_SUBTYPES),
    "rsv_tests_2024": ("rsv_nrevss_week_ending_24", "week_ending", {"RSV_TEST": "rsv_test_count"}),
    "rsv_tests_2025": ("rsv_nrevss_week_ending_25", "week_ending", {"RSV_TEST": "rsv_test_count"}),
}
_TABLES = {**_COUNTY_TABLES, **_NREVSS_TABLES}

#: Tables of the model left unloaded on purpose (README, "Not loaded yet"), plus Power BI's own date tables.
_UNLOADED_TABLES = frozenset(
    {"Legend for Levels", "flu_map", "report refresh date time", "flu_student_absent_week_ending_counts (2)"}
)
_DATE_TABLE_PREFIXES = ("LocalDateTable_", "DateTableTemplate_")


def check_model_tables(schema: bytes) -> None:
    """Fail on an NREVSS table of the model that the pipeline does not read; warn on any other new table.

    The county adds a table per season (`flu_nrevss_week_ending_counts_25`, `rsv_nrevss_week_ending_25`) and
    the pipeline asks for tables by name, so a new season's table would otherwise be ignored without a word.
    NREVSS tables are those with "nrevss" in their name. Other unknown tables only warn, so an unrelated
    addition to the report doesn't stop the pull.
    """
    names = {entity["Name"] for entity in json.loads(schema)["schemas"][0]["schema"]["Entities"]}
    read = {table for table, _, _ in _TABLES.values()}
    unread = sorted(names - read)
    nrevss = [name for name in unread if "nrevss" in name.lower()]
    if nrevss:
        raise RuntimeError(
            f"Harris County's Power BI model has NREVSS tables the pipeline does not read: {nrevss}. "
            "Add them to _NREVSS_TABLES (likely a new season's table)."
        )
    other = [n for n in unread if n not in _UNLOADED_TABLES and not n.startswith(_DATE_TABLE_PREFIXES)]
    if other:
        logger.warning("Harris County's Power BI model has tables the pipeline does not know: %s", other)


@dataclass
class TxHarrisCountyRespiratoryPipeline(Pipeline):
    state: str = "tx"
    source: str = "harris_county_respiratory"
    schedule: str | None = "daily"
    output_name: str = "ili_visits"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Respiratory viruses": _PAGE_URL,
        "Report (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts=fetch_tables(_REPORT_URL, [table for table, _, _ in _TABLES.values()]))

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        check_model_tables(raw.parts[SCHEMA_PART])
        return {name: decode_table(raw.parts[table]) for name, (table, _, _) in _TABLES.items()}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(state=self.state, source=self.source, report_time=as_of or date.today(), time_type="week")
        parts = []
        for name, (_, week, measures) in _TABLES.items():
            geo = (
                dict(geo=pl.lit(_COUNTY_FIPS), geo_level="county")
                if name in _COUNTY_TABLES
                else dict(geo=pl.lit(_NREVSS_REGION), geo_level="state_region")
            )
            frame = frames[name].filter(pl.col(week).is_not_null())
            parts.append(
                melt_to_canonical(
                    frame.with_columns(pl.col(list(measures)).cast(pl.Float64, strict=False)),
                    measures=measures,
                    reference_time=week_ending_expr(epoch_ms_to_date_expr(week), reported="end"),
                    **geo,
                    **common,
                )
            )
        out = pl.concat(parts).filter(pl.col("value").is_not_null())

        # The newest NREVSS week carries an RSV positivity of 0 beside ~1,100 tests and 9% the week before:
        # not yet filled in, so not loaded.
        rsv = pl.col("measure") == "rsv_test_positivity_pct"
        newest = pl.col("reference_time") == out.filter(rsv)["reference_time"].max()
        out = out.filter(~(rsv & newest & (pl.col("value") == 0)))

        out = drop_key_conflicts(drop_in_progress_weeks(out, name=self.pipeline_id), name=self.pipeline_id)
        return finalize_canonical(out)


pipeline = TxHarrisCountyRespiratoryPipeline()
