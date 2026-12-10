"""Tarrant County (TX) — respiratory illness dashboard (Power BI).

Page: https://www.tarrantcountytx.gov/en/public-health/public-health-administration/health-data-and-information/infectious-disease/respiratory-diseases.html
Whole tables of the report's data model are queried over plain HTTP
(`fiftystate.common.powerbi_http`, no browser).
Tables, measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from typing import ClassVar

import polars as pl

from fiftystate.common.pipeline import Pipeline
from fiftystate.common.powerbi_http import decode_table, fetch_tables
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_in_progress_weeks,
    drop_key_conflicts,
    epoch_ms_to_date_expr,
    finalize_canonical,
    long_to_canonical,
    melt_to_canonical,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.tx.tarrant_county_respiratory")

_BASE = "https://app.powerbigov.us/view?r="
_TENANT = "IiwidCI6IjBhZDJkYjBlLTQxZGUtNDNmZS05NDZjLWQyY2FkMDViZDk0ZCJ9"
#: The page embeds two reports over copies of one model; the first is read.
_REPORT_URL = f"{_BASE}eyJrIjoiYTMwNmU0NWEtNjQ2Ni00MjQxLThlMDMtMjA3ODZmYzRmZjNm{_TENANT}"
_SECOND_REPORT_URL = f"{_BASE}eyJrIjoiNzBmMzNjZTItNTAxMy00ZTcyLWI1MzEtMTBkYThiZTYyNjlh{_TENANT}"

#: Frame name -> table of the model.
_TABLES: dict[str, str] = {
    "ed_daily": "Overall",
    "flu_tests": "Influenza_all_test_data",
    "nrevss": "All_NERVSS_Combo_new",
}

_COUNTY_FIPS = "48439"
#: The NREVSS table covers "all DFW sites" (designated Fort Worth and Dallas sites), not the county.
_NREVSS_REGION = "Dallas-Fort Worth"

#: Syndrome in the `Overall` table -> measure prefix.
_SYNDROMES: dict[str, str] = {"CLI": "cli", "ILI": "ili", "RSV": "rsv"}

#: Column -> measure. Fractions (the `_pct` ones) are multiplied by 100.
_FLU_MEASURES: dict[str, str] = {
    "Number of Rapid Tests": "flu_rapid_test_count",
    "Positive A": "flu_a_positive_rapid_test_count",
    "Positive B": "flu_b_positive_rapid_test_count",
    "FLUA_PPOS": "flu_a_rapid_test_positivity_pct",
    "FLUB_PPOS": "flu_b_rapid_test_positivity_pct",
}
_NREVSS_MEASURES: dict[str, str] = {
    f"{prefix}{column}": f"{pathogen}_{measure}"
    for prefix, pathogen, columns in (
        ("ADER", "adenovirus", {"_POS": "positive_test_count", "TEST": "test_count", "_Perc": "test_positivity_pct"}),
        ("RSV", "rsv", {"_POS": "positive_test_count", "_TEST": "test_count", "_Perc": "test_positivity_pct"}),
        ("HMPV", "hmpv", {"POS": "positive_test_count", "TEST": "test_count", "_Perc": "test_positivity_pct"}),
        ("Rhino", "rhino_enterovirus", {"Pos": "positive_test_count", "Test": "test_count", "_Perc": "test_positivity_pct"}),
    )
    for column, measure in columns.items()
}


def _numbers(df: pl.DataFrame, measures: dict[str, str]) -> pl.DataFrame:
    """Cast the measure columns to numbers and turn the fractions (`_pct` measures) into percentages."""
    return df.with_columns(pl.col(list(measures)).cast(pl.Float64, strict=False)).with_columns(
        pl.col([column for column, measure in measures.items() if measure.endswith("_pct")]) * 100
    )


@dataclass
class TxTarrantCountyRespiratoryPipeline(Pipeline):
    state: str = "tx"
    source: str = "tarrant_county_respiratory"
    schedule: str | None = "daily"
    output_name: str = "ed_daily"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Respiratory diseases": "https://www.tarrantcountytx.gov/en/public-health/public-health-administration/health-data-and-information/infectious-disease/respiratory-diseases.html",
        "Report 1 (Power BI, the one read)": _REPORT_URL,
        "Report 2 (Power BI)": _SECOND_REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts=fetch_tables(_REPORT_URL, list(_TABLES.values())))

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return {name: decode_table(raw.parts[table]) for name, table in _TABLES.items()}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(state=self.state, source=self.source, report_time=as_of or date.today())
        county = dict(geo=pl.lit(_COUNTY_FIPS), geo_level="county")

        # One row per day and syndrome; the table runs to the end of the season, empty after today.
        ed = frames["ed_daily"].with_columns(
            pl.col("Overall", "Total Visits", "Percent_Total").cast(pl.Float64, strict=False),
            pl.col("disease").replace_strict(_SYNDROMES, default=None).alias("syndrome"),
        )
        unknown = set(frames["ed_daily"]["disease"].drop_nulls().unique()) - set(_SYNDROMES)
        if unknown:
            raise RuntimeError(f"{self.pipeline_id}: syndromes this pipeline does not know: {unknown}")
        day = dict(reference_time=epoch_ms_to_date_expr("date"), time_type="day", **county, **common)
        ed = ed.with_columns((pl.col("Percent_Total") * 100).alias("pct"))
        ed_parts = [
            long_to_canonical(
                ed.filter(pl.col("Overall").is_not_null()),
                measure=pl.concat_str(pl.col("syndrome"), pl.lit("_ed_visit_count")),
                value="Overall",
                **day,
            ),
            long_to_canonical(
                ed.filter(pl.col("pct").is_not_null()),
                measure=pl.concat_str(pl.col("syndrome"), pl.lit("_ed_visits_pct")),
                value="pct",
                **day,
            ),
            # The day's total is repeated on each syndrome's row.
            long_to_canonical(
                ed.filter(pl.col("Total Visits").is_not_null() & pl.col("Overall").is_not_null()).unique(subset=["date"], keep="first", maintain_order=True),
                measure=pl.lit("ed_visit_count"),
                value="Total Visits",
                **day,
            ),
        ]

        flu = melt_to_canonical(
            _numbers(frames["flu_tests"], _FLU_MEASURES).filter(pl.col("Number of Rapid Tests").is_not_null()),
            measures=_FLU_MEASURES,
            reference_time=week_ending_expr(epoch_ms_to_date_expr("Week Ending"), reported="end"),
            time_type="week",
            **county,
            **common,
        )

        nrevss = melt_to_canonical(
            _numbers(frames["nrevss"], _NREVSS_MEASURES),
            measures=_NREVSS_MEASURES,
            reference_time=week_ending_expr(epoch_ms_to_date_expr("WeekEnding"), reported="end"),
            time_type="week",
            geo=pl.lit(_NREVSS_REGION),
            geo_level="state_region",
            **common,
        )

        out = pl.concat([*ed_parts, flu, nrevss]).filter(pl.col("value").is_not_null())
        out = drop_key_conflicts(drop_in_progress_weeks(out, name=self.pipeline_id), name=self.pipeline_id)
        return finalize_canonical(out)


pipeline = TxTarrantCountyRespiratoryPipeline()
