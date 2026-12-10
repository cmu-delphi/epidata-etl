"""Dallas County (TX) — respiratory virus surveillance dashboard (Power BI).

Page: https://www.dallascounty.org/departments/dchhs/data-reports/influenza-surveillance.php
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
    parse_date_expr,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.tx.dallas_county_respiratory")

_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiZTk5NDBjNTAtODIyOC00YWQ1LTgzMTAtMjdhZGI0ODE5YzRlIiwidCI6"
    "IjUxYWRjZmFkLTcyZjEtNDc5Yy1iMjhmLTUyNDEyZTA0MDE0YiJ9"
)

#: Frame name -> table of the model (names as the county spells them).
_TABLES: dict[str, str] = {
    "ili_ed_daily": "Syndromic survillance",
    "flu_hospital_labs": "hospital1",
    "flu_positivity_history": "hospital_2",
    "nrevss": "NREVSS",
}

_COUNTY_FIPS = "48113"
#: NREVSS rows cover "North Texas hospitals participating in health surveillance programs", not the county.
_NREVSS_REGION = "Dallas-Fort Worth"

#: hospital1 column -> measure. Fractions (the `_pct` ones) are multiplied by 100.
_FLU_MEASURES: dict[str, str] = {
    "Total Tests": "flu_test_count",
    "Total Positives": "flu_positive_test_count",
    "% positive": "flu_test_positivity_pct",
    "Total # Type A": "flu_a_positive_test_count",
    "Total # Type B": "flu_b_positive_test_count",
    "Hospitalizations": "flu_hosp_admission_count",
    "ICU": "flu_icu_admission_count",
    "Pediatric Deaths": "flu_pediatric_death_count",
}

#: NREVSS column prefix -> pathogen.
_NREVSS_PATHOGENS: dict[str, str] = {
    "Influenza": "flu",
    "COVID": "covid",
    "RSV": "rsv",
    "AdenoVirus": "adenovirus",
    "HMPV": "hmpv",
    "ParaFlu": "parainfluenza",
    "Rhino/Entero": "rhino_enterovirus",
}
_NREVSS_COLUMNS: dict[str, str] = {
    "Tests Performed": "test_count",
    "Total Positives": "positive_test_count",
    "Percent Positive": "test_positivity_pct",
}


def _numbers(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
    """Cast text columns to numbers (unparseable text becomes null)."""
    return df.with_columns(pl.col(columns).cast(pl.Float64, strict=False))


@dataclass
class TxDallasCountyRespiratoryPipeline(Pipeline):
    state: str = "tx"
    source: str = "dallas_county_respiratory"
    schedule: str | None = "daily"
    output_name: str = "ili_ed_daily"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Influenza surveillance": "https://www.dallascounty.org/departments/dchhs/data-reports/influenza-surveillance.php",
        "Report (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts=fetch_tables(_REPORT_URL, list(_TABLES.values())))

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        frames = {name: decode_table(raw.parts[table]) for name, table in _TABLES.items()}
        # The model keeps an unnamed, empty spreadsheet column ("Column6").
        return {
            name: df.drop([c for c in df.columns if c.startswith("Column") and df[c].null_count() == df.height])
            for name, df in frames.items()
        }

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(state=self.state, source=self.source, report_time=as_of or date.today())
        county = dict(geo=pl.lit(_COUNTY_FIPS), geo_level="county")

        ed = long_to_canonical(
            _numbers(frames["ili_ed_daily"], ["Data"]).filter(pl.col("Data").is_not_null()),
            measure=pl.lit("ili_ed_visit_count"),
            value="Data",
            reference_time=epoch_ms_to_date_expr("Date"),
            time_type="day",
            **county,
            **common,
        )

        labs = _numbers(frames["flu_hospital_labs"], list(_FLU_MEASURES)).with_columns(pl.col("% positive") * 100)
        week = week_ending_expr(epoch_ms_to_date_expr("Week Ending"), reported="end")
        flu = melt_to_canonical(labs, measures=_FLU_MEASURES, reference_time=week, time_type="week", **county, **common)

        # Earlier seasons' positivity. The current season is in both tables with slightly different
        # values; the summary table (above) wins.
        history = (
            _numbers(frames["flu_positivity_history"], ["% Positive Test"])
            .with_columns(
                (pl.col("% Positive Test") * 100).alias("pct"),
                week_ending_expr(parse_date_expr("Week Ending Date", formats=("%m/%d/%Y",)), reported="end").alias("week"),
            )
            .filter(pl.col("pct").is_not_null() & pl.col("week").is_not_null())
            .join(labs.select(week.alias("week")), on="week", how="anti")
        )
        flu_history = long_to_canonical(
            history,
            measure=pl.lit("flu_test_positivity_pct"),
            value="pct",
            reference_time="week",
            time_type="week",
            **county,
            **common,
        )

        nrevss_measures = {
            f"{column_prefix} {column}": f"{pathogen}_{measure}"
            for column_prefix, pathogen in _NREVSS_PATHOGENS.items()
            for column, measure in _NREVSS_COLUMNS.items()
        }
        nrevss_frame = _numbers(frames["nrevss"], list(nrevss_measures)).with_columns(
            pl.col([c for c in nrevss_measures if c.endswith("Percent Positive")]) * 100
        )
        nrevss = melt_to_canonical(
            nrevss_frame,
            measures=nrevss_measures,
            reference_time=week_ending_expr(epoch_ms_to_date_expr("Week Ending"), reported="end"),
            time_type="week",
            geo=pl.lit(_NREVSS_REGION),
            geo_level="state_region",
            **common,
        )

        out = pl.concat([ed, flu, flu_history, nrevss]).filter(pl.col("value").is_not_null())
        out = drop_key_conflicts(drop_in_progress_weeks(out, name=self.pipeline_id), name=self.pipeline_id)
        return finalize_canonical(out)


pipeline = TxDallasCountyRespiratoryPipeline()
