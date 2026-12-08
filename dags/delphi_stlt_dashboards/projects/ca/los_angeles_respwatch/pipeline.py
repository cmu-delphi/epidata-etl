"""Los Angeles County (CA) — RESPWatch respiratory surveillance (Power BI).

Page: http://publichealth.lacounty.gov/acd/respwatch/
Whole tables of the hospitalization report's data model are queried over
plain HTTP (`fiftystate.common.powerbi_http`, no browser).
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
    epiweek_ending_expr,
    epoch_ms_to_date_expr,
    finalize_canonical,
    long_to_canonical,
    melt_to_canonical,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.ca.los_angeles_respwatch")

#: The "Hospitalizations" report embedded on the RESPWatch page. Its model also holds the death tables.
_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiNzVjNzFkOGEtOTE2NC00YWZmLTlhOTEtMjAyNjcxZWZlYTkzIiwidCI6"
    "IjA3NTk3MjQ4LWVhMzgtNDUxYi04YWJlLWE2MzhlZGRiYWM4MSJ9"
)

#: Frame name -> table of the model.
_TABLES: dict[str, str] = {
    "hosp_census": "Total Hosp (3)",
    "hosp_admissions": "New Hosp (3)",
    "deaths": "Death Counts",
    "pic_mortality": "PIC Thresholds",
}

_COUNTY_FIPS = "06037"

_CENSUS_MEASURES: dict[str, str] = {
    "Total COVID-19 Hospitalizations": "covid_hosp_patient_count",
    " Total COVID-19 positive patients in ICU": "covid_icu_patient_count",
    "Total Number Hospitalized with Confirmed Influenza": "flu_hosp_patient_count",
    "Total Influenza positive patients in ICU": "flu_icu_patient_count",
    "Total Number Hospitalized with RSV": "rsv_hosp_patient_count",
    "Total RSV positive patients in ICU": "rsv_icu_patient_count",
}

_DEATH_MEASURES: dict[str, str] = {"Influenza": "flu_death_count", "COVID": "covid_death_count", "RSV": "rsv_death_count"}

#: Column prefix in the admissions table -> pathogen.
_ADMISSION_PATHOGENS: dict[str, str] = {"Covid": "covid", "Influenza": "flu", "RSV": "rsv"}


@dataclass
class CaLosAngelesRespwatchPipeline(Pipeline):
    state: str = "ca"
    source: str = "los_angeles_respwatch"
    output_name: str = "hosp_census"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "RESPWatch": "http://publichealth.lacounty.gov/acd/respwatch/",
        "Hospitalizations report (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts=fetch_tables(_REPORT_URL, list(_TABLES.values())))

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return {name: decode_table(raw.parts[table]) for name, table in _TABLES.items()}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(
            state=self.state,
            source=self.source,
            report_time=as_of or date.today(),
            geo=pl.lit(_COUNTY_FIPS),
            geo_level="county",
            time_type="week",
        )

        def numbers(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
            return df.with_columns(pl.col(columns).cast(pl.Float64, strict=False))

        census = melt_to_canonical(
            numbers(frames["hosp_census"], list(_CENSUS_MEASURES)).filter(pl.col("Week Ending").is_not_null()),
            measures=_CENSUS_MEASURES,
            reference_time=week_ending_expr(epoch_ms_to_date_expr("Week Ending"), reported="end"),
            **common,
        )

        # One row per MMWR week, one column per virus and season ("Covid 2025-2026"). A season runs
        # from week 40 of its first year to week 39 of its second.
        wide = frames["hosp_admissions"]
        seasons = [c for c in wide.columns if c.split(" ")[0] in _ADMISSION_PATHOGENS]
        long = (
            numbers(wide, seasons)
            .unpivot(index="MMWR Week", on=seasons, variable_name="series", value_name="admissions")
            .filter(pl.col("admissions").is_not_null())
            .with_columns(
                pl.col("MMWR Week").cast(pl.Int32).alias("week"),
                pl.col("series").str.split(" ").list.get(0).replace_strict(_ADMISSION_PATHOGENS).alias("pathogen"),
                pl.col("series").str.extract(r"(\d{4})-\d{4}$").cast(pl.Int32).alias("season_start"),
            )
            .with_columns((pl.col("season_start") + (pl.col("week") < 40).cast(pl.Int32)).alias("year"))
        )
        admissions = long_to_canonical(
            long,
            measure=pl.concat_str(pl.col("pathogen"), pl.lit("_hosp_admission_count")),
            value="admissions",
            reference_time=epiweek_ending_expr("year", "week"),
            **common,
        )

        deaths = melt_to_canonical(
            numbers(frames["deaths"], list(_DEATH_MEASURES)),
            measures=_DEATH_MEASURES,
            reference_time=week_ending_expr(epoch_ms_to_date_expr("Week Ending Date"), reported="end"),
            **common,
        )

        pic = long_to_canonical(
            numbers(frames["pic_mortality"], ["Observed PIC mortality"]).filter(pl.col("Observed PIC mortality").is_not_null()),
            measure=pl.lit("pic_death_pct"),
            value="Observed PIC mortality",
            reference_time=week_ending_expr(epoch_ms_to_date_expr("Week Ending Date"), reported="end"),
            **common,
        )

        out = pl.concat([census, admissions, deaths, pic]).filter(pl.col("value").is_not_null())
        out = drop_key_conflicts(drop_in_progress_weeks(out, name=self.pipeline_id), name=self.pipeline_id)
        return finalize_canonical(out)


pipeline = CaLosAngelesRespwatchPipeline()
