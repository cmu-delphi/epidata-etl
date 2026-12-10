"""Orange County (CA) — respiratory virus surveillance dashboard (Power BI).

Page: https://www.ochealthinfo.com/respiratoryvirus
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
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.ca.orange_county_respiratory")

_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiMWFiNTRiNzAtZGFmNi00YTk4LWI5YzQtZTVmM2I4ZTg4YWVmIiwidCI6"
    "ImU0NDQ5YTU2LWNkM2QtNDBiYS1hZTMyLTI1YTYzZGVhYWIzYiJ9"
)

_COUNTY_FIPS = "06059"

#: Frame name -> (model table, week column, series column, value column, series value -> measure).
#: Every value is already a percentage (0-100), except the death count.
_TABLES: dict[str, tuple[str, str, str, str, dict[str, str]]] = {
    "lab": (
        "respiratory_summary",
        "week_ending",
        "disease",
        "percent",
        {
            "covid_percent": "covid_test_positivity_pct",
            "flu_percent": "flu_test_positivity_pct",
            "rsv_percent": "rsv_test_positivity_pct",
        },
    ),
    "ed_visits": (
        "respiratory_summary_sys",
        "Week_Ending",
        "Disease",
        "Percent",
        {"CLI": "cli_ed_visits_pct", "ILI": "ili_ed_visits_pct", "RSV": "rsv_ed_visits_pct"},
    ),
    "hospitalizations": (
        "respiratory_summary_hosp",
        "week_ending",
        "Disease",
        "percent",
        {"COVID19": "covid_hosp_patient_pct", "Influenza": "flu_hosp_patient_pct", "RSV": "rsv_hosp_patient_pct"},
    ),
    "deaths": ("respiratory_summary_mortality", "week_ending", "Disease", "n", {"COVID-19": "covid_death_count"}),
    "deaths_pct": ("respiratory_summary_mortality", "week_ending", "Disease", "Percent", {"COVID-19": "covid_death_pct"}),
}


@dataclass
class CaOrangeCountyRespiratoryPipeline(Pipeline):
    state: str = "ca"
    source: str = "orange_county_respiratory"
    schedule: str | None = "daily"
    output_name: str = "lab"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Respiratory virus data": "https://www.ochealthinfo.com/respiratoryvirus",
        "Report (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts=fetch_tables(_REPORT_URL, sorted({spec[0] for spec in _TABLES.values()})))

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return {name: decode_table(raw.parts[spec[0]]) for name, spec in _TABLES.items()}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        parts = []
        for name, (_, week, series, value, measures) in _TABLES.items():
            df = frames[name]
            unknown = set(df[series].drop_nulls().unique()) - set(measures)
            if unknown:
                raise RuntimeError(f"{self.pipeline_id}: {name} has series this pipeline does not know: {unknown}")
            parts.append(
                long_to_canonical(
                    df.with_columns(pl.col(value).cast(pl.Float64, strict=False)).filter(pl.col(value).is_not_null()),
                    state=self.state,
                    source=self.source,
                    measure=pl.col(series).replace_strict(measures, default=None),
                    value=value,
                    reference_time=week_ending_expr(epoch_ms_to_date_expr(week), reported="end"),
                    report_time=as_of or date.today(),
                    geo=pl.lit(_COUNTY_FIPS),
                    geo_level="county",
                    time_type="week",
                )
            )
        out = drop_in_progress_weeks(pl.concat(parts), name=self.pipeline_id)
        return finalize_canonical(drop_key_conflicts(out, name=self.pipeline_id))


pipeline = CaOrangeCountyRespiratoryPipeline()
