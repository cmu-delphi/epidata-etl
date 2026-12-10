"""Ventura County (CA) — respiratory illness surveillance dashboard (Power BI).

Page: https://hca.venturacounty.gov/public-health/respiratory-dashboard/
Whole tables of the report's data model are queried over plain HTTP
(`fiftystate.common.powerbi_http`, no browser). The tables hold daily counts;
the dashboard itself shows only 30-day and 180-day percentages built on them.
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
from fiftystate.common.schema import drop_key_conflicts, finalize_canonical, melt_to_canonical

logger = logging.getLogger("fiftystate.ca.ventura_respiratory")

_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiNGFjYjcyZDctYzc0Yy00MzdiLTgxZGQtMDdiMThlZGY3ZmYwIiwidCI6"
    "ImJjZTBlYzA0LWQxZjEtNGY1YS1hMDUwLWE0YjVlOTE4MTY4MyJ9"
)

_COUNTY_FIPS = "06111"

#: Frame name -> model table.
_TABLES: dict[str, str] = {
    "epicenter": "EpiCenter Summary",
    "deaths": "Death Summary",
    "vaccines": "Vaccine Summary",
}

#: The report's own calendar table starts here, so nothing earlier can appear on the dashboard. The
#: model tables reach further back (hospital records to 2012, vaccine dates to 1924); that is not loaded.
_FIRST_DAY = date(2018, 1, 1)

#: `EpiCenter Summary` has one row per day and disposition. Every record is a hospital emergency
#: department record; the disposition says how it ended.
_ADMITTED = "Hospitalization"
_DISPOSITIONS = {"ED Visit", _ADMITTED, "Unknown"}
_EPICENTER_DATE = "Date"
_EPICENTER_DISPOSITION = "Int_Disposition"
#: Count column -> measure, for all records of a day (the dashboard's "ED Visits") ...
_ED_VISITS = {
    "COVID": "covid_ed_visits_count",
    "Influenza": "flu_ed_visits_count",
    "RSV": "rsv_ed_visits_count",
    "Respiratory Illness": "all_respiratory_ed_visits_count",
    "Total Records": "ed_visit_count",
}
#: ... and for the records that ended in admission (the dashboard's "Hospital Admissions").
_ADMISSIONS = {
    "COVID": "covid_hosp_admission_count",
    "Influenza": "flu_hosp_admission_count",
    "RSV": "rsv_hosp_admission_count",
    "Respiratory Illness": "all_respiratory_hosp_admission_count",
    "Total Records": "hosp_admission_count",
}

_DEATH_DATE = "DATE OF DEATH"
_DEATHS = {
    "COVID Deaths": "covid_death_count",
    "Influenza Deaths": "flu_death_count",
    "RSV Deaths": "rsv_death_count",
    "Respiratory Deaths": "all_respiratory_death_count",
    "Total Deaths": "all_cause_death_count",
}

_VACCINE_DATE = "DATE"
_VACCINES = {
    "COVID_RECIP_COUNT": "covid_vaccine_recipient_count",
    "INFLUENZA_RECIP_COUNT": "flu_vaccine_recipient_count",
    "RSV_RECIP_COUNT": "rsv_vaccine_recipient_count",
}


def _day_expr(column: str) -> pl.Expr:
    """A Power BI date column as a Date: epoch milliseconds, or ISO text for a day before 1970."""
    text = pl.col(column)
    epoch = (text.cast(pl.Int64, strict=False) * 1000).cast(pl.Datetime("us")).dt.date()
    iso = text.str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False)
    return pl.coalesce(epoch, iso)


@dataclass
class CaVenturaRespiratoryPipeline(Pipeline):
    state: str = "ca"
    source: str = "ventura_respiratory"
    schedule: str | None = "daily"
    output_name: str = "epicenter"
    cadence_days: int = 7
    update_weekday: int | None = 4  # "This Report refreshes every week on Fridays at 12pm."
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Respiratory dashboard": "https://hca.venturacounty.gov/public-health/respiratory-dashboard/",
        "Report (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts=fetch_tables(_REPORT_URL, list(_TABLES.values())))

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return {name: decode_table(raw.parts[table]) for name, table in _TABLES.items()}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def _days(
        self, name: str, df: pl.DataFrame, date_column: str, keys: list[str], counts: dict[str, str]
    ) -> pl.DataFrame:
        """One frame with a `day` column and numeric counts, after checking it is the table this pipeline knows."""
        expected = {date_column, *keys, *counts}
        if set(df.columns) != expected:
            raise RuntimeError(
                f"{self.pipeline_id}: {name} has columns {sorted(df.columns)}, this pipeline knows {sorted(expected)}"
            )
        out = df.with_columns(_day_expr(date_column).alias("day"), pl.col(list(counts)).cast(pl.Float64))
        if out["day"].null_count():
            bad = out.filter(pl.col("day").is_null())[date_column].head(5).to_list()
            raise RuntimeError(f"{self.pipeline_id}: {name} has dates this pipeline cannot read: {bad}")
        if out.select(pl.struct("day", *keys).is_duplicated().any()).item():
            raise RuntimeError(f"{self.pipeline_id}: {name} has more than one row for a day")
        return out.filter(pl.col("day") >= _FIRST_DAY)

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(
            state=self.state,
            source=self.source,
            reference_time="day",
            report_time=as_of or date.today(),
            geo=pl.lit(_COUNTY_FIPS),
            geo_level="county",
            time_type="day",
        )

        unknown = set(frames["epicenter"][_EPICENTER_DISPOSITION].unique()) - _DISPOSITIONS
        if unknown:
            raise RuntimeError(f"{self.pipeline_id}: dispositions this pipeline does not know: {unknown}")
        records = self._days("epicenter", frames["epicenter"], _EPICENTER_DATE, [_EPICENTER_DISPOSITION], _ED_VISITS)
        # The dashboard's ED percentages count every record of the day, whatever its disposition.
        all_records = records.group_by("day").agg(pl.col(list(_ED_VISITS)).sum())
        admitted = records.filter(pl.col(_EPICENTER_DISPOSITION) == _ADMITTED)

        deaths = self._days("deaths", frames["deaths"], _DEATH_DATE, [], _DEATHS)
        # A null vaccine count is left out, not loaded as zero: the source does not say which it is.
        vaccines = self._days("vaccines", frames["vaccines"], _VACCINE_DATE, [], _VACCINES)

        parts = [
            melt_to_canonical(all_records, measures=_ED_VISITS, **common),
            melt_to_canonical(admitted, measures=_ADMISSIONS, **common),
            melt_to_canonical(deaths, measures=_DEATHS, **common),
            melt_to_canonical(vaccines, measures=_VACCINES, **common),
        ]
        return drop_key_conflicts(finalize_canonical(pl.concat(parts)), name=self.pipeline_id)


pipeline = CaVenturaRespiratoryPipeline()
