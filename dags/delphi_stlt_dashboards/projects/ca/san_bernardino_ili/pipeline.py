"""San Bernardino County (CA) — influenza-like illness surveillance dashboard.

Dashboard: https://sbcph.maps.arcgis.com/apps/dashboards/2ebca2289c3e422db7d17559f5479933
Its charts read public ArcGIS feature layers, which this pipeline queries directly.
Measures, layers and quirks: README.md next to this file.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from typing import ClassVar

import polars as pl

from fiftystate.common.arcgis import decode_table_pages, fetch_table_pages
from fiftystate.common.change import arcgis_layers_token
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_in_progress_weeks,
    drop_key_conflicts,
    epiweek_ending_expr,
    finalize_canonical,
    long_to_canonical,
    melt_to_canonical,
    month_ending_expr,
    stratum_expr,
)

logger = logging.getLogger("fiftystate.ca.san_bernardino_ili")

_SERVICES = "https://services7.arcgis.com/zaLZMEOGUnUT78nG/arcgis/rest/services"

#: Frame name -> feature service. Each service has one layer (0).
_LAYERS: dict[str, str] = {
    "hospital_daily": "ReddiNet_Overall",
    "weekly_ed_pct": "ReddiNet_PercSympto",
    "weekly_hosp_pct": "ReddiNet_PercHospital",
    "deaths_by_cause": "ILIDeaths_ICDCodes",
    "deaths_by_age": "ILIDeaths_AgeCat",
}

_COUNTY_FIPS = "06071"
_LOCAL_TZ = "America/Los_Angeles"

_HOSPITAL_MEASURES: dict[str, str] = {
    "TotalNum_of_EDVisits": "ed_visit_count",
    "Num_of_ILI_Symptom_Visits": "ili_ed_visit_count",
    "Num_ILI_Hospitalizations": "ili_hosp_admission_count",
}

#: Weekly layer -> measure. Both are published as fractions of ED visits.
_WEEKLY_MEASURES: dict[str, str] = {
    "weekly_ed_pct": "ili_ed_visits_pct",
    "weekly_hosp_pct": "ili_hosp_admission_ed_visits_pct",
}

_CAUSE_MEASURES: dict[str, str] = {
    "COVID_Related": "covid_death_count",
    "Influenza_Related": "flu_death_count",
    "Pneumonia_Related": "pneumonia_death_count",
    "Other COD": "other_cause_death_count",
}


def _local_date(col: str) -> pl.Expr:
    """Epoch milliseconds stored at local midnight -> the local calendar date."""
    return pl.from_epoch(pl.col(col), time_unit="ms").dt.replace_time_zone("UTC").dt.convert_time_zone(_LOCAL_TZ).dt.date()


@dataclass
class CaSanBernardinoIliPipeline(Pipeline):
    state: str = "ca"
    source: str = "san_bernardino_ili"
    schedule: str | None = "change_check"
    output_name: str = "hospital_daily"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "ILI surveillance dashboard": "https://sbcph.maps.arcgis.com/apps/dashboards/2ebca2289c3e422db7d17559f5479933",
    }

    def change_token(self) -> str | None:
        return arcgis_layers_token([f"{_SERVICES}/{service}/FeatureServer/0" for service in _LAYERS.values()])

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        parts: dict[str, bytes] = {}
        for name, service in _LAYERS.items():
            pages = fetch_table_pages(f"{_SERVICES}/{service}/FeatureServer", 0, order_by="FID")
            if not pages:
                raise RuntimeError(f"ca/san_bernardino_ili: layer {service} returned no rows")
            parts.update({f"{name}.{page}": content for page, content in pages.items()})
        return RawArtifact(parts=parts)

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return {
            name: decode_table_pages({k: v for k, v in raw.parts.items() if k.startswith(f"{name}.")})
            for name in _LAYERS
        }

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        report_time = as_of or date.today()
        common = dict(state=self.state, source=self.source, report_time=report_time)
        county = dict(geo=pl.lit(_COUNTY_FIPS), geo_level="county")

        # One row per hospital and day; counts are published per facility and are not summed here,
        # because the set of hospitals reporting changes from day to day.
        # Some hospital-days have more than one poll (typically one at 07:30 and one at 23:59 local).
        # The latest poll is kept: nearly every other day has only the 23:59 poll.
        daily = frames["hospital_daily"].sort("Poll_Time").unique(subset=["Hospital", "ReportDate1"], keep="last")
        hospital = melt_to_canonical(
            daily,
            measures=_HOSPITAL_MEASURES,
            reference_time=_local_date("ReportDate1"),
            geo=pl.col("Hospital").str.strip_chars().str.to_titlecase(),
            geo_level="facility",
            time_type="day",
            **common,
        )

        # One row per MMWR week, one column per year (F_2020 is text, the rest numbers).
        weekly_parts = []
        for name, measure in _WEEKLY_MEASURES.items():
            wide = frames[name]
            years = [c for c in wide.columns if c.startswith("F_2")]
            long = wide.select("mmwr_week", *[pl.col(c).cast(pl.Float64, strict=False) for c in years]).unpivot(
                index="mmwr_week", on=years, variable_name="year", value_name="fraction"
            )
            long = long.filter(pl.col("fraction").is_not_null()).with_columns(
                pl.col("year").str.strip_prefix("F_").cast(pl.Int32), (pl.col("fraction") * 100).alias("pct")
            )
            weekly_parts.append(
                long_to_canonical(
                    long,
                    measure=pl.lit(measure),
                    value="pct",
                    reference_time=epiweek_ending_expr("year", "mmwr_week"),
                    time_type="week",
                    **county,
                    **common,
                )
            )

        month = month_ending_expr(_local_date("MonthofDeath"))
        measure = pl.col("Final_COD_").replace_strict(_CAUSE_MEASURES, default=None)
        deaths = long_to_canonical(
            frames["deaths_by_cause"], measure=measure, value="COUNT_", reference_time=month, time_type="month",
            **county, **common,
        )  # fmt: skip
        # Age_Cat "0" is not an age group the dashboard labels; it is left out rather than guessed at.
        by_age = frames["deaths_by_age"].filter(pl.col("Age_Cat") != "0")
        deaths_by_age = long_to_canonical(
            by_age,
            measure=measure,
            value="COUNT_",
            reference_time=month,
            time_type="month",
            stratum=stratum_expr(age=pl.col("Age_Cat").str.replace(" Yrs Old", "").str.replace(" and Older", "+")),
            **county,
            **common,
        )

        out = pl.concat([hospital, *weekly_parts, deaths, deaths_by_age])
        out = out.filter(pl.col("reference_time").is_not_null())
        # The month and the week in progress are published with partial counts.
        out = drop_key_conflicts(drop_in_progress_weeks(out, name=self.pipeline_id), name=self.pipeline_id)
        return finalize_canonical(out)


pipeline = CaSanBernardinoIliPipeline()
