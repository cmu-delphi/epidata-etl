"""Santa Clara County (CA) — respiratory virus data dashboard (Power BI).

Page: https://publichealth.santaclaracounty.gov/health-information/health-data/respiratory-virus-data
Whole tables of the report's data model are queried over plain HTTP
(`fiftystate.common.powerbi_http`, no browser).
Tables, measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, timedelta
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
    stratum_expr,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.ca.santa_clara_respiratory")

_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiODgzYmFhNTYtMjVkOC00YjdiLTg5Y2MtNDZiZTlkMDU4ZWYwIiwidCI6"
    "IjBhYzMyMDJmLWMzZTktNGY1Ni04MzBkLTAxN2QwOWQxNmIzZiJ9"
)

_COUNTY_FIPS = "06085"

#: Frame name -> model table.
_TABLES: dict[str, str] = {
    "ed_visits": "ED",
    "ed_visits_by_age": "ED_by_age",
    "hospitalizations": "Hosp",
    "hospitalizations_by_age": "Hosp_by_age",
    "covid_wastewater": "Covid_ww",
    "flu_rsv_wastewater": "FluRSV_ww",
    "covid_deaths": "death_date",
    "death_update": "update_date (5) --death update date",
    "ed_hosp_update": "update_date (5) - ed/hosp",
}

#: ED counts, the same columns in the county and by-age tables. The combined
#: "COVID-19/Influenza/RSV" columns are the sum of the three and are not loaded.
_ED_COUNTS = {
    "COVID-19": "covid_ed_visits_count",
    "Influenza": "flu_ed_visits_count",
    "RSV": "rsv_ed_visits_count",
    "Total_ED_Visit": "ed_visit_count",
}
#: ED percentages. The county table's `% of …` columns are 0-100 (one decimal);
#: the by-age table's columns of the same name are fractions (three decimals).
_ED_PCTS = {
    "% of COVID-19": "covid_ed_visits_pct",
    "% of Influenza": "flu_ed_visits_pct",
    "% of RSV": "rsv_ed_visits_pct",
}
#: Hospitalizations with a diagnosis of each virus, per week.
_HOSP_COUNTS = {
    "COVID-19": "covid_hosp_admission_count",
    "Influenza": "flu_hosp_admission_count",
    "RSV": "rsv_hosp_admission_count",
}
#: Age groups as published -> stratum value.
_AGES = {"00-04": "0-4", "05-17": "5-17", "18-44": "18-44", "45-64": "45-64", "65+": "65+", "Unknown": "unknown"}

#: Wastewater, per treatment plant and day of sample: virus/PMMoV for the sample,
#: the dashboard's trimmed moving average of it, and the High/Medium/Low level.
_COVID_WASTEWATER = {
    "N_PMMoV": "covid_wastewater_ratio",
    "N_trimmed_7DayAvg": "covid_trimmed_7day_avg_wastewater_ratio",
    "N_levels_concentration_new": "covid_wastewater_level",
}
_FLU_RSV_WASTEWATER = {
    "Influenza_A_PMMoV": "flu_a_wastewater_ratio",
    "Influenza_A_trimmed_5DayAvg": "flu_a_trimmed_5day_avg_wastewater_ratio",
    "flua_levels_final": "flu_a_wastewater_level",
    "Influenza_B_PMMoV": "flu_b_wastewater_ratio",
    "Influenza_B_trimmed_5DayAvg": "flu_b_trimmed_5day_avg_wastewater_ratio",
    "flub_levels_final": "flu_b_wastewater_level",
    "RSV_PMMoV": "rsv_wastewater_ratio",
    "RSV_trimmed_5DayAvg": "rsv_trimmed_5day_avg_wastewater_ratio",
    "rsv_levels_final": "rsv_wastewater_level",
}
_SEWERSHEDS = {"San Jose", "Gilroy", "Sunnyvale", "Palo Alto"}
_LEVELS = {"Low", "Medium", "High"}


def _check_known(values: pl.Series, known: set[str], what: str) -> None:
    unknown = set(values.drop_nulls().unique()) - known
    if unknown:
        raise RuntimeError(f"ca/santa_clara_respiratory: {what} this pipeline does not know: {sorted(unknown)}")


def _no_visits_no_pct(ed: pl.DataFrame) -> pl.DataFrame:
    """Null the percentages of a week with no ED visits at all (published as 0 or blank)."""
    none = pl.col("Total_ED_Visit").cast(pl.Float64, strict=False).fill_null(0) == 0
    return ed.with_columns(
        pl.when(none).then(None).otherwise(pl.col(c).cast(pl.Float64, strict=False)).alias(c) for c in _ED_PCTS
    )


def _update_date(frame: pl.DataFrame) -> date:
    return frame.select(epoch_ms_to_date_expr("Update_date")).item()


def daily_deaths(deaths: pl.DataFrame, through: date) -> pl.DataFrame:
    """One row per day from the first death to `through`, 0 on days the table has no row for.

    The model lists only days with at least one death (its rows sum to the
    dashboard's cumulative total), so a missing day is a day with none reported.
    """
    counts = deaths.select(
        epoch_ms_to_date_expr("Date").alias("date"), pl.col("Total").cast(pl.Float64).alias("deaths")
    )
    if counts["date"].max() > through:
        raise RuntimeError(f"ca/santa_clara_respiratory: deaths dated after the update date {through}")
    days = pl.DataFrame({"date": pl.date_range(counts["date"].min(), through, interval="1d", eager=True)})
    return days.join(counts, on="date", how="left").with_columns(pl.col("deaths").fill_null(0.0))


@dataclass
class CaSantaClaraRespiratoryPipeline(Pipeline):
    state: str = "ca"
    source: str = "santa_clara_respiratory"
    schedule: str | None = "daily"
    output_name: str = "ed_visits"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Respiratory virus data": (
            "https://publichealth.santaclaracounty.gov/health-information/health-data/respiratory-virus-data"
        ),
        "Report (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        # Parts are keyed by frame name: they become file names, and one table name holds a "/".
        tables = fetch_tables(_REPORT_URL, sorted(set(_TABLES.values())))
        parts = {name: tables[table] for name, table in _TABLES.items()}
        return RawArtifact(parts={SCHEMA_PART: tables[SCHEMA_PART], **parts})

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return {name: decode_table(raw.parts[name]) for name in _TABLES}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(state=self.state, source=self.source, report_time=as_of or date.today())
        county = dict(geo=pl.lit(_COUNTY_FIPS), geo_level="county", **common)
        # Weeks are MMWR weeks; `week_start_date` is the Sunday.
        week = week_ending_expr(epoch_ms_to_date_expr("week_start_date"), reported="start")
        parts = []

        # --- Emergency department visits, county and by age.
        ed = _no_visits_no_pct(frames["ed_visits"])
        parts.append(melt_to_canonical(ed, measures=_ED_COUNTS | _ED_PCTS, reference_time=week, **county))
        ed_age = frames["ed_visits_by_age"]
        _check_known(ed_age["age"], set(_AGES), "ED age groups")
        ed_age = _no_visits_no_pct(ed_age.with_columns(pl.col(list(_ED_PCTS)).cast(pl.Float64) * 100))
        by_age = stratum_expr(age=pl.col("age").replace_strict(_AGES))
        parts.append(
            melt_to_canonical(ed_age, measures=_ED_COUNTS | _ED_PCTS, reference_time=week, stratum=by_age, **county)
        )

        # --- Hospitalizations, county and by age.
        parts.append(
            melt_to_canonical(frames["hospitalizations"], measures=_HOSP_COUNTS, reference_time=week, **county)
        )
        hosp_age = frames["hospitalizations_by_age"]
        _check_known(hosp_age["age"], set(_AGES), "hospitalization age groups")
        parts.append(melt_to_canonical(hosp_age, measures=_HOSP_COUNTS, reference_time=week, stratum=by_age, **county))

        # The ED table carries the week in progress at the update (often a single day), so weekly rows are
        # cut at the update date rather than the run date.
        updated = _update_date(frames["ed_hosp_update"])
        parts = [part.filter(pl.col("reference_time") < updated) for part in parts]

        # --- Wastewater, per treatment plant and day of sample.
        for name, measures in (("covid_wastewater", _COVID_WASTEWATER), ("flu_rsv_wastewater", _FLU_RSV_WASTEWATER)):
            ww = frames[name]
            _check_known(ww["SewerShed"], _SEWERSHEDS, "sewersheds")
            levels = [column for column, measure in measures.items() if measure.endswith("_level")]
            for column in levels:
                _check_known(ww[column], _LEVELS, f"{column} levels")
            parts.append(
                melt_to_canonical(
                    ww,
                    measures=measures,
                    categorical=levels,
                    reference_time=epoch_ms_to_date_expr("Date of Sample"),
                    geo=pl.col("SewerShed"),
                    geo_level="wastewater_site",
                    time_type="day",
                    **common,
                )
            )

        # --- COVID-19 deaths by date of death.
        through = _update_date(frames["death_update"]) - timedelta(days=1)
        parts.append(
            melt_to_canonical(
                daily_deaths(frames["covid_deaths"], through),
                measures={"deaths": "covid_death_count"},
                reference_time="date",
                time_type="day",
                **county,
            )
        )

        out = drop_in_progress_weeks(pl.concat(parts), name=self.pipeline_id)
        return drop_key_conflicts(finalize_canonical(out), name=self.pipeline_id)


pipeline = CaSantaClaraRespiratoryPipeline()
