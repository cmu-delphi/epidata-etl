"""San Luis Obispo County (CA) — COVID-19, influenza and RSV data page (three Power BI reports).

Page: https://www.slocounty.ca.gov/covid-19/data
Whole tables of each report's data model are queried over plain HTTP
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
from fiftystate.common.powerbi_http import SCHEMA_PART, decode_table, fetch_tables
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_key_conflicts,
    epoch_ms_to_date_expr,
    finalize_canonical,
    long_to_canonical,
)

logger = logging.getLogger("fiftystate.ca.san_luis_obispo_respiratory")

_VIEW = "https://app.powerbigov.us/view?r="
_TENANT = "IiwidCI6Ijg0YzNjNzc0LTdmZGYtNDBlMi1hNTkwLTI3YjJlNzBmODEyNiJ9"

#: Frame name -> (report link, model table). The page embeds one report per section.
_REPORTS: dict[str, tuple[str, str]] = {
    "wastewater": (_VIEW + "eyJrIjoiOGQyZjNlN2YtYzU4OS00ZTZhLThlZjUtZTY2NWVlNTc0NmQ1" + _TENANT, "Sheet 1"),
    "test_positivity": (_VIEW + "eyJrIjoiNzIxM2FlMTEtYjI5OS00NWJmLWI0OGQtNDc4ZjNiMDFlNTRi" + _TENANT, "Sheet 1 (2)"),
    "vaccinations": (_VIEW + "eyJrIjoiZjZlYWE2MTgtNTU0Zi00N2QwLThhZGYtYTRhOThkM2U2MGFh" + _TENANT, "Sheet 1"),
}

_COUNTY_FIPS = "06079"

#: Wastewater `disease_type` -> measure. "Exact" is one sample, "Smoothed" the dashboard's smoothed
#: average. The dashboard has no value axis and names no unit, hence `_index` (README).
_WASTEWATER = {
    "COVID Exact": "covid_wastewater_index",
    "COVID Smoothed": "covid_smoothed_wastewater_index",
    "Influenza A Exact": "flu_a_wastewater_index",
    "Influenza A Smoothed": "flu_a_smoothed_wastewater_index",
    "RSV Exact": "rsv_wastewater_index",
    "RSV Smoothed": "rsv_smoothed_wastewater_index",
}
#: Sampling sites as the report's "Select Community" names them (`city`).
_SITES = {"Atascadero", "Cambria", "Los Osos", "Paso Robles", "San Luis Obispo", "South County"}

#: Test positivity `disease_type` -> measure. Values are fractions; loaded as 0-100.
_POSITIVITY = {
    "COVID": "covid_test_positivity_pct",
    "Influenza A": "flu_a_test_positivity_pct",
    "RSV": "rsv_test_positivity_pct",
}

#: Vaccinations (`VACCINE_GROUP_NAME`, `value_type`) -> measure, one value per season.
_VACCINATIONS = {
    ("COVID", "Count"): "covid_vaccine_recipient_season_count",
    ("COVID", "Percent"): "covid_vaccine_coverage_pct",
    ("Influenza Seasonal", "Count"): "flu_vaccine_recipient_season_count",
    ("Influenza Seasonal", "Percent"): "flu_vaccine_coverage_pct",
}


def _check_known(values: pl.Series, known: set[str], what: str) -> None:
    unknown = set(values.drop_nulls().unique()) - known
    if unknown:
        raise RuntimeError(f"ca/san_luis_obispo_respiratory: {what} this pipeline does not know: {sorted(unknown)}")


def positivity_pct(frame: pl.DataFrame) -> pl.DataFrame:
    """The positivity table with `value` as a percentage (0-100); it is published as a fraction.

    Raises if a value is above 1, which would mean the source has switched to percentages.
    """
    out = frame.with_columns(pl.col("value").cast(pl.Float64))
    if out.height and not out["value"].drop_nulls().is_between(0, 1).all():
        raise RuntimeError("ca/san_luis_obispo_respiratory: test positivity is no longer a fraction between 0 and 1")
    return out.with_columns((pl.col("value") * 100).round(6))


def season_end(season: str) -> date:
    """`"2025-26"` -> 2026-04-30: the page counts a season's doses from September through April."""
    first, last = season.split("-")
    year = int(first) + 1
    if len(first) != 4 or year % 100 != int(last):
        raise ValueError(f"ca/san_luis_obispo_respiratory: season {season!r} is not of the form 2025-26")
    return date(year, 4, 30)


@dataclass
class CaSanLuisObispoRespiratoryPipeline(Pipeline):
    state: str = "ca"
    source: str = "san_luis_obispo_respiratory"
    schedule: str | None = "daily"
    update_weekday: int | None = 4  # "updated weekly on Fridays" (the page's FAQ)
    output_name: str = "wastewater"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "COVID-19, influenza and RSV data": "https://www.slocounty.ca.gov/covid-19/data",
        "Wastewater (Power BI)": _REPORTS["wastewater"][0],
        "Test positivity (Power BI)": _REPORTS["test_positivity"][0],
        "Vaccinations (Power BI)": _REPORTS["vaccinations"][0],
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        # Parts are keyed by frame name: two of the three models call their table "Sheet 1".
        parts: dict[str, bytes] = {}
        for name, (url, table) in _REPORTS.items():
            tables = fetch_tables(url, [table])
            parts[name] = tables[table]
            parts[f"{name}{SCHEMA_PART}"] = tables[SCHEMA_PART]
        return RawArtifact(parts=parts)

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return {name: decode_table(raw.parts[name]) for name in _REPORTS}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(state=self.state, source=self.source, report_time=as_of or date.today())
        county = dict(geo=pl.lit(_COUNTY_FIPS), geo_level="county", **common)

        # --- Wastewater, per site and day of sample.
        ww = frames["wastewater"]
        _check_known(ww["city"], _SITES, "wastewater sites")
        _check_known(ww["disease_type"], set(_WASTEWATER), "wastewater series")
        wastewater = long_to_canonical(
            ww,
            measure=pl.col("disease_type").replace_strict(_WASTEWATER),
            value=pl.col("value").cast(pl.Float64),
            reference_time=epoch_ms_to_date_expr("Collection_Date"),
            geo=pl.col("city"),
            geo_level="wastewater_site",
            time_type="day",
            **common,
        )

        # --- Test positivity, county, per day ("DtEpisode").
        pos = frames["test_positivity"]
        _check_known(pos["disease_type"], set(_POSITIVITY), "test positivity series")
        positivity = long_to_canonical(
            positivity_pct(pos),
            measure=pl.col("disease_type").replace_strict(_POSITIVITY),
            value="value",
            reference_time=epoch_ms_to_date_expr("DtEpisode"),
            time_type="day",
            **county,
        )

        # --- Vaccinations, county, one value per respiratory season.
        vax = frames["vaccinations"].with_columns(
            series=pl.concat_str("VACCINE_GROUP_NAME", "value_type", separator="|")
        )
        _check_known(vax["series"], {"|".join(key) for key in _VACCINATIONS}, "vaccination series")
        vaccinations = long_to_canonical(
            vax,
            measure=pl.col("series").replace_strict({"|".join(key): m for key, m in _VACCINATIONS.items()}),
            value=pl.col("value").cast(pl.Float64),
            reference_time=pl.col("flu_year").map_elements(season_end, return_dtype=pl.Date),
            time_type="season",
            **county,
        )

        out = finalize_canonical(pl.concat([wastewater, positivity, vaccinations]))
        return drop_key_conflicts(out, name=self.pipeline_id)


pipeline = CaSanLuisObispoRespiratoryPipeline()
