"""San Francisco (CA) — weekly respiratory virus datasets on DataSF (Socrata).

Three datasets, each one row per week and virus (COVID-19, Influenza, RSV):
hospital admissions, test results and vaccinations. Details: README.md next to this file.
"""

from __future__ import annotations

import io
import logging
from dataclasses import dataclass
from datetime import date
from typing import ClassVar

import polars as pl

from fiftystate.common.http import fetch_bytes
from fiftystate.common.change import socrata_token
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_in_progress_weeks,
    finalize_canonical,
    long_to_canonical,
    parse_date_expr,
    week_ending_expr,
)
from fiftystate.common.socrata import bulk_download_url

logger = logging.getLogger("fiftystate.ca.san_francisco_respiratory")

_DOMAIN = "data.sf.gov"

#: Frame name -> Socrata dataset id.
_DATASETS: dict[str, str] = {
    "hosp_admissions": "ppwr-akuv",
    "test_results": "xtu7-vn3r",
    "vaccinations": "3p28-dfga",
}

_COUNTY_FIPS = "06075"  # San Francisco is a consolidated city and county

_PATHOGENS: dict[str, str] = {"COVID-19": "covid", "Influenza": "flu", "RSV": "rsv"}

#: Per frame: source column -> (measure name after the pathogen prefix, multiplier). A `_level`
#: measure is categorical and goes to `value_text`.
_COLUMNS: dict[str, dict[str, tuple[str, float]]] = {
    "hosp_admissions": {
        "new_admissions": ("hosp_admission_count", 1),
        "admission_rate_per_100k": ("hosp_admission_rate", 1),
        "activity_level": ("hosp_admission_level", 1),
    },
    "test_results": {
        "total_tests": ("test_count", 1),
        "positive_tests": ("positive_test_count", 1),
        "positivity_rate": ("test_positivity_pct", 100),  # published as a fraction
        "activity_level": ("test_positivity_level", 1),
    },
    "vaccinations": {
        "new_recipients": ("vaccine_recipient_count", 1),
        "cumulative_recipients": ("vaccine_recipient_season_count", 1),
        "sf_coverage_estimate": ("vaccine_coverage_pct", 1),
    },
}


@dataclass
class CaSanFranciscoRespiratoryPipeline(Pipeline):
    state: str = "ca"
    source: str = "san_francisco_respiratory"
    schedule: str | None = "change_check"
    output_name: str = "hosp_admissions"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Hospital admissions (DataSF)": "https://data.sf.gov/d/ppwr-akuv",
        "Test results (DataSF)": "https://data.sf.gov/d/xtu7-vn3r",
        "Vaccinations (DataSF)": "https://data.sf.gov/d/3p28-dfga",
    }

    def change_token(self) -> str | None:
        return socrata_token(_DOMAIN, list(_DATASETS.values()))

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        parts = {}
        for name, dataset_id in _DATASETS.items():
            content = fetch_bytes(bulk_download_url(_DOMAIN, dataset_id))
            if b"week_end_date" not in content[:2000]:
                raise RuntimeError(f"ca/san_francisco_respiratory: {dataset_id} did not return the expected CSV")
            parts[f"{name}.csv"] = content
        return RawArtifact(parts=parts)

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return {name: pl.read_csv(io.BytesIO(raw.parts[f"{name}.csv"]), infer_schema_length=0) for name in _DATASETS}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        pathogen = pl.col("respiratory_virus").replace_strict(_PATHOGENS, default=None)
        parts = []
        for name, columns in _COLUMNS.items():
            df = frames[name]
            for column, (suffix, multiplier) in columns.items():
                categorical = suffix.endswith("_level")
                values = (
                    {"value_text": pl.col(column)}
                    if categorical
                    else {"value": pl.col(column).cast(pl.Float64, strict=False) * multiplier}
                )
                parts.append(
                    long_to_canonical(
                        df.filter(pl.col(column).is_not_null() & (pl.col(column) != "")),
                        state=self.state,
                        source=self.source,
                        measure=pl.concat_str(pathogen, pl.lit(f"_{suffix}")),
                        reference_time=week_ending_expr(parse_date_expr("week_end_date"), reported="end"),
                        report_time=as_of or date.today(),
                        geo=pl.lit(_COUNTY_FIPS),
                        geo_level="county",
                        time_type="week",
                        **values,
                    )
                )
        out = pl.concat(parts)
        return finalize_canonical(drop_in_progress_weeks(out, name=self.pipeline_id))


pipeline = CaSanFranciscoRespiratoryPipeline()
