"""San Francisco (CA) — weekly respiratory virus datasets on DataSF (Socrata).

Three datasets, each one row per week and virus (COVID-19, Influenza, RSV):
hospital admissions, test results and vaccinations. COVID-19 tests before July 2025 come from a
retired daily dataset kept beside this file, which is also published whole at its daily step under
`covid_daily_*` names. Details: README.md next to this file.
"""

from __future__ import annotations

import io
import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path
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
    melt_to_canonical,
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

#: The retired daily COVID-19 test dataset nfpa-mg4g (2020-03-01 to 2026-09-26, retired 2026-10-01), saved
#: unmodified on 2026-12-14. It is frozen, so scheduled pulls read this copy instead of downloading it again.
_ARCHIVE_ID = "nfpa-mg4g"
_ARCHIVE = Path(__file__).with_name(f"{_ARCHIVE_ID}.csv")
_ARCHIVE_COUNTS = ("tests", "pos", "neg", "indeterminate")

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


#: The archive at full daily resolution: archive column -> measure. Named apart from the weekly measures (the API
#: does not return `time_type`, so the same name at two time steps could not be told apart).
_DAILY_MEASURES: dict[str, str] = {
    "tests": "covid_daily_test_count",
    "pos": "covid_daily_positive_test_count",
    "positivity_pct": "covid_daily_test_positivity_pct",
}


def archive_days(daily: pl.DataFrame) -> pl.DataFrame:
    """The archive's days: `day` (a date) and its counts as integers, checked for unreadable or repeated dates."""
    days = daily.select(
        parse_date_expr("specimen_collection_date", formats=["%Y/%m/%d"]).alias("day"),
        *(pl.col(c).cast(pl.Int64) for c in _ARCHIVE_COUNTS),
    )
    if days["day"].null_count() or days["day"].is_duplicated().any():
        raise RuntimeError(f"ca/san_francisco_respiratory: {_ARCHIVE_ID} has an unreadable or repeated date")
    return days.sort("day")


def archive_daily(daily: pl.DataFrame) -> pl.DataFrame:
    """Every day of the archive with its tests, positives and positivity in per cent of all tests (indeterminate
    included, as for the weekly series); positivity is null on a day with no tests."""
    return archive_days(daily).with_columns(
        pl.when(pl.col("tests") > 0).then(pl.col("pos") / pl.col("tests") * 100).alias("positivity_pct")
    )


def archive_weeks(daily: pl.DataFrame, before: date) -> pl.DataFrame:
    """The archive's daily counts as `test_results` COVID-19 rows: one per Sunday-to-Saturday week, keyed by
    its Saturday, for complete weeks ending before `before` (where the current dataset starts).

    `positivity_rate` is a fraction of all tests, indeterminate included, as `test_results` defines it
    (its `pct` column divides by positive plus negative instead).
    """
    weeks = (
        archive_days(daily)
        .group_by(week_ending_expr("day", reported="end").alias("week_end"))
        .agg(pl.len().alias("days"), pl.col("tests", "pos").sum())
        .filter((pl.col("days") == 7) & (pl.col("week_end") < before))
        .sort("week_end")
    )
    return weeks.select(
        pl.col("week_end").dt.strftime("%Y/%m/%d").alias("week_end_date"),
        pl.lit("COVID-19").alias("respiratory_virus"),
        pl.col("tests").cast(pl.String).alias("total_tests"),
        pl.col("pos").cast(pl.String).alias("positive_tests"),
        (pl.col("pos") / pl.col("tests")).cast(pl.String).alias("positivity_rate"),
    )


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
        "COVID-19 tests to 2026-09-26, retired (DataSF)": "https://data.sf.gov/d/nfpa-mg4g",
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
        # COVID-19 test history before the first week of `test_results`, from the retired daily dataset. Read
        # here, not in `parse`: it is not part of the pull, and as a frame of its own it would be checked for
        # staleness on every run.
        tests = frames["test_results"]
        first_week = tests.select(parse_date_expr("week_end_date").min()).item()
        archive = pl.read_csv(_ARCHIVE, infer_schema_length=0)
        history = archive_weeks(archive, before=first_week)
        frames = {**frames, "test_results": pl.concat([tests, history], how="diagonal")}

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
        # The whole archive again at its own daily step, under names of its own; each row keeps its own date.
        parts.append(
            melt_to_canonical(
                archive_daily(archive),
                measures=_DAILY_MEASURES,
                reference_time="day",
                report_time=as_of or date.today(),
                state=self.state,
                source=self.source,
                geo=pl.lit(_COUNTY_FIPS),
                geo_level="county",
                time_type="day",
            ).filter(pl.col("value").is_not_null())
        )
        out = pl.concat(parts)
        return finalize_canonical(drop_in_progress_weeks(out, name=self.pipeline_id))


pipeline = CaSanFranciscoRespiratoryPipeline()
