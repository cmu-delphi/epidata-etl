"""California — Weekly respiratory virus dashboard (COVID, Influenza, RSV) by region and age.

Source: CDPH Respiratory Virus Dashboard via CA Health and Human Services Open Data Portal
Dataset: data.chhs.ca.gov, package respiratory-virus-dashboard
Direct CSV: resource 00a147ba-0410-4699-9e34-fd18bbb7017d (rv-dashboard.csv)

This is the canonical machine-readable source that feeds the CDPH Power BI dashboard.
Updated weekly (Fridays). No authentication required.

Dimensions (one row per combination):
  SEASON       — respiratory season (e.g. "2025/2026")
  AGE_GRP      — age group: "All Ages", "0-17 yrs", "18-64 yrs", ">64 yrs"
  RPHO_REGION  — region: "California", "Bay Area", "Central California",
                  "Greater Sierra-Sacramento", "Los Angeles", "Rural North",
                  "Southern California"
  WEEKENDING   — week-ending date (MM/DD/YYYY)
  MMWR_WEEK    — MMWR epidemiological week number
  MMWR_YEAR    — MMWR year

COVID metrics (COV_*): positives, total tests, test positivity (%),
  TP level, ED visits, admissions, admission rate, admission level,
  deaths, % of all-cause deaths, season pediatric deaths, vaccine coverage
  and doses

Influenza metrics (FLU_*): same structure plus FLU_A_TESTS, FLU_B_TESTS
  (positive flu A / flu B results)

RSV metrics (RSV_*): same structure, no vaccine columns

Shared: TOTAL_DEATHS, POP

Rolling three seasons (the oldest drops off each July). Measure definitions
and upstream quirks: README.md next to this file.
"""

from __future__ import annotations

import io
import logging
from dataclasses import dataclass
from datetime import date

import polars as pl

from fiftystate.common.http import fetch_bytes
from fiftystate.common.change import ckan_resource_token
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_key_conflicts,
    epiweek_ending_expr,
    finalize_canonical,
    melt_to_canonical,
    parse_date_expr,
    stratum_expr,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.ca.respiratory_dashboard")

#: Source column -> canonical measure. Unlisted columns are intentionally
#: dropped: SEASON is derivable from WEEKENDING, MMWR_WEEK/MMWR_YEAR are
#: derivable from the week-ending date (and disagree with it in the 2024 week
#: 52/53 rows — see `to_canonical`), and POP is a denominator, not a
#: measurement, whose statewide value (79.0M vs CA's ~39M) does not survive a
#: sanity check, so publishing it would propagate an upstream error.
_MEASURES: dict[str, str] = {
    # test volume + positivity
    "COV_POSITIVES": "covid_positive_test_count",
    "FLU_POSITIVES": "flu_positive_test_count",
    "RSV_POSITIVES": "rsv_positive_test_count",
    "COV_TOTAL_TESTS": "covid_test_count",
    "FLU_TOTAL_TESTS": "flu_test_count",
    "RSV_TOTAL_TESTS": "rsv_test_count",
    # despite the names, counts of POSITIVE flu A / flu B results
    "FLU_A_TESTS": "flu_a_positive_test_count",
    "FLU_B_TESTS": "flu_b_positive_test_count",
    "COV_TP": "covid_test_positivity_pct",
    "FLU_TP": "flu_test_positivity_pct",
    "RSV_TP": "rsv_test_positivity_pct",
    "COV_TP_LEVEL": "covid_test_positivity_level",
    "FLU_TP_LEVEL": "flu_test_positivity_level",
    "RSV_TP_LEVEL": "rsv_test_positivity_level",
    # ED visits — published as a share of visits, not a count (values ~0.5-6)
    "COV_ED_VISITS": "covid_ed_visits_pct",
    "FLU_ED_VISITS": "flu_ed_visits_pct",
    "RSV_ED_VISITS": "rsv_ed_visits_pct",
    # hospital admissions
    "COV_ADM": "covid_hosp_admission_count",
    "FLU_ADM": "flu_hosp_admission_count",
    "RSV_ADM": "rsv_hosp_admission_count",
    "COV_ADM_RATE": "covid_hosp_admission_rate",
    "FLU_ADM_RATE": "flu_hosp_admission_rate",
    "RSV_ADM_RATE": "rsv_hosp_admission_rate",
    "COV_ADM_LEVEL": "covid_hosp_admission_level",
    "FLU_ADM_LEVEL": "flu_hosp_admission_level",
    "RSV_ADM_LEVEL": "rsv_hosp_admission_level",
    # deaths
    "TOTAL_DEATHS": "all_cause_death_count",
    "COV_DEATHS": "covid_death_count",
    "FLU_DEATHS": "flu_death_count",
    "RSV_DEATHS": "rsv_death_count",
    # % of all-cause deaths, not per 100k
    "COV_DEATHS_PER": "covid_death_pct",
    "FLU_DEATHS_PER": "flu_death_pct",
    "RSV_DEATHS_PER": "rsv_death_pct",
}

#: Vaccine columns, added upstream in late 2026; mapped only when present so
#: older raw snapshots still replay. Cumulative doses reset each season.
_VAX_MEASURES: dict[str, str] = {
    "COV_DOSE_COUNT": "covid_vaccine_dose_count",
    "FLU_DOSE_COUNT": "flu_vaccine_dose_count",
    "COV_CUMULATIVE_DOSE_COUNT": "covid_vaccine_dose_season_count",
    "FLU_CUMULATIVE_DOSE_COUNT": "flu_vaccine_dose_season_count",
}

#: Modelled vaccine coverage is a single % statewide ("20%") but a range for
#: regions ("5-15%"), so it splits into a numeric and a categorical measure.
_VAX_COVERAGE: dict[str, str] = {
    "COV_VAX_COVERAGE": "covid_vaccine_coverage",
    "FLU_VAX_COVERAGE": "flu_vaccine_coverage",
}

_RATE_COLUMNS = ("COV_ADM_RATE", "FLU_ADM_RATE", "RSV_ADM_RATE")

_CATEGORICAL = {name for name in _MEASURES.values() if name.endswith("_level")}

#: Season-to-date pediatric death totals. Upstream repeats them on every weekly
#: row, but they are one value per season, so they are emitted once per season
#: with time_type="season" (see `to_canonical`).
_SEASON_MEASURES: dict[str, str] = {
    "SEASON_COV_PED_DEATHS": "covid_pediatric_season_death_count",
    "SEASON_FLU_PED_DEATHS": "flu_pediatric_season_death_count",
    "SEASON_RSV_PED_DEATHS": "rsv_pediatric_season_death_count",
}

#: RPHO_REGION carries the statewide rollup under the state's own name.
_STATEWIDE = "California"

_PORTAL = "https://data.chhs.ca.gov"
_RESOURCE_ID = "00a147ba-0410-4699-9e34-fd18bbb7017d"
_URL = f"{_PORTAL}/dataset/6724b36f-b89e-4fa7-9cbb-290526894511/resource/{_RESOURCE_ID}/download/rv-dashboard.csv"


@dataclass
class CaRespiratoryDashboardPipeline(Pipeline):
    state: str = "ca"
    source: str = "respiratory_dashboard"
    schedule: str | None = "change_check"
    update_weekday: int | None = 4  # Fridays (README)
    output_name: str = "respiratory_dashboard"
    report_time_is_pull_time: bool = True
    dashboard_urls = {
        "Respiratory Virus Report": "https://www.cdph.ca.gov/Programs/CID/DCDC/Pages/RespiratoryVirusReport.aspx",
        "Data download (CHHS)": "https://data.chhs.ca.gov/dataset/6724b36f-b89e-4fa7-9cbb-290526894511",
    }

    def _parse(self, content: bytes) -> pl.DataFrame:
        return pl.read_csv(io.BytesIO(content), infer_schema_length=0)

    def change_token(self) -> str | None:
        return ckan_resource_token(_PORTAL, _RESOURCE_ID)

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        content = fetch_bytes(_URL)
        # During portal outages the CSV URL redirects to an HTML status page with a 200.
        if content.lstrip()[:15].lower().startswith((b"<!doctype html", b"<html")):
            raise RuntimeError(f"CHHS served an HTML page instead of the CSV (portal outage?): {_URL}")
        return RawArtifact(parts={"data.csv": content})

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> pl.DataFrame:
        return self._parse(raw.parts["data.csv"])

    def transform(self, raw: pl.DataFrame, as_of: date | None = None) -> pl.DataFrame:
        return raw

    @staticmethod
    def _drop_mislabeled(df: pl.DataFrame) -> pl.DataFrame:
        """Drop rows whose MMWR label disagrees with their WEEKENDING date.

        The source publishes the week two ways; disagreement means one is
        wrong and we cannot tell which, so the row is unusable. Logged at
        WARNING with a count — a jump here means upstream changed something.
        """
        keep = pl.col("WEEKENDING").is_null() | (
            week_ending_expr(parse_date_expr("WEEKENDING"), reported="end")
            == epiweek_ending_expr("MMWR_YEAR", "MMWR_WEEK")
        )
        clean = df.filter(keep)
        if (dropped := df.height - clean.height) > 0:
            logger.warning(
                "ca/respiratory_dashboard: dropped %d/%d rows whose MMWR week label "
                "disagrees with WEEKENDING (upstream labelling defect)",
                dropped,
                df.height,
            )
        return clean

    @staticmethod
    def _null_bad_pop_rates(df: pl.DataFrame) -> pl.DataFrame:
        """Null admission rates on rows whose POP is far above the group's usual.

        Upstream doubled POP for the week ending 2024-12-28 (statewide 79.0M),
        which halves that week's rates. The counts are fine, so only the
        rates are dropped.
        """
        if "POP" not in df.columns:
            return df
        pop = pl.col("POP").cast(pl.Float64, strict=False)
        bad = pop > 1.5 * pop.median().over("RPHO_REGION", "AGE_GRP", "SEASON")
        if n := df.filter(bad).height:
            logger.warning("ca/respiratory_dashboard: nulled admission rates on %d rows with inflated POP", n)
        return df.with_columns(pl.when(bad).then(None).otherwise(pl.col(c)).alias(c) for c in _RATE_COLUMNS)

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        """rv-dashboard.csv (wide, one row per season/age/region/week) -> long.

        Two upstream defects are handled here rather than papered over:

        - **Exact duplicate rows.** Some (region, age, week) groups repeat with
          identical values; `finalize_canonical`'s dedupe absorbs those.
        - **28 rows labelled MMWR 2024 week 53, which does not exist** (2024
          had 52 MMWR weeks). They are dated 12/28/2024 = 2024 week 52, and
          both candidate slots are already occupied by *different* values:
          week 52 (12/28/2024) and the week the label implies, 2025-01-04
          (= 2025 week 1). There is no valid slot for them and no basis for
          picking a winner, so they are dropped and counted. `_drop_mislabeled`
          finds them generically, by disagreement between the published
          epiweek label and the published week-ending date.
        """
        df = self._null_bad_pop_rates(self._drop_mislabeled(frames[self.output_name]))
        report_time = as_of or date.today()
        common = dict(
            state=self.state,
            source=self.source,
            report_time=report_time,
            # WEEKENDING is already a Saturday; snap defensively in case a
            # future republish shifts to week-start dates.
            reference_time=week_ending_expr(parse_date_expr("WEEKENDING"), reported="end"),
            geo=pl.when(pl.col("RPHO_REGION") == _STATEWIDE)
            .then(pl.lit(self.state))
            .otherwise(pl.col("RPHO_REGION")),
            geo_level=pl.when(pl.col("RPHO_REGION") == _STATEWIDE)
            .then(pl.lit("state"))
            .otherwise(pl.lit("state_region")),
            stratum=stratum_expr(age="AGE_GRP"),
        )
        weekly = melt_to_canonical(df, measures=_MEASURES, categorical=_CATEGORICAL, time_type="week", **common)
        # Every week row repeats the season-to-date total, so keep the latest reported total per
        # season, region and age group. Its reference_time is the Saturday ending MMWR week 26 of
        # the season's second year; for the current season that date is still in the future.
        season_totals = (
            df.sort(parse_date_expr("WEEKENDING"))
            .group_by("SEASON", "RPHO_REGION", "AGE_GRP")
            .agg(pl.col(c).drop_nulls().last() for c in _SEASON_MEASURES)
        )
        season_end = epiweek_ending_expr(pl.col("SEASON").str.split("/").list.get(1), pl.lit(26))
        seasonal = melt_to_canonical(
            season_totals,
            measures=_SEASON_MEASURES,
            time_type="season",
            **{**common, "reference_time": season_end},
        )
        parts = [weekly, seasonal]
        vax = {c: m for c, m in _VAX_MEASURES.items() if c in df.columns}
        if vax:
            parts.append(melt_to_canonical(df, measures=vax, time_type="week", **common))
        coverage = [c for c in _VAX_COVERAGE if c in df.columns]
        if coverage:
            single = r"^\d+(\.\d+)?%$"
            df_cov = df.with_columns(
                [
                    pl.when(pl.col(c).str.contains(single)).then(pl.col(c)).alias(f"{c}_PCT")
                    for c in coverage
                ]
                + [
                    pl.when(pl.col(c).str.contains(single)).then(None).otherwise(pl.col(c)).alias(f"{c}_RANGE")
                    for c in coverage
                ]
            )
            cov_measures = {f"{c}_PCT": f"{_VAX_COVERAGE[c]}_pct" for c in coverage} | {
                f"{c}_RANGE": f"{_VAX_COVERAGE[c]}_level" for c in coverage
            }
            parts.append(
                melt_to_canonical(
                    df_cov,
                    measures=cov_measures,
                    categorical={f"{_VAX_COVERAGE[c]}_level" for c in coverage},
                    time_type="week",
                    **common,
                )
            )
        out = finalize_canonical(pl.concat(parts))
        # One duplicated week (12/28/2024) disagrees with itself on the three
        # ED-visit percentages; no version axis says which is right.
        return drop_key_conflicts(out, name=self.pipeline_id)


pipeline = CaRespiratoryDashboardPipeline()
