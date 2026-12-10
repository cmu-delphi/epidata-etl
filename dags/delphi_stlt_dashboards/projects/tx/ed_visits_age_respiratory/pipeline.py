"""
Texas DSHS — Weekly Emergency Department Visits by Age Group and Respiratory Illness,
as a percentage of all emergency department visits.

Source: https://txdshsea.maps.arcgis.com/sharing/rest/content/items/0b63ba78b1d0432abfb6c23acd472787/data
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import polars as pl

from fiftystate.common.change import arcgis_item_token
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import finalize_canonical, parse_date_expr, stratum_expr, week_ending_expr
from projects.tx.download import fetch_excel, parse_data_tab, parse_notes_tab

logger = logging.getLogger("fiftystate.tx.ed_visits_age_respiratory")

_URL = "https://txdshsea.maps.arcgis.com/sharing/rest/content/items/0b63ba78b1d0432abfb6c23acd472787/data"

_STATEWIDE = "Statewide"

#: `RESPIRATORY_ILLNESS` selects the pathogen -> reuses the same
#: `*_ed_visits_pct` names as tx/ed_visits_viral_type (same percent-of-ED-
#: visits concept, just broken out by age here instead of by region alone).
_ILLNESS_MEASURES: dict[str, str] = {
    "PERC_COVID": "covid_ed_visits_pct",
    "PERC_RSV": "rsv_ed_visits_pct",
    "PERC_INFLUENZA": "flu_ed_visits_pct",
    "PERC_COMB": "all_respiratory_ed_visits_pct",
}

#: Age-band columns to unpivot -> stratum age label; "ALL_AGES" collapses to
#: null via `stratum_expr`'s "all" drop rule.
_AGE_COLUMNS: dict[str, str] = {
    "ALL_AGES": "all",
    "AGES_00_01": "0-1",
    "AGES_02_04": "2-4",
    "AGES_05_11": "5-11",
    "AGES_12_17": "12-17",
    "AGES_18_64": "18-64",
    "AGES_65PLUS": "65+",
}


@dataclass
class TxEdVisitsAgeRespiratoryPipeline(Pipeline):
    state: str = "tx"
    source: str = "ed_visits_age_respiratory"
    schedule: str | None = "change_check"
    output_name: str = "ed_visits_age_respiratory"

    def change_token(self) -> str | None:
        return arcgis_item_token(_URL)

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts={"data.xlsx": fetch_excel(_URL)})

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> pl.DataFrame:
        content = raw.parts["data.xlsx"]
        df = parse_data_tab(content)
        notes = parse_notes_tab(content)
        if notes:
            df = df.with_columns(pl.lit(notes).alias("data_notes"))
        return df

    def transform(self, raw: pl.DataFrame, as_of: date | None = None) -> pl.DataFrame:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        """ED visit % by pathogen and age band, wide-by-age -> long.

        This frame is wide by age (ALL_AGES/AGES_00_01/.../AGES_65PLUS) with
        the pathogen selected by `RESPIRATORY_ILLNESS`, not wide by
        pathogen — `melt_to_canonical`'s single column->measure mapping
        doesn't fit two axes at once, so the age columns are unpivoted into
        (age, value) first, then the measure comes from
        `RESPIRATORY_ILLNESS` and age becomes `stratum`.
        """
        df = frames[self.output_name]
        long = df.unpivot(
            index=["GEOGRAPHY", "RESPIRATORY_ILLNESS", "WEEK_ENDING"],
            on=list(_AGE_COLUMNS),
            variable_name="_age_col",
            value_name="_value",
        )
        report_time = as_of or date.today()
        out = long.select(
            state=pl.lit(self.state),
            source=pl.lit(self.source),
            measure=pl.col("RESPIRATORY_ILLNESS").replace_strict(_ILLNESS_MEASURES, default=None),
            geo_level=pl.when(pl.col("GEOGRAPHY") == _STATEWIDE)
            .then(pl.lit("state"))
            .otherwise(pl.lit("state_region")),
            geo=pl.when(pl.col("GEOGRAPHY") == _STATEWIDE).then(pl.lit(self.state)).otherwise(pl.col("GEOGRAPHY")),
            stratum=stratum_expr(age=pl.col("_age_col").replace_strict(_AGE_COLUMNS, default=None)),
            time_type=pl.lit("week"),
            reference_time=week_ending_expr(parse_date_expr("WEEK_ENDING"), reported="end"),
            report_time=pl.lit(report_time, dtype=pl.Date),
            value=pl.col("_value").cast(pl.Float64, strict=False),
            value_text=pl.lit(None, dtype=pl.String),
        )
        return finalize_canonical(out)


pipeline = TxEdVisitsAgeRespiratoryPipeline()
