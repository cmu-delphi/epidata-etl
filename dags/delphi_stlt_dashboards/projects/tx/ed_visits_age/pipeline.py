"""
Texas DSHS — Weekly Emergency Department Visits by Age Group.

Source: https://txdshsea.maps.arcgis.com/sharing/rest/content/items/3e3fc5f40e8b45e58192d5088363cb41/data
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import polars as pl

from fiftystate.common.change import arcgis_item_token
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import finalize_canonical, melt_to_canonical, parse_date_expr, stratum_expr, week_ending_expr
from projects.tx.download import fetch_excel, parse_data_tab, parse_notes_tab

logger = logging.getLogger("fiftystate.tx.ed_visits_age")

_URL = "https://txdshsea.maps.arcgis.com/sharing/rest/content/items/3e3fc5f40e8b45e58192d5088363cb41/data"

_STATEWIDE = "Statewide"

#: ED visit counts by pathogen, same concept as the `*_ed_visits_pct`
#: measures elsewhere but a raw count here, so `_count` rather than `_pct`.
#: `Combined_Count` reuses `all_respiratory_ed_visits_count`, mirroring the
#: `all_respiratory_ed_visits_pct` name already used for the analogous percent
#: measure (mi/region_ed_visits, mi/ed_visits, tx/ed_visits_viral_type).
_MEASURES: dict[str, str] = {
    "COVID_Count": "covid_ed_visits_count",
    "RSV_Count": "rsv_ed_visits_count",
    "INFLUENZA_Count": "flu_ed_visits_count",
    "Combined_Count": "all_respiratory_ed_visits_count",
}

#: AGE_GROUP -> stratum age label; "All_ages" collapses to null via
#: `stratum_expr`'s "all" drop rule.
_AGE_MAP: dict[str, str] = {
    "Ages_00_01": "0-1",
    "Ages_02_04": "2-4",
    "Ages_05_11": "5-11",
    "Ages_12_17": "12-17",
    "Ages_18_64": "18-64",
    "Ages_65plus": "65+",
    "All_ages": "all",
}


@dataclass
class TxEdVisitsAgePipeline(Pipeline):
    state: str = "tx"
    source: str = "ed_visits_age"
    schedule: str | None = "change_check"
    output_name: str = "ed_visits_age"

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
        """ED visit counts by pathogen, age group, and region (wide) -> long.

        `WEEK_ENDING` is "mm/dd/yyyy"; `GEOGRAPHY` is "Statewide" or a PHR;
        `AGE_GROUP` becomes `stratum` via `_AGE_MAP`.
        """
        df = frames[self.output_name]
        out = melt_to_canonical(
            df,
            state=self.state,
            source=self.source,
            measures=_MEASURES,
            reference_time=week_ending_expr(parse_date_expr("WEEK_ENDING"), reported="end"),
            report_time=as_of or date.today(),
            geo=pl.when(pl.col("GEOGRAPHY") == _STATEWIDE).then(pl.lit(self.state)).otherwise(pl.col("GEOGRAPHY")),
            geo_level=pl.when(pl.col("GEOGRAPHY") == _STATEWIDE)
            .then(pl.lit("state"))
            .otherwise(pl.lit("state_region")),
            time_type="week",
            stratum=stratum_expr(age=pl.col("AGE_GROUP").replace_strict(_AGE_MAP, default=None)),
        )
        return finalize_canonical(out)


pipeline = TxEdVisitsAgePipeline()
