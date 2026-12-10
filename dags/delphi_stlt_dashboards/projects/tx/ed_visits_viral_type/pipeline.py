"""
Texas DSHS — Weekly Emergency Department Visits by Viral Respiratory Illness Type,
as a Percent of All Emergency Department Visits.

Source: https://txdshsea.maps.arcgis.com/sharing/rest/content/items/08aa5a468ea84b209e97f19444503e6f/data
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import polars as pl

from fiftystate.common.change import arcgis_item_token
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import finalize_canonical, melt_to_canonical, parse_date_expr, week_ending_expr
from projects.tx.download import fetch_excel, parse_data_tab, parse_notes_tab

logger = logging.getLogger("fiftystate.tx.ed_visits_viral_type")

_URL = "https://txdshsea.maps.arcgis.com/sharing/rest/content/items/08aa5a468ea84b209e97f19444503e6f/data"

_STATEWIDE = "Statewide"

#: `PERC_*` are percent of all ED visits attributable to each pathogen, same
#: concept as az/nssp_ed's pathogen->`*_ed_visits_pct` names, so those are
#: reused. `PERC_COMB` ("all respiratory combined") reuses `all_respiratory_
#: ed_visits_pct`, the name mi/region_ed_visits and mi/ed_visits already use
#: for the same "Combined" concept, rather than coining a third synonym.
_MEASURES: dict[str, str] = {
    "PERC_COVID": "covid_ed_visits_pct",
    "PERC_RSV": "rsv_ed_visits_pct",
    "PERC_INFLUENZA": "flu_ed_visits_pct",
    "PERC_COMB": "all_respiratory_ed_visits_pct",
}


@dataclass
class TxEdVisitsViralTypePipeline(Pipeline):
    state: str = "tx"
    source: str = "ed_visits_viral_type"
    schedule: str | None = "change_check"
    output_name: str = "ed_visits_viral_type"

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
        """ED visits by pathogen, % of all ED visits, by region (wide) -> long.

        `WEEK_ENDING` is "mm/dd/yyyy"; `GEOGRAPHY` is "Statewide" or a PHR.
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
        )
        return finalize_canonical(out)


pipeline = TxEdVisitsViralTypePipeline()
