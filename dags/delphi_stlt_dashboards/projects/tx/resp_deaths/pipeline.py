"""Texas DSHS — Viral Respiratory Deaths (% of all-cause deaths, ICD-10 coded, statewide).

Primary data sheet is named 'Resp_Deaths_ALL', not 'Data'.

Per DSHS's notes (read 2026-12-08): the values are the weekly percent of all deaths, not counts;
the newest two weeks are held back on purpose; and the percent is suppressed when a week has 1 to
9 deaths from the virus, which may be published as 0. A zero here is therefore not always "none".
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import polars as pl

from fiftystate.common.change import arcgis_item_token
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import finalize_canonical, melt_to_canonical, week_ending_expr
from projects.tx.download import fetch_excel, parse_data_tab, parse_notes_tab

logger = logging.getLogger("fiftystate.tx.resp_deaths")

_URL = "https://txdshsea.maps.arcgis.com/sharing/rest/content/items/8db08280c11b416ab2dfc4d8a762d0ac/data"

#: `PERC_*` here are percent OF ALL-CAUSE DEATHS attributable to each
#: pathogen (per the docstring title), NOT percent of ED visits — a
#: different denominator from the `*_ed_visits_pct` measures elsewhere in
#: the fleet, so these get their own distinct name rather than reusing that
#: family and silently changing what "_pct" means.
_MEASURES: dict[str, str] = {
    "PERC_COVID": "covid_death_pct",
    "PERC_RSV": "rsv_death_pct",
    "PERC_INFLUENZA": "flu_death_pct",
}


@dataclass
class TxRespDeathsPipeline(Pipeline):
    state: str = "tx"
    source: str = "resp_deaths"
    schedule: str | None = "change_check"
    output_name: str = "resp_deaths"

    def change_token(self) -> str | None:
        return arcgis_item_token(_URL)

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts={"data.xlsx": fetch_excel(_URL)})

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> pl.DataFrame:
        content = raw.parts["data.xlsx"]
        df = parse_data_tab(content, sheet_name="resp_deaths_all")
        notes = parse_notes_tab(content)
        if notes:
            df = df.with_columns(pl.lit(notes).alias("data_notes"))
        return df

    def transform(self, raw: pl.DataFrame, as_of: date | None = None) -> pl.DataFrame:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        """Statewide viral respiratory deaths, % of all-cause deaths (wide) -> long.

        No geography column — this frame is statewide only, so geo is the
        pipeline's own state code.
        """
        df = frames[self.output_name]
        out = melt_to_canonical(
            df,
            state=self.state,
            source=self.source,
            measures=_MEASURES,
            reference_time=week_ending_expr(pl.col("WEEK_ENDING").cast(pl.Date), reported="end"),
            report_time=as_of or date.today(),
            geo=pl.lit(self.state),
            geo_level="state",
            time_type="week",
        )
        return finalize_canonical(out)


pipeline = TxRespDeathsPipeline()
