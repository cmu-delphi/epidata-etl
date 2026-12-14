"""Texas DSHS — COVID/Flu/RSV Hospital Admission Rates per 100k by Public Health Region."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl

from fiftystate.common.change import arcgis_item_token
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import finalize_canonical, melt_to_canonical, week_ending_expr
from projects.tx.download import fetch_excel, parse_data_tab, parse_notes_tab

logger = logging.getLogger("fiftystate.tx.hosp_rates")

_URL = "https://txdshsea.maps.arcgis.com/sharing/rest/content/items/2fc09745b2494178ae490f752f7c2dfb/data"

#: The weeks before the current file (2022-11-26 to 2024-05-11, no RSV) are in a separate DSHS item,
#: frozen since 2024-05-16: https://txdshsea.maps.arcgis.com/sharing/rest/content/items/3456b2c6e77a49d8a84634bbc5206fc5/data
#: It is kept in this folder byte for byte as downloaded on 2026-12-14, so a scheduled pull still makes
#: one request. Its last week, 2024-05-11, is incomplete (2 of 9 rows missing, every value zero)
#: and is dropped, with anything later.
HISTORY_FILE = Path(__file__).with_name("history_2022-11-26_2024-05-11.xlsx")
HISTORY_BEFORE = date(2024, 5, 11)

_STATEWIDE = "Statewide"

#: Per-100k hospital admission rates (range 0-8.8), same measure family as
#: ca/respiratory_dashboard's `*_ADM_RATE` columns -> reuse its names.
_MEASURES: dict[str, str] = {
    "covid_rate": "covid_hosp_admission_rate",
    "flu_rate": "flu_hosp_admission_rate",
    "rsv_rate": "rsv_hosp_admission_rate",
}


def with_history(current: pl.DataFrame, history_content: bytes) -> pl.DataFrame:
    """Append the historical file's weeks before `HISTORY_BEFORE` to the current file's rows.

    The historical file has no `rsv_rate` column, so its rows carry a null there, which
    `finalize_canonical` drops: RSV simply has no rows before 2024-11-02.
    """
    history = parse_data_tab(history_content).filter(pl.col("week_ending").cast(pl.Date) < HISTORY_BEFORE)
    if set(history.columns) != set(current.columns) - {"rsv_rate", "data_notes"}:
        raise RuntimeError(f"historical columns {history.columns} do not match the current file's {current.columns}")
    first_current = current.select(pl.col("week_ending").cast(pl.Date).min()).item()
    if first_current is not None and first_current <= HISTORY_BEFORE:
        raise RuntimeError(f"the current file now starts {first_current}, inside the historical weeks")
    return pl.concat([current, history], how="diagonal_relaxed")


@dataclass
class TxHospRatesPipeline(Pipeline):
    state: str = "tx"
    source: str = "hosp_rates"
    schedule: str | None = "change_check"
    output_name: str = "hosp_rates"

    def change_token(self) -> str | None:
        return arcgis_item_token(_URL)

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts={"data.xlsx": fetch_excel(_URL)})

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> pl.DataFrame:
        """The current file, with the frozen historical weeks (read from this folder, not downloaded) appended."""
        content = raw.parts["data.xlsx"]
        df = parse_data_tab(content)
        notes = parse_notes_tab(content)
        if notes:
            df = df.with_columns(pl.lit(notes).alias("data_notes"))
        return with_history(df, HISTORY_FILE.read_bytes())

    def transform(self, raw: pl.DataFrame, as_of: date | None = None) -> pl.DataFrame:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        """Hospital admission rates per 100k by region (wide) -> long."""
        df = frames[self.output_name]
        out = melt_to_canonical(
            df,
            state=self.state,
            source=self.source,
            measures=_MEASURES,
            reference_time=week_ending_expr(pl.col("week_ending").cast(pl.Date), reported="end"),
            report_time=as_of or date.today(),
            geo=pl.when(pl.col("geo") == _STATEWIDE).then(pl.lit(self.state)).otherwise(pl.col("geo")),
            geo_level=pl.when(pl.col("geo") == _STATEWIDE).then(pl.lit("state")).otherwise(pl.lit("state_region")),
            time_type="week",
        )
        return finalize_canonical(out)


pipeline = TxHospRatesPipeline()
