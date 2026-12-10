"""Texas DSHS — Bed Occupancy % by Public Health Region (Inpatient and ICU, COVID/Flu/RSV)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import polars as pl

from fiftystate.common.change import arcgis_item_token
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import empty_canonical, finalize_canonical, melt_to_canonical, week_ending_expr
from projects.tx.download import fetch_excel, parse_data_tab, parse_notes_tab

logger = logging.getLogger("fiftystate.tx.bed_occupancy")

_URL = "https://txdshsea.maps.arcgis.com/sharing/rest/content/items/a03802fa906e4ebca163ae9bd217d686/data"

#: `geo` is "Statewide" or a Texas Public Health Region ("PHR 1", "PHR 4/5N",
#: ...); the statewide rollup maps to geo_level="state", the regions to
#: "state_region" (mirrors ca/respiratory_dashboard's statewide-vs-region
#: split).
_STATEWIDE = "Statewide"

#: `bed_type` ("ICU"/"Inpatient") changes what all_occ/covid_occ/flu_occ/
#: rsv_occ measure, so it is encoded in the measure name rather than left as
#: a stratum: `all_occ` is overall bed occupancy (not pathogen-specific),
#: the pathogen columns are that pathogen's share of occupied beds. Values
#: are percents (all_occ ranges 41.2-91.9).
_MEASURES_BY_BED_TYPE: dict[str, dict[str, str]] = {
    "ICU": {
        "all_occ": "icu_bed_occupancy_pct",
        "covid_occ": "covid_icu_bed_occupancy_pct",
        "flu_occ": "flu_icu_bed_occupancy_pct",
        "rsv_occ": "rsv_icu_bed_occupancy_pct",
    },
    "Inpatient": {
        "all_occ": "inpatient_bed_occupancy_pct",
        "covid_occ": "covid_inpatient_bed_occupancy_pct",
        "flu_occ": "flu_inpatient_bed_occupancy_pct",
        "rsv_occ": "rsv_inpatient_bed_occupancy_pct",
    },
}


@dataclass
class TxBedOccupancyPipeline(Pipeline):
    state: str = "tx"
    source: str = "bed_occupancy"
    schedule: str | None = "change_check"
    output_name: str = "bed_occupancy"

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
        """Bed occupancy % by region and bed type (wide) -> long.

        `bed_type` selects which measure names apply (see
        `_MEASURES_BY_BED_TYPE`), so this filters per bed_type and melts
        each slice separately rather than one wide melt. `data_notes` is
        provenance prose, not a measure, and is dropped by being absent
        from the measures map.
        """
        df = frames[self.output_name]
        report_time = as_of or date.today()
        parts = []
        for bed_type, measures in _MEASURES_BY_BED_TYPE.items():
            sub = df.filter(pl.col("bed_type") == bed_type)
            if sub.height == 0:
                continue
            parts.append(
                melt_to_canonical(
                    sub,
                    state=self.state,
                    source=self.source,
                    measures=measures,
                    reference_time=week_ending_expr(pl.col("week_ending").cast(pl.Date), reported="end"),
                    report_time=report_time,
                    geo=pl.when(pl.col("geo") == _STATEWIDE).then(pl.lit(self.state)).otherwise(pl.col("geo")),
                    geo_level=pl.when(pl.col("geo") == _STATEWIDE).then(pl.lit("state")).otherwise(pl.lit("state_region")),
                    time_type="week",
                )
            )
        if not parts:
            return empty_canonical()
        return finalize_canonical(pl.concat(parts))


pipeline = TxBedOccupancyPipeline()
