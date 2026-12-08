"""San Diego County (CA) — respiratory virus surveillance dashboard (Tableau Public).

Dashboard: https://public.tableau.com/views/DraftRespDash_750/RespDash_750
Read through a Tableau session over plain HTTP (no browser); the dashboard's
metric filter is switched to reach hospitalizations and deaths.
Measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from typing import ClassVar

import polars as pl

from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_in_progress_weeks,
    drop_key_conflicts,
    finalize_canonical,
    long_to_canonical,
    parse_date_expr,
    week_ending_expr,
)
from fiftystate.tableau.session import LAYOUT_PART, categorical_filter, decode_session, fetch_session

logger = logging.getLogger("fiftystate.ca.san_diego_respiratory")

_HOST = "https://public.tableau.com"
_WORKBOOK = "DraftRespDash_750"
_VIEW = "RespDash_750"
_WORKSHEET = "TimeSeriesRolling"  # every week since July 2021, all three viruses

#: The dashboard's "metric" filter. It opens on Cases; the others are fetched by changing it.
_METRIC_FIELD = "[federated.0awy2xn0o041gc17mlr2408o222d].[none:Calculation_1246934154856603648:nk]"

#: Metric as the dashboard names it -> (raw part, measure name after the pathogen prefix).
_METRICS: dict[str, tuple[str, str]] = {
    "Cases": (LAYOUT_PART, "case"),
    "Hospitalizations": ("hospitalizations", "hosp_admission"),
    "Deaths": ("deaths", "death"),
}

_PATHOGENS: dict[str, str] = {"COVID-19": "covid", "Influenza": "flu", "RSV": "rsv"}

#: The dashboard's rate unit -> multiplier to per 100,000 (deaths are shown per million).
_RATE_PER_100K: dict[str, float] = {"100K": 1.0, "Million": 0.1}

_COUNTY_FIPS = "06073"


@dataclass
class CaSanDiegoRespiratoryPipeline(Pipeline):
    state: str = "ca"
    source: str = "san_diego_respiratory"
    output_name: str = "weekly"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Respiratory virus surveillance dashboard": f"{_HOST}/views/{_WORKBOOK}/{_VIEW}",
        "County page": "https://www.sandiegocounty.gov/content/sdc/hhsa/programs/phs/community_epidemiology/dc/respiratoryviruses/surveillance.html",
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        commands = {
            part: categorical_filter(_WORKSHEET, _VIEW, _METRIC_FIELD, [metric])
            for metric, (part, _) in _METRICS.items()
            if part != LAYOUT_PART
        }
        return RawArtifact(parts=fetch_session(_HOST, _WORKBOOK, _VIEW, commands=commands))

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> pl.DataFrame:
        sheets = decode_session(raw.parts)
        frames = []
        for metric, (part, _) in _METRICS.items():
            df = sheets[part].get(_WORKSHEET)
            if df is None or df.is_empty():
                raise RuntimeError(f"ca/san_diego_respiratory: no {_WORKSHEET} rows for {metric}")
            shown = df["Metric (Time Series)"].unique().to_list()
            if shown != [metric]:
                raise RuntimeError(f"ca/san_diego_respiratory: asked for {metric}, the dashboard returned {shown}")
            frames.append(
                df.select(
                    pl.col("Metric (Time Series)").alias("metric"),
                    pl.col("Disease").alias("disease"),
                    pl.col("ATTR(WkEndActual)").alias("week_end"),
                    pl.col("SUM(Count)").cast(pl.Float64).alias("count"),
                    pl.col("SUM(Rate)").cast(pl.Float64).alias("rate"),
                    pl.col("Rate Name").alias("rate_name"),
                )
            )
        return pl.concat(frames)

    def transform(self, raw: pl.DataFrame, as_of: date | None = None) -> pl.DataFrame:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        df = frames[self.output_name]
        unknown = set(df["rate_name"].unique()) - set(_RATE_PER_100K)
        if unknown:
            raise RuntimeError(f"ca/san_diego_respiratory: rates in a unit this pipeline does not know: {unknown}")
        df = df.with_columns(pl.col("rate") * pl.col("rate_name").replace_strict(_RATE_PER_100K, return_dtype=pl.Float64))
        prefix = pl.concat_str(
            pl.col("disease").replace_strict(_PATHOGENS, default=None),
            pl.lit("_"),
            pl.col("metric").replace_strict({metric: name for metric, (_, name) in _METRICS.items()}, default=None),
        )
        parts = [
            long_to_canonical(
                df.filter(pl.col(column).is_not_null()),
                state=self.state,
                source=self.source,
                measure=pl.concat_str(prefix, pl.lit(f"_{column}")),
                value=column,
                reference_time=week_ending_expr(parse_date_expr("week_end", formats=("%m/%d/%Y",)), reported="end"),
                report_time=as_of or date.today(),
                geo=pl.lit(_COUNTY_FIPS),
                geo_level="county",
                time_type="week",
            )
            for column in ("count", "rate")
        ]
        out = drop_in_progress_weeks(pl.concat(parts), name=self.pipeline_id)
        return finalize_canonical(drop_key_conflicts(out, name=self.pipeline_id))


pipeline = CaSanDiegoRespiratoryPipeline()
