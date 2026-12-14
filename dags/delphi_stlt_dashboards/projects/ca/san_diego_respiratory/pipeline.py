"""San Diego County (CA) — respiratory virus dashboards (Tableau Public).

Four workbooks, each read through Tableau sessions over plain HTTP (no browser):
the surveillance dashboard (cases, hospitalizations, deaths; its metric filter is
switched to reach the last two), the combined dashboard the county page now embeds
(test positivity, emergency department share, share of deaths), the emergency
department syndromic dashboard, and the Public Health Laboratory's wastewater
dashboard (one tab per virus; its site filter is switched to each treatment plant).
Measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import logging
import re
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

#: The combined dashboard: view -> (worksheet, measure after the pathogen prefix for the percent, and for the count
#: beside it; a count name without "{p}" is one figure for all pathogens).
_COMBINED_WORKBOOK = "DraftCombinedUpdates"
_COMBINED: dict[str, tuple[str, str, str | None]] = {
    "DashPercPos": ("PercPos", "test_positivity_pct", "{p}_test_count"),
    "DashED": ("ED", "ed_visits_pct", "ed_visit_count"),
    "DashDeaths": ("Deaths", "death_pct", None),
}
_COMBINED_PATHOGENS: dict[str, str] = {"COVID": "covid", "Influenza": "flu", "RSV": "rsv"}

#: The syndromic dashboard: share of emergency department visits by syndrome, already in percent.
_SYNDROMIC_WORKBOOK = "COVID-19Syndromic"
_SYNDROMIC_VIEW = "Syndromic"
_SYNDROMIC_WORKSHEET = "Syndrome"
_SYNDROMES: dict[str, str] = {
    "Respiratory Symptoms": "all_respiratory_ed_visits_pct",
    "Influenza-like Illness": "ili_ed_visits_pct",
    "COVID-Like Illness": "cli_ed_visits_pct",
}

#: The Public Health Laboratory's wastewater dashboard: one tab per virus, each a single worksheet with a
#: single-value site filter. View (as in the URL) -> (dashboard name, worksheet, pathogen prefix).
_WW_WORKBOOK = "SDPHL_WW_ddPCR"
_WW_VIEWS: dict[str, tuple[str, str, str]] = {
    "SARS-CoV-2": ("SARS-CoV-2", "SC2", "covid"),
    "InfluenzaA": ("Influenza A", "FLU-A", "flu_a"),
    "InfluenzaB": ("Influenza B", "FLU-B", "flu_b"),
    "RSV": ("RSV", "RSVsource", "rsv"),
}
#: Site as the filter names it -> raw part name. Which treatment plant each is: README.md, "Wastewater sites".
_WW_SITES: dict[str, str] = {"Encina": "encina", "Point Loma": "point_loma", "South Bay": "south_bay"}
#: The worksheet's "Measure Names" (the lab behind each line) -> measure after the pathogen prefix. SDPHL is the
#: county's own lab, current; the others are earlier labs' results the dashboard keeps for history.
_WW_SERIES: dict[str, str] = {
    "SDPHL": "wastewater_index",
    "UCSD (historical)": "ucsd_wastewater_index",
    "CDPH (historical)": "cdph_wastewater_index",
}
_WW_SITE_FIELD = re.compile(r"\[(federated\.[0-9a-z]+)\]\.\[none:Site:nk\]")

_LONG = {"measure": pl.String, "week_end": pl.String, "value": pl.Float64}


def _view_parts(parts: dict[str, bytes], view: str) -> dict[str, bytes]:
    """One view's session out of the raw parts, which are named `<view>.<part>`."""
    return {name.removeprefix(f"{view}."): body for name, body in parts.items() if name.startswith(f"{view}.")}


def _site_filters(dashboard: str, worksheet: str):
    """The commands that switch a wastewater tab to each site, built from the tab's first response.

    The filter's field name holds the datasource id, so it is read from the dashboard rather than fixed here.
    """

    def commands(layout: bytes) -> dict[str, tuple[str, dict[str, str]]]:
        fields = set(_WW_SITE_FIELD.findall(layout.decode("utf-8")))
        if len(fields) != 1:
            raise RuntimeError(f"ca/san_diego_respiratory: wastewater tab {dashboard!r} has {len(fields)} site filters, expected 1")
        field = f"[{fields.pop()}].[none:Site:nk]"
        return {part: categorical_filter(worksheet, dashboard, field, [site]) for site, part in _WW_SITES.items()}

    return commands


def _ww_site_shown(body: bytes) -> str | None:
    """The site a wastewater response is for, from the chart's title ("SARS-CoV-2 at Point Loma")."""
    found = set(re.findall(r'"caption":\s*"[^"]* at ([^"]+)"', body.decode("utf-8")))
    return found.pop() if len(found) == 1 else None


def _worksheet(parts: dict[str, bytes], view: str, part: str, worksheet: str) -> pl.DataFrame:
    df = decode_session(_view_parts(parts, view))[part].get(worksheet)
    if df is None or df.is_empty():
        raise RuntimeError(f"ca/san_diego_respiratory: no {worksheet} rows in {view} ({part})")
    return df


@dataclass
class CaSanDiegoRespiratoryPipeline(Pipeline):
    state: str = "ca"
    source: str = "san_diego_respiratory"
    schedule: str | None = "daily"
    output_name: str = "weekly"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Respiratory virus surveillance dashboard": f"{_HOST}/views/{_WORKBOOK}/{_VIEW}",
        "Combined dashboard (test positivity)": f"{_HOST}/views/DraftCombinedUpdates/DashPercPos",
        "Emergency department syndromic dashboard": f"{_HOST}/views/COVID-19Syndromic/Syndromic",
        "County page": "https://www.sandiegocounty.gov/content/sdc/hhsa/programs/phs/community_epidemiology/dc/respiratoryviruses/surveillance.html",
        "Wastewater dashboard (Public Health Laboratory)": f"{_HOST}/views/{_WW_WORKBOOK}/SARS-CoV-2",
        "Wastewater page": "https://www.sandiegocounty.gov/content/sdc/hhsa/programs/phs/phs_laboratory/WastewaterDashboard.html",
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        commands = {
            part: categorical_filter(_WORKSHEET, _VIEW, _METRIC_FIELD, [metric])
            for metric, (part, _) in _METRICS.items()
            if part != LAYOUT_PART
        }
        sessions = {_VIEW: fetch_session(_HOST, _WORKBOOK, _VIEW, commands=commands)}
        for view in _COMBINED:
            sessions[view] = fetch_session(_HOST, _COMBINED_WORKBOOK, view)
        sessions[_SYNDROMIC_VIEW] = fetch_session(_HOST, _SYNDROMIC_WORKBOOK, _SYNDROMIC_VIEW)
        for view, (dashboard, worksheet, _) in _WW_VIEWS.items():
            sessions[f"ww_{view}"] = fetch_session(_HOST, _WW_WORKBOOK, view, commands=_site_filters(dashboard, worksheet))
        return RawArtifact(parts={f"{view}.{part}": body for view, parts in sessions.items() for part, body in parts.items()})

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        """Long rows: `weekly` (measure, week-ending date as the dashboard writes it, value) for the county
        dashboards, and `wastewater` (measure, site, sample date, value) for the laboratory's."""
        weekly = pl.concat([self._surveillance(raw.parts), self._combined(raw.parts), self._syndromic(raw.parts)])
        return {self.output_name: weekly, "wastewater": self._wastewater(raw.parts)}

    def _wastewater(self, parts: dict[str, bytes]) -> pl.DataFrame:
        frames = []
        for view, (_, worksheet, pathogen) in _WW_VIEWS.items():
            session = _view_parts(parts, f"ww_{view}")
            decoded = decode_session(session)
            for site, part in _WW_SITES.items():
                shown = _ww_site_shown(session[part])
                if shown != site:
                    raise RuntimeError(f"ca/san_diego_respiratory: asked {view} for {site}, the dashboard shows {shown!r}")
                df = decoded[part].get(worksheet)
                if df is None or df.is_empty():
                    raise RuntimeError(f"ca/san_diego_respiratory: no {worksheet} rows for {site}")
                unknown = set(df["Measure Names"].unique()) - set(_WW_SERIES)
                if unknown:
                    raise RuntimeError(f"ca/san_diego_respiratory: wastewater series this pipeline does not know: {unknown}")
                frames.append(
                    df.select(
                        (pl.lit(f"{pathogen}_") + pl.col("Measure Names").replace_strict(_WW_SERIES)).alias("measure"),
                        pl.lit(site).alias("site"),
                        pl.col("Sample Date").alias("sample_date"),
                        pl.col("Measure Values").cast(pl.Float64).alias("value"),
                    )
                )
        return pl.concat(frames)

    def _surveillance(self, parts: dict[str, bytes]) -> pl.DataFrame:
        frames = []
        for metric, (part, name) in _METRICS.items():
            df = _worksheet(parts, _VIEW, part, _WORKSHEET)
            shown = df["Metric (Time Series)"].unique().to_list()
            if shown != [metric]:
                raise RuntimeError(f"ca/san_diego_respiratory: asked for {metric}, the dashboard returned {shown}")
            unknown = set(df["Rate Name"].unique()) - set(_RATE_PER_100K)
            if unknown:
                raise RuntimeError(f"ca/san_diego_respiratory: rates in a unit this pipeline does not know: {unknown}")
            prefix = pl.concat_str(pl.col("Disease").replace_strict(_PATHOGENS, default=None), pl.lit(f"_{name}_"))
            rate = pl.col("SUM(Rate)").cast(pl.Float64) * pl.col("Rate Name").replace_strict(_RATE_PER_100K, return_dtype=pl.Float64)
            for column, value in (("count", pl.col("SUM(Count)").cast(pl.Float64)), ("rate", rate)):
                frames.append(
                    df.select(
                        pl.concat_str(prefix, pl.lit(column)).alias("measure"),
                        pl.col("ATTR(WkEndActual)").alias("week_end"),
                        value.alias("value"),
                    )
                )
        return pl.concat(frames).cast(_LONG)

    def _combined(self, parts: dict[str, bytes]) -> pl.DataFrame:
        frames = []
        for view, (worksheet, percent, count) in _COMBINED.items():
            # The worksheet's second pane is the shaded activity-level bands, which have no week.
            df = _worksheet(parts, view, LAYOUT_PART, worksheet).filter(pl.col("ATTR(Wk End)").is_not_null())
            pathogen = pl.col("Disease").replace_strict(_COMBINED_PATHOGENS, default=None)
            frames.append(
                df.select(
                    pl.concat_str(pathogen, pl.lit(f"_{percent}")).alias("measure"),
                    pl.col("ATTR(Wk End)").alias("week_end"),
                    (pl.col("SUM(Percent)").cast(pl.Float64) * 100).alias("value"),
                )
            )
            if count is None:
                continue
            counts = df.select(
                pl.format(count.replace("{p}", "{}"), pathogen).alias("measure") if "{p}" in count else pl.lit(count).alias("measure"),
                pl.col("ATTR(Wk End)").alias("week_end"),
                pl.col("SUM(Tests_Visits)").cast(pl.String).str.replace_all(",", "").cast(pl.Float64, strict=False).alias("value"),
            ).filter(pl.col("value").is_not_null())
            # A count for all pathogens is repeated on each pathogen's row.
            frames.append(counts.unique(maintain_order=True))
        return pl.concat(frames).cast(_LONG)

    def _syndromic(self, parts: dict[str, bytes]) -> pl.DataFrame:
        df = _worksheet(parts, _SYNDROMIC_VIEW, LAYOUT_PART, _SYNDROMIC_WORKSHEET)
        unknown = set(df["Pivot Field Names"].unique()) - set(_SYNDROMES)
        if unknown:
            raise RuntimeError(f"ca/san_diego_respiratory: syndromes this pipeline does not know: {unknown}")
        return df.select(
            pl.col("Pivot Field Names").replace_strict(_SYNDROMES).alias("measure"),
            pl.col("ATTR(week_ending)").alias("week_end"),
            pl.col("SUM(Pivot Field Values)").alias("value"),
        ).cast(_LONG)

    def transform(self, raw: pl.DataFrame, as_of: date | None = None) -> pl.DataFrame:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        df = frames[self.output_name]
        weekly = long_to_canonical(
            df.filter(pl.col("value").is_not_null() & pl.col("measure").is_not_null()),
            state=self.state,
            source=self.source,
            measure=pl.col("measure"),
            value="value",
            reference_time=week_ending_expr(parse_date_expr("week_end", formats=("%m/%d/%Y",)), reported="end"),
            report_time=as_of or date.today(),
            geo=pl.lit(_COUNTY_FIPS),
            geo_level="county",
            time_type="week",
        )
        ww = frames["wastewater"]
        wastewater = long_to_canonical(
            ww.filter(pl.col("value").is_not_null()),
            state=self.state,
            source=self.source,
            measure=pl.col("measure"),
            value="value",
            reference_time=parse_date_expr("sample_date", formats=("%m/%d/%Y",)),
            report_time=as_of or date.today(),
            geo=pl.col("site"),
            geo_level="wastewater_site",
            time_type="day",
        )
        out = drop_in_progress_weeks(pl.concat([weekly, wastewater]), name=self.pipeline_id)
        return finalize_canonical(drop_key_conflicts(out, name=self.pipeline_id))


pipeline = CaSanDiegoRespiratoryPipeline()
