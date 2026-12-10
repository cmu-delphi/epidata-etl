"""Riverside County (CA) — Respiratory Dashboard (Power BI), RUHS Public Health.

Page: https://www.ruhealth.org/public-health/epidemiology-program-evaluation/data-report-statistics/infectious-and-communicable-disease
Whole tables of the report's data model are queried over plain HTTP
(`fiftystate.common.powerbi_http`, no browser), plus the report's own label for
its newest complete week, which is a measure rather than a table column.
Tables, measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import ClassVar

import polars as pl
import requests
from fiftystate.common.http import _HEADERS
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.powerbi import decode_flat_rows
from fiftystate.common.powerbi_http import _report, decode_table, fetch_tables
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_key_conflicts,
    epoch_ms_to_date_expr,
    finalize_canonical,
    long_to_canonical,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.ca.riverside_respiratory")

_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiNzFkNTg4NzEtNjEwZS00YThjLWJiNzQtNTE1MTRmYWIzYmZkIiwidCI6"
    "ImI3MTVhYWNhLTk2OGYtNDcxOS1iYjA0LWVkMzE3MGUwOGE2OSJ9"
)

_COUNTY_FIPS = "06065"

#: Weekly ED visit counts, one row per (week start Sunday, disease).
_TABLE = "aggregated_weekly_counts"

#: The table's `Disease` value -> canonical measure. `ili` is in the model but not shown on the
#: dashboard and not defined in its notes (README).
_MEASURES = {
    "covid": "covid_ed_visits_count",
    "flu": "flu_ed_visits_count",
    "rsv": "rsv_ed_visits_count",
    "ili": "ili_ed_visits_count",
}

#: Report measures read alongside the table: when the data was last updated, and the week the
#: dashboard treats as the newest complete one ("Week Ending 11/28/2026").
_LABELS_PART = "labels"
_LABEL_MEASURES = ("date_last_updated", "weekending_card_label")


def _fetch_measures(url: str, table: str, measures: tuple[str, ...], *, timeout: int = 120) -> bytes:
    """The unmodified `querydata` response for some ungrouped measures of a public report."""
    api, key, model_id = _report(url, timeout)
    select = [
        {"Measure": {"Expression": {"SourceRef": {"Source": "m"}}, "Property": m}, "Name": f"{table}.{m}"}
        for m in measures
    ]
    command = {
        "Query": {"Version": 2, "From": [{"Name": "m", "Entity": table, "Type": 0}], "Select": select},
        "Binding": {"Primary": {"Groupings": [{"Projections": list(range(len(measures)))}]}, "Version": 1},
    }
    query = {
        "QueryId": "",
        "ApplicationContext": {},
        "Query": {"Commands": [{"SemanticQueryDataShapeCommand": command}]},
    }
    response = requests.post(
        f"{api}/public/reports/querydata",
        params={"synchronous": "true"},
        json={"version": "1.0.0", "cancelQueries": [], "modelId": model_id, "queries": [query]},
        headers={**_HEADERS, "X-PowerBI-ResourceKey": key},
        timeout=timeout,
    )
    response.raise_for_status()
    if b'"dsr"' not in response.content:
        raise RuntimeError(f"Power BI measure query returned no data: {response.content[:300]!r}")
    return response.content


def last_complete_week_end(labels: bytes) -> date:
    """The Saturday in the report's "Week Ending MM/DD/YYYY" card label."""
    rows = decode_flat_rows(json.loads(labels))
    text = rows[0][_LABEL_MEASURES.index("weekending_card_label")] if rows else None
    match = re.fullmatch(r"\s*Week Ending (\d{1,2}/\d{1,2}/\d{4})\s*", text or "")
    if match is None:
        raise RuntimeError(f"ca/riverside_respiratory: unexpected week-ending label {text!r}")
    return datetime.strptime(match.group(1), "%m/%d/%Y").date()


@dataclass
class CaRiversideRespiratoryPipeline(Pipeline):
    state: str = "ca"
    source: str = "riverside_respiratory"
    schedule: str | None = "daily"
    update_weekday: int | None = 3  # Thursdays (README)
    output_name: str = "ed_visits"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Infectious and communicable disease data": (
            "https://www.ruhealth.org/public-health/epidemiology-program-evaluation/"
            "data-report-statistics/infectious-and-communicable-disease"
        ),
        "Respiratory Dashboard (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        parts = fetch_tables(_REPORT_URL, [_TABLE])
        parts[_LABELS_PART] = _fetch_measures(_REPORT_URL, "dimMeasures", _LABEL_MEASURES)
        return RawArtifact(parts=parts)

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        week_end = last_complete_week_end(raw.parts[_LABELS_PART])
        df = decode_table(raw.parts[_TABLE])
        return {self.output_name: df.with_columns(last_complete_week_end=pl.lit(week_end))}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        df = frames[self.output_name]
        unknown = set(df["Disease"].drop_nulls().unique()) - set(_MEASURES)
        if unknown:
            raise RuntimeError(f"{self.pipeline_id}: {_TABLE} has diseases this pipeline does not know: {unknown}")
        # `Date` is the MMWR week's Sunday (the dashboard labels the week of 11/22 "11/22 to 11/28").
        week_end = week_ending_expr(epoch_ms_to_date_expr("Date"), reported="start")
        df = df.with_columns(week_end=week_end, Count=pl.col("Count").cast(pl.Float64))
        # The newest week is a partial count (updated Thursdays); keep only weeks the report calls complete.
        complete = df.filter(pl.col("week_end") <= pl.col("last_complete_week_end"))
        if dropped := df.height - complete.height:
            logger.info(
                "%s: dropped %d row(s) for weeks after the report's last complete week", self.pipeline_id, dropped
            )
        out = long_to_canonical(
            complete.filter(pl.col("Count").is_not_null()),
            state=self.state,
            source=self.source,
            measure=pl.col("Disease").replace_strict(_MEASURES, default=None),
            value="Count",
            reference_time="week_end",
            report_time=as_of or date.today(),
            geo=pl.lit(_COUNTY_FIPS),
            geo_level="county",
            time_type="week",
        )
        return finalize_canonical(drop_key_conflicts(out, name=self.pipeline_id))


pipeline = CaRiversideRespiratoryPipeline()
