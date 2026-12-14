"""Sacramento County (CA) — Respiratory Virus Diseases dashboard (Power BI).

Page: https://dhs.saccounty.gov/us/en/public-health/performance-and-insights/results-and-data/respiratory-virus-diseases-dashboard.html
Whole tables of the report's data model are queried over plain HTTP
(`fiftystate.common.powerbi_http`, no browser), plus one measure, the last
ED week the dashboard shows. The 2022/23 and 2023/24 seasons of the all-ages
COVID, flu and RSV ED percentages come from the county's retired previous-season
report, kept beside this file and read from disk (`prior_seasons`).
Tables, measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import ClassVar

import polars as pl
import requests

from fiftystate.common.http import _HEADERS
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.powerbi_http import _report, decode_table, fetch_tables
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_in_progress_weeks,
    drop_key_conflicts,
    epiweek_ending,
    epoch_ms_to_date_expr,
    finalize_canonical,
    long_to_canonical,
    melt_to_canonical,
    stratum_expr,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.ca.sacramento_respiratory")

_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiNDEzZjg0MTAtYzJmNS00OWRhLWFmZjMtOWRlMWRkYmRkMDY5IiwidCI6"
    "IjJiMDc3NDMxLWEzYjAtNGIxYy1iYjc3LWY2NmExMTMyZGFhMiJ9"
)

_COUNTY_FIPS = "06067"
#: The one plant the wastewater series come from (the dashboard's notes name it).
_WW_SITE = "Sacramento Regional Wastewater Treatment Plant"

#: Every date in the model is a week START (Sunday); the dashboard's axes say "Week Start Date".
_DATE = "timeSeriesData.date"

#: NSSP ESSENCE, all ages: model table -> (pathogen, ED visits only?). `count` is a percentage.
#: Each row's `details` link holds the ESSENCE query. With `hasBeenE=1` it counts ED visits only;
#: without it, every encounter in the hospital data (so `visits`, not `ed_visits`, in the name).
_SYS: dict[str, tuple[str, bool]] = {
    "SyS COVID": ("covid", True),
    "SyS Flu": ("flu", True),
    "SyS RSV": ("rsv", True),
    "SyS All": ("all_respiratory", False),
}
#: The same by age (this season only).
_SYS_AGE: dict[str, tuple[str, bool]] = {
    "SyS COVID Age": ("covid", True),
    "SyS Flu Age": ("flu", False),
    "SyS RSV Age": ("rsv", True),
}
_ED_ONLY = "hasBeenE=1"
#: ESSENCE age label -> stratum age. "Unknown" (a handful of visits) is not loaded.
_AGES: dict[str, str | None] = {
    "00-04": "0-4",
    "05-17": "5-17",
    "18-44": "18-44",
    "45-64": "45-64",
    "65+": "65+",
    "Unknown": None,
}
#: Wastewater (WastewaterSCAN), weekly trimmed average of PMMoV-normalized concentration x 1e6.
_WW_TABLE = "WW Weekly"
_WW: dict[str, str] = {
    "sars-cov-2": "covid_wastewater_ratio",
    "fluav": "flu_a_wastewater_ratio",
    "flubv": "flu_b_wastewater_ratio",
    "rsv": "rsv_wastewater_ratio",
}
#: New admissions (NHSN), by week start.
_NHSN_TABLE = "NHSN"
_NHSN: dict[str, str] = {
    "NEW_COVID_ADMITS": "covid_hosp_admission_count",
    "NEW_FLU_ADMITS": "flu_hosp_admission_count",
    "NEW_RSV_ADMITS": "rsv_hosp_admission_count",
}

#: The measure holding the last ED week start the dashboard shows. The ED tables carry the week
#: in progress at refresh time (a partial count) and placeholder rows to the season's end.
_ED_END = ("SyS All", "End Date")
_ED_END_PART = "_ed_end_date"


#: The 2022/23 and 2023/24 seasons, from the county's previous-season report (retired, last refreshed
#: 2025-04-18, still answering). Its table `SyS` holds one column per pathogen and season, keyed by MMWR week,
#: weeks 40 to 17 only. The `querydata` response for every column of that table is kept in this folder byte
#: for byte as fetched on 2026-12-14 and read on every run, so a scheduled pull makes no extra request
#: (README, "The 2022/23 and 2023/24 seasons").
PRIOR_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiOTc5MjU0ZTQtZDYwZi00ODE2LWFjMzMtMDkxZmQ5MTNhM2IyIiwidCI6"
    "IjJiMDc3NDMxLWEzYjAtNGIxYy1iYjc3LWY2NmExMTMyZGFhMiJ9"
)
PRIOR_FILE = Path(__file__).with_name("sys-2022-23_to_2024-25.json")
_PRIOR_PART = "_prior_seasons"
#: Column prefix -> measure; the same measures as the current `SyS COVID`/`Flu`/`RSV` tables give.
_PRIOR_MEASURES: dict[str, str] = {
    "COVID": "covid_ed_visits_pct",
    "Flu": "flu_ed_visits_pct",
    "RSV": "rsv_ed_visits_pct",
}
#: Season label -> the year its week 40 falls in. 22/23 and 23/24 are loaded; 24/25 is only compared with
#: the current model, which wins for it.
_PRIOR_LOADED = {"22/23": 2022, "23/24": 2023}
_PRIOR_CHECKED = ("24/25", 2024)
_PRIOR_WEEKS = [*range(40, 53), *range(1, 18)]
_PRIOR_COLUMNS = {
    "Month", "Week", "Start Date", "Respiratory Diseases", "Order",
    *(f"{p} {s}" for p in _PRIOR_MEASURES for s in [*_PRIOR_LOADED, _PRIOR_CHECKED[0]]),
}  # fmt: skip
#: How far the frozen 24/25 column may sit from the current model's rows for the same week (percentage
#: points). Both come from the same ESSENCE query; the frozen copy is rounded to two decimals and two
#: years older. On 2026-12-14 all 84 weeks agreed, the largest difference 0.044 (flu, week ending 2025-02-08:
#: 8.83 against 8.786).
_PRIOR_TOLERANCE = 0.1


def prior_seasons(table: pl.DataFrame) -> pl.DataFrame:
    """The frozen `SyS` table as long rows (`season`, `reference_time`, `measure`, `value`), every season.

    Week `w` of season `yy/yy+1` is MMWR week `w` of the first year for weeks 40 to 52 and of the second for
    weeks 1 to 17; `reference_time` is the Saturday ending it. Fails if the table's shape is not the one this
    was written for, or if its 24/25 `Start Date` (the only dates it carries) disagrees with that calendar.
    """
    name = f"ca/sacramento_respiratory: {PRIOR_FILE.name}"
    if set(table.columns) != _PRIOR_COLUMNS:
        raise RuntimeError(
            f"{name}: columns changed: unexpected {sorted(set(table.columns) - _PRIOR_COLUMNS)}, "
            f"missing {sorted(_PRIOR_COLUMNS - set(table.columns))}"
        )
    weeks = table["Week"].cast(pl.Int32, strict=False).to_list()
    if None in weeks or sorted(weeks) != sorted(_PRIOR_WEEKS):
        raise RuntimeError(f"{name}: expected one row for each of MMWR weeks {_PRIOR_WEEKS}, got {weeks}")
    rows = []
    for row in table.iter_rows(named=True):
        week = int(row["Week"])
        checked, checked_year = _PRIOR_CHECKED
        end = epiweek_ending(checked_year + (week < 40), week)
        start = date(1970, 1, 1) + timedelta(milliseconds=int(row["Start Date"]))
        if start + timedelta(days=6) != end:
            raise RuntimeError(f"{name}: week {week} of {checked} starts {start}, but MMWR says it ends {end}")
        for season, first_year in [*_PRIOR_LOADED.items(), _PRIOR_CHECKED]:
            end = epiweek_ending(first_year + (week < 40), week)
            for prefix, measure in _PRIOR_MEASURES.items():
                text = row[f"{prefix} {season}"]
                value = None if text is None else float(text)
                if value is not None and not 0 <= value <= 100:
                    raise RuntimeError(f"{name}: {prefix} {season} week {week} is {value}, not a percentage")
                if value is None and season in _PRIOR_LOADED:
                    raise RuntimeError(f"{name}: {prefix} {season} week {week} is empty")
                rows.append((season, end, measure, value))
    schema = {"season": pl.String, "reference_time": pl.Date, "measure": pl.String, "value": pl.Float64}
    out = pl.DataFrame(rows, schema=schema, orient="row")
    # 52-week years only: each season must be 30 consecutive Saturdays (a week 53 would leave a gap).
    for season in [*_PRIOR_LOADED, _PRIOR_CHECKED[0]]:
        days = out.filter(pl.col("season") == season)["reference_time"].unique().sort().diff().drop_nulls()
        if set(days.dt.total_days()) != {7}:
            raise RuntimeError(f"{name}: the weeks of {season} are not consecutive")
    return out


def check_prior_seasons(prior: pl.DataFrame, current: pl.DataFrame) -> None:
    """Fail unless the frozen 24/25 column lands on the current model's rows: same weeks, same values.

    `current` holds the current all-ages rows (`reference_time`, `measure`, `value`). This is what shows the
    week-number dating and the units of the older seasons match the current rows.
    """
    season = _PRIOR_CHECKED[0]
    frozen = prior.filter((pl.col("season") == season) & pl.col("value").is_not_null())
    both = frozen.join(current, on=["reference_time", "measure"], how="left", suffix="_current")
    missing = both.filter(pl.col("value_current").is_null())
    if missing.height:
        raise RuntimeError(
            f"ca/sacramento_respiratory: the current model has no rows for {missing.height} of the frozen {season} "
            f"weeks (first {missing['reference_time'].min()}); it may have dropped that season or changed its "
            f"dates. Check the dating before loading the older seasons again (README)."
        )
    worst = both.select((pl.col("value") - pl.col("value_current")).abs().max()).item()
    if worst > _PRIOR_TOLERANCE:
        raise RuntimeError(
            f"ca/sacramento_respiratory: the frozen {season} column differs from the current model by up to "
            f"{worst:.3f} points (allowed {_PRIOR_TOLERANCE}); the older seasons may no longer be comparable"
        )


def _fetch_measure(url: str, table: str, measure: str, *, timeout: int = 120) -> bytes:
    """Raw `querydata` response for one model measure, unfiltered."""
    api, key, model_id = _report(url, timeout)
    command = {
        "Query": {
            "Version": 2,
            "From": [{"Name": "t", "Entity": table, "Type": 0}],
            "Select": [
                {
                    "Measure": {"Expression": {"SourceRef": {"Source": "t"}}, "Property": measure},
                    "Name": f"{table}.{measure}",
                }
            ],
        },
        "Binding": {"Primary": {"Groupings": [{"Projections": [0]}]}, "Version": 1},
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
        raise RuntimeError(f"Power BI query for measure {table}.{measure} returned no data: {response.content[:300]!r}")
    return response.content


def _unknown(name: str, values: pl.Series, known: dict) -> None:
    if unknown := set(values.drop_nulls().unique()) - set(known):
        raise RuntimeError(f"ca/sacramento_respiratory: {name} has values this pipeline does not know: {unknown}")


@dataclass
class CaSacramentoRespiratoryPipeline(Pipeline):
    state: str = "ca"
    source: str = "sacramento_respiratory"
    schedule: str | None = "daily"
    update_weekday: int | None = 4  # Fridays (README)
    output_name: str = "ed_visits"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Respiratory Virus Diseases dashboard": (
            "https://dhs.saccounty.gov/us/en/public-health/performance-and-insights/results-and-data/respiratory-virus-diseases-dashboard.html"
        ),
        "Report (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        parts = fetch_tables(_REPORT_URL, sorted([*_SYS, *_SYS_AGE, _WW_TABLE, _NHSN_TABLE]))
        parts[_ED_END_PART] = _fetch_measure(_REPORT_URL, *_ED_END)
        return RawArtifact(parts=parts)

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        """The fetched tables, plus the frozen previous-season table (read from this folder, not downloaded)."""
        frames = {
            name: decode_table(raw.parts[name]) for name in [*_SYS, *_SYS_AGE, _WW_TABLE, _NHSN_TABLE, _ED_END_PART]
        }
        frames[_PRIOR_PART] = decode_table(PRIOR_FILE.read_bytes())
        return frames

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = {
            "state": self.state,
            "source": self.source,
            "report_time": as_of or date.today(),
            "time_type": "week",
        }
        county = {"geo": pl.lit(_COUNTY_FIPS), "geo_level": "county"}
        ed_end = frames[_ED_END_PART].select(epoch_ms_to_date_expr(_ED_END[1])).item()
        if ed_end is None:
            raise RuntimeError(f"{self.pipeline_id}: the model's {_ED_END} measure is empty")

        def ed_weeks(df: pl.DataFrame) -> pl.DataFrame:
            """Weeks the dashboard shows, with a start date column `start`."""
            return df.with_columns(epoch_ms_to_date_expr(_DATE).alias("start")).filter(pl.col("start") <= ed_end)

        def numbers(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
            # Placeholder weeks hold NaN; read it as missing.
            return df.with_columns(pl.col(c).cast(pl.Float64, strict=False).fill_nan(None) for c in columns)

        end = week_ending_expr("start", reported="start")
        parts = []

        def visits(table: str, df: pl.DataFrame, pathogen: str, ed_only: bool) -> str:
            """The measure stem, after checking the ESSENCE query still filters as expected."""
            flags = set(df["timeSeriesData.details"].drop_nulls().str.contains(_ED_ONLY, literal=True))
            if flags != {ed_only}:
                raise RuntimeError(f"{self.pipeline_id}: {table} ESSENCE queries changed: {_ED_ONLY} in {flags}")
            return f"{pathogen}_{'ed_visits' if ed_only else 'visits'}"

        # --- ED (or all) visits, all ages: percent of all visits.
        for table, (pathogen, ed_only) in _SYS.items():
            stem = visits(table, frames[table], pathogen, ed_only)
            df = numbers(ed_weeks(frames[table]), ["timeSeriesData.count"])
            parts.append(
                melt_to_canonical(
                    df, measures={"timeSeriesData.count": f"{stem}_pct"}, reference_time=end, **county, **common
                )
            )

        # --- 2022/23 and 2023/24, all ages, from the retired report, once its 24/25 column matches the rows above.
        current = pl.concat(parts).select("reference_time", "measure", "value")
        prior = prior_seasons(frames[_PRIOR_PART])
        check_prior_seasons(prior, current)
        older = prior.filter(pl.col("season").is_in(list(_PRIOR_LOADED)))
        # The current model wins wherever it holds a week (today it starts 2024-10-05, after these seasons).
        older = older.join(current, on=["reference_time", "measure"], how="anti")
        parts.append(
            long_to_canonical(
                older, measure="measure", value="value", reference_time="reference_time", **county, **common
            )
        )

        # --- By age: percent, visits for the pathogen, and (ED-only queries) all ED visits in the age group.
        for table, (pathogen, ed_only) in _SYS_AGE.items():
            df = frames[table]
            stem = visits(table, df, pathogen, ed_only)
            _unknown(f"{table} age groups", df["timeSeriesData.lineLabel"], _AGES)
            df = numbers(ed_weeks(df), ["timeSeriesData.count", "timeSeriesData.dataCount", "timeSeriesData.allCount"])
            df = df.with_columns(pl.col("timeSeriesData.lineLabel").replace_strict(_AGES).alias("age")).filter(
                pl.col("age").is_not_null()
            )
            measures = {"timeSeriesData.count": f"{stem}_pct", "timeSeriesData.dataCount": f"{stem}_count"}
            if ed_only:
                measures["timeSeriesData.allCount"] = "ed_visit_count"
            parts.append(
                melt_to_canonical(
                    df, measures=measures, reference_time=end, stratum=stratum_expr(age="age"), **county, **common
                )
            )

        # --- Wastewater: normalized x 1e6 upstream; loaded as the plain ratio, as other sources are.
        ww = frames[_WW_TABLE]
        _unknown(_WW_TABLE, ww["pcr_target"], _WW)
        ww = numbers(ww.with_columns(epoch_ms_to_date_expr("Date").alias("start")), ["TrimmedAverage"])
        parts.append(
            long_to_canonical(
                ww.with_columns(pl.col("TrimmedAverage") / 1e6).filter(pl.col("TrimmedAverage").is_not_null()),
                measure=pl.col("pcr_target").replace_strict(_WW),
                value="TrimmedAverage",
                reference_time=end,
                geo=pl.lit(_WW_SITE),
                geo_level="wastewater_site",
                **common,
            )
        )

        # --- Hospital admissions (NHSN).
        nhsn = numbers(
            frames[_NHSN_TABLE].with_columns(epoch_ms_to_date_expr("WEEK_START").alias("start")), list(_NHSN)
        )
        parts.append(melt_to_canonical(nhsn, measures=_NHSN, reference_time=end, **county, **common))

        # Exact repeats go first: `ed_visit_count` comes from two age tables, and must agree.
        out = finalize_canonical(drop_in_progress_weeks(pl.concat(parts), name=self.pipeline_id))
        return finalize_canonical(drop_key_conflicts(out, name=self.pipeline_id))


pipeline = CaSacramentoRespiratoryPipeline()
