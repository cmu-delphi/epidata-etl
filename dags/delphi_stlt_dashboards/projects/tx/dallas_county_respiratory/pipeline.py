"""Dallas County (TX) — respiratory virus surveillance dashboard (Power BI).

Page: https://www.dallascounty.org/departments/dchhs/data-reports/influenza-surveillance.php
Whole tables of the report's data model are queried over plain HTTP
(`fiftystate.common.powerbi_http`, no browser). Past seasons of regional RSV
and the 2023-24 season of flu positivity come from copies of two more model
tables kept beside this file (see `parse_history`), not from the live model.
Tables, measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import ClassVar

import polars as pl

from fiftystate.common.pipeline import Pipeline
from fiftystate.common.powerbi_http import decode_table, fetch_tables
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_in_progress_weeks,
    drop_key_conflicts,
    epiweek_ending,
    epoch_ms_to_date_expr,
    finalize_canonical,
    long_to_canonical,
    melt_to_canonical,
    parse_date_expr,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.tx.dallas_county_respiratory")

_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiZTk5NDBjNTAtODIyOC00YWQ1LTgzMTAtMjdhZGI0ODE5YzRlIiwidCI6"
    "IjUxYWRjZmFkLTcyZjEtNDc5Yy1iMjhmLTUyNDEyZTA0MDE0YiJ9"
)

#: Frame name -> table of the model (names as the county spells them).
_TABLES: dict[str, str] = {
    "ili_ed_daily": "Syndromic survillance",
    "flu_hospital_labs": "hospital1",
    "flu_positivity_history": "hospital_2",
    "nrevss": "NREVSS",
}

_COUNTY_FIPS = "48113"
#: NREVSS rows cover "North Texas hospitals participating in health surveillance programs", not the county.
_NREVSS_REGION = "Dallas-Fort Worth"

#: hospital1 column -> measure. Fractions (the `_pct` ones) are multiplied by 100.
_FLU_MEASURES: dict[str, str] = {
    "Total Tests": "flu_test_count",
    "Total Positives": "flu_positive_test_count",
    "% positive": "flu_test_positivity_pct",
    "Total # Type A": "flu_a_positive_test_count",
    "Total # Type B": "flu_b_positive_test_count",
    "Hospitalizations": "flu_hosp_admission_count",
    "ICU": "flu_icu_admission_count",
    "Pediatric Deaths": "flu_pediatric_death_count",
}

#: NREVSS column prefix -> pathogen.
_NREVSS_PATHOGENS: dict[str, str] = {
    "Influenza": "flu",
    "COVID": "covid",
    "RSV": "rsv",
    "AdenoVirus": "adenovirus",
    "HMPV": "hmpv",
    "ParaFlu": "parainfluenza",
    "Rhino/Entero": "rhino_enterovirus",
}
_NREVSS_COLUMNS: dict[str, str] = {
    "Tests Performed": "test_count",
    "Total Positives": "positive_test_count",
    "Percent Positive": "test_positivity_pct",
}


#: Completed past seasons, from two tables of the same model that are wide by season and keyed by CDC week
#: only: `RSV` (regional RSV positives and % positive, the same series as `NREVSS`'s RSV columns) and
#: `hospital2` (county flu % positive, the same series as `hospital_2`). Both were saved byte for byte on
#: 2026-12-14 (README, "Past seasons") and are read from this folder, never queried: the county rotates
#: these tables each season, and a canonical file is a full snapshot, so a season column that disappeared
#: upstream would otherwise be recorded as deleted.
RSV_HISTORY_FILE = Path(__file__).with_name("RSV_2026-12-14.json")
FLU_HISTORY_FILE = Path(__file__).with_name("hospital2_2026-12-14.json")

#: Season -> (`RSV` positives column, `RSV` % positive column), as the county spells them.
_RSV_HISTORY_COLUMNS: dict[str, tuple[str, str]] = {
    "2023-2024": ("RSV Positive  2023-2024", "% Positive 2023-2024"),
    "2024-2025": ("RSV Positive 2024-2025", "% Positive 2024-2025"),
    "2025-2026": ("RSV Positive  2025-2026", "% Positive 2025-2026"),
}
_RSV_TABLE_COLUMNS = {"CDC Week", "RSV Positive  2026-2027", "% Positive 2026-2027"} | {
    c for pair in _RSV_HISTORY_COLUMNS.values() for c in pair
}
#: `hospital2` seasons loaded; later ones are in `hospital_2`, which has dates.
_FLU_HISTORY_SEASONS = ("2023-2024",)
_FLU_TABLE_COLUMNS = {"Month", "CDC Week", "2023-2024", "2024-2025", "2025-2026", "2026-2027"}

#: A season's weeks as the county labels them: CDC week 38 to 52 (53 in 2025-26, see
#: `season_week_ending`), then 1 to 17. Nothing from May to mid-September.
_FALL_WEEKS = range(38, 54)
_SPRING_WEEKS = range(1, 18)
#: Seasons whose column has a week labelled 53.
_SEASONS_WITH_WEEK_53 = {"2025-2026"}


def season_week_ending(season: str, week: int, *, has_week_53: bool) -> date:
    """The Saturday ending CDC week `week` of season `season` ("2025-2026"), as the county labels weeks.

    Fall weeks (38 to 53) are MMWR weeks of the first year, spring weeks (1 to 17) of the second. MMWR 2025
    has 52 weeks, but the county labels the week ending 2026-01-03 (MMWR 2026 week 1) as week 53 and every
    later week of that season one less than its MMWR number: its own dated table `hospital_2` gives week 1
    as 2026-01-10 and week 17 as 2026-05-02. So in a season with a week-53 label whose first year has only
    52 MMWR weeks, spring weeks shift by one. (Were the first year to have a real MMWR week 53, the label
    would be that week and nothing would shift.)
    """
    first, second = (int(y) for y in season.split("-"))
    if second != first + 1:
        raise ValueError(f"not a season: {season!r}")
    week52 = epiweek_ending(first, 52)
    first_has_53 = epiweek_ending(first + 1, 1) != week52 + timedelta(weeks=1)
    if week in _FALL_WEEKS:
        if week == 53 and not has_week_53:
            raise ValueError(f"{season} has no week 53")
        return epiweek_ending(first, 38) + timedelta(weeks=week - 38)
    if week in _SPRING_WEEKS:
        shift = 1 if has_week_53 and not first_has_53 else 0
        return epiweek_ending(second, week + shift)
    raise ValueError(f"CDC week {week} is outside the September-to-April season")


def _season_series(df: pl.DataFrame, season: str, columns: dict[str, str], table: str) -> pl.DataFrame:
    """One season column (or a pair) of a wide-by-season table -> rows keyed by week-ending date.

    Fails unless the season is complete (every week 38 to 52 and 1 to 17 has a number, week 53 exactly in
    `_SEASONS_WITH_WEEK_53`) and the dates come out as consecutive Saturdays, none repeated or skipped.
    """
    has_53 = season in _SEASONS_WITH_WEEK_53
    expected = [w for w in _FALL_WEEKS if w != 53 or has_53] + list(_SPRING_WEEKS)
    numbers = df.select(
        pl.col("CDC Week").cast(pl.Int32, strict=False).alias("week"),
        *(pl.col(src).cast(pl.Float64, strict=False).alias(dst) for dst, src in columns.items()),
    )
    present = numbers.filter(pl.any_horizontal(pl.col(dst).is_not_null() for dst in columns))
    complete = numbers.filter(pl.all_horizontal(pl.col(dst).is_not_null() for dst in columns))
    if sorted(present["week"].to_list()) != sorted(expected) or complete.height != len(expected):
        raise RuntimeError(
            f"tx/dallas_county_respiratory: {table} {season} has weeks {sorted(present['week'].to_list())} "
            f"({complete.height} complete), expected {expected}"
        )
    out = (
        complete.with_columns(
            pl.Series("reference_time", [season_week_ending(season, w, has_week_53=has_53) for w in complete["week"]])
        )
        .sort("reference_time")
        .with_columns(pl.lit(season).alias("season"))
    )
    steps = out["reference_time"].diff().drop_nulls().unique().to_list()
    if steps != [timedelta(weeks=1)]:
        raise RuntimeError(f"tx/dallas_county_respiratory: {table} {season} weeks are not consecutive: {steps}")
    return out


def parse_history(rsv_body: bytes, flu_body: bytes) -> dict[str, pl.DataFrame]:
    """The kept copies of `RSV` and `hospital2` -> past seasons by week-ending date (fractions as fractions).

    `rsv_history`: season, week, reference_time, positives, fraction (2023-24 to 2025-26).
    `flu_positivity_2023_24`: season, week, reference_time, fraction.
    """
    rsv, flu = decode_table(rsv_body), decode_table(flu_body)
    for name, df, columns in (("RSV", rsv, _RSV_TABLE_COLUMNS), ("hospital2", flu, _FLU_TABLE_COLUMNS)):
        weeks = df["CDC Week"].cast(pl.Int32, strict=False)
        if set(df.columns) != columns or sorted(weeks.to_list()) != sorted([*_FALL_WEEKS, *_SPRING_WEEKS]):
            raise RuntimeError(
                f"tx/dallas_county_respiratory: kept {name} table changed shape: columns {df.columns}, "
                f"weeks {sorted(weeks.to_list())}"
            )
    return {
        "rsv_history": pl.concat(
            _season_series(rsv, season, {"positives": count, "fraction": pct}, "RSV")
            for season, (count, pct) in _RSV_HISTORY_COLUMNS.items()
        ),
        "flu_positivity_2023_24": pl.concat(
            _season_series(flu, season, {"fraction": season}, "hospital2") for season in _FLU_HISTORY_SEASONS
        ),
    }


def _numbers(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
    """Cast text columns to numbers (unparseable text becomes null)."""
    return df.with_columns(pl.col(columns).cast(pl.Float64, strict=False))


@dataclass
class TxDallasCountyRespiratoryPipeline(Pipeline):
    state: str = "tx"
    source: str = "dallas_county_respiratory"
    schedule: str | None = "daily"
    output_name: str = "ili_ed_daily"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Influenza surveillance": "https://www.dallascounty.org/departments/dchhs/data-reports/influenza-surveillance.php",
        "Report (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts=fetch_tables(_REPORT_URL, list(_TABLES.values())))

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        """The live tables, plus past seasons from the kept copies (read from this folder, not downloaded)."""
        frames = {name: decode_table(raw.parts[table]) for name, table in _TABLES.items()}
        # The model keeps an unnamed, empty spreadsheet column ("Column6").
        live = {
            name: df.drop([c for c in df.columns if c.startswith("Column") and df[c].null_count() == df.height])
            for name, df in frames.items()
        }
        return live | parse_history(RSV_HISTORY_FILE.read_bytes(), FLU_HISTORY_FILE.read_bytes())

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(state=self.state, source=self.source, report_time=as_of or date.today())
        county = dict(geo=pl.lit(_COUNTY_FIPS), geo_level="county")

        ed = long_to_canonical(
            _numbers(frames["ili_ed_daily"], ["Data"]).filter(pl.col("Data").is_not_null()),
            measure=pl.lit("ili_ed_visit_count"),
            value="Data",
            reference_time=epoch_ms_to_date_expr("Date"),
            time_type="day",
            **county,
            **common,
        )

        labs = _numbers(frames["flu_hospital_labs"], list(_FLU_MEASURES)).with_columns(pl.col("% positive") * 100)
        week = week_ending_expr(epoch_ms_to_date_expr("Week Ending"), reported="end")
        flu = melt_to_canonical(labs, measures=_FLU_MEASURES, reference_time=week, time_type="week", **county, **common)

        # Earlier seasons' positivity. The current season is in both tables with slightly different
        # values; the summary table (above) wins.
        history = (
            _numbers(frames["flu_positivity_history"], ["% Positive Test"])
            .with_columns(
                (pl.col("% Positive Test") * 100).alias("pct"),
                week_ending_expr(parse_date_expr("Week Ending Date", formats=("%m/%d/%Y",)), reported="end").alias("week"),
            )
            .filter(pl.col("pct").is_not_null() & pl.col("week").is_not_null())
            .join(labs.select(week.alias("week")), on="week", how="anti")
        )
        flu_history = long_to_canonical(
            history,
            measure=pl.lit("flu_test_positivity_pct"),
            value="pct",
            reference_time="week",
            time_type="week",
            **county,
            **common,
        )

        nrevss_measures = {
            f"{column_prefix} {column}": f"{pathogen}_{measure}"
            for column_prefix, pathogen in _NREVSS_PATHOGENS.items()
            for column, measure in _NREVSS_COLUMNS.items()
        }
        nrevss_frame = _numbers(frames["nrevss"], list(nrevss_measures)).with_columns(
            pl.col([c for c in nrevss_measures if c.endswith("Percent Positive")]) * 100
        )
        nrevss = melt_to_canonical(
            nrevss_frame,
            measures=nrevss_measures,
            reference_time=week_ending_expr(epoch_ms_to_date_expr("Week Ending"), reported="end"),
            time_type="week",
            geo=pl.lit(_NREVSS_REGION),
            geo_level="state_region",
            **common,
        )

        # Past seasons from the kept copies, under the names and geographies of the live rows they extend.
        # Dates are derived from CDC week numbers. A live row for the same measure, place and week wins.
        rsv_past = melt_to_canonical(
            frames["rsv_history"].with_columns(pl.col("fraction") * 100),
            measures={"positives": "rsv_positive_test_count", "fraction": "rsv_test_positivity_pct"},
            reference_time="reference_time",
            time_type="week",
            geo=pl.lit(_NREVSS_REGION),
            geo_level="state_region",
            **common,
        )
        flu_past = long_to_canonical(
            frames["flu_positivity_2023_24"].with_columns(pl.col("fraction") * 100),
            measure=pl.lit("flu_test_positivity_pct"),
            value="fraction",
            reference_time="reference_time",
            time_type="week",
            **county,
            **common,
        )
        live = pl.concat([ed, flu, flu_history, nrevss]).filter(pl.col("value").is_not_null())
        key = ["measure", "geo", "geo_level", "reference_time"]
        past = pl.concat([rsv_past, flu_past]).join(live.select(key), on=key, how="anti")
        out = pl.concat([live, past]).filter(pl.col("value").is_not_null())
        out = drop_key_conflicts(drop_in_progress_weeks(out, name=self.pipeline_id), name=self.pipeline_id)
        return finalize_canonical(out)


pipeline = TxDallasCountyRespiratoryPipeline()
