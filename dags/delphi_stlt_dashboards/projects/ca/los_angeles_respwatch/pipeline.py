"""Los Angeles County (CA) — RESPWatch respiratory surveillance (Power BI).

Page: http://publichealth.lacounty.gov/acd/respwatch/
Whole tables of the data models behind six of the page's Power BI reports are
queried over plain HTTP (`fiftystate.common.powerbi_http`, no browser).
Tables, measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import ClassVar

import polars as pl

from fiftystate.common.pipeline import Pipeline
from fiftystate.common.powerbi_http import decode_table, fetch_tables
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_in_progress_weeks,
    drop_key_conflicts,
    epiweek_ending_expr,
    epoch_ms_to_date_expr,
    finalize_canonical,
    long_to_canonical,
    melt_to_canonical,
    month_ending_expr,
    parse_date_expr,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.ca.los_angeles_respwatch")

_VIEW = "https://app.powerbigov.us/view?r="
_TENANT = "IiwidCI6IjA3NTk3MjQ4LWVhMzgtNDUxYi04YWJlLWE2MzhlZGRiYWM4MSJ9"

#: The reports embedded on the RESPWatch page that this pipeline reads, by the page's section.
_REPORTS: dict[str, str] = {
    "viruses": f"{_VIEW}eyJrIjoiNGEwMjI3YjEtZDc2ZS00NTIxLWJhZTItMmFiMmY3MzhhZGRi{_TENANT}",
    "wastewater": f"{_VIEW}eyJrIjoiNTM4MTBjMGItYWIwYy00ZGM4LTgyYWMtZjI4N2ZlZmVjYTZm{_TENANT}",
    "emergency": f"{_VIEW}eyJrIjoiNjk5ODcxYjUtODlkMS00MDBhLTk3MjQtMzc1MjE2Y2JhOTY5{_TENANT}",
    "hospitalizations": f"{_VIEW}eyJrIjoiNzVjNzFkOGEtOTE2NC00YWZmLTlhOTEtMjAyNjcxZWZlYTkz{_TENANT}",
    "mortality": f"{_VIEW}eyJrIjoiNzVlOTUxZTUtNjgzMS00ZjVjLTg1ZmItMWRkOTc5MDkyMjg2{_TENANT}",
    "misc": f"{_VIEW}eyJrIjoiMWRiNTdjNDAtNzVmNi00MDRjLWFlMDktZTBmN2Y5YTAzZjZk{_TENANT}",
}

#: Frame name -> (report, table of that report's model). The reports' models share many tables, in
#: versions of different ages; each frame is read from the report whose page shows it.
_TABLES: dict[str, tuple[str, str]] = {
    "lab_tests": ("viruses", "Summary (2)"),
    "lab_positivity_history": ("viruses", "Past seasons"),
    "lab_positivity_by_season": ("viruses", "Figure 2 Historic influenza (2)"),
    "wastewater": ("wastewater", "Table 1 (Master)"),
    "wastewater_history": ("wastewater", "Past Seasons (2)"),
    "ed_visits": ("emergency", "Season V2"),
    "hosp_census": ("hospitalizations", "Total Hosp (3)"),
    "hosp_admissions": ("hospitalizations", "New Hosp (3)"),
    "deaths": ("mortality", "Death Counts"),
    "pic_deaths": ("mortality", "PIC"),
    "pic_mortality": ("mortality", "PIC Thresholds"),
    "misc": ("misc", "MIS-C"),
}

_COUNTY_FIPS = "06037"

_CENSUS_MEASURES: dict[str, str] = {
    "Total COVID-19 Hospitalizations": "covid_hosp_patient_count",
    " Total COVID-19 positive patients in ICU": "covid_icu_patient_count",
    "Total Number Hospitalized with Confirmed Influenza": "flu_hosp_patient_count",
    "Total Influenza positive patients in ICU": "flu_icu_patient_count",
    "Total Number Hospitalized with RSV": "rsv_hosp_patient_count",
    "Total RSV positive patients in ICU": "rsv_icu_patient_count",
}

_DEATH_MEASURES: dict[str, str] = {"Influenza": "flu_death_count", "COVID": "covid_death_count", "RSV": "rsv_death_count"}

#: Death-certificate counts behind the PIC percentage. Not the same counts as `_DEATH_MEASURES`.
_PIC_MEASURES: dict[str, str] = {
    "Influenza": "pic_flu_death_count",
    "Pneumonia": "pic_pneumonia_death_count",
    "COVID-19": "pic_covid_death_count",
    "Total Deaths": "all_cause_death_count",
}

#: Laboratory table: virus -> (positive tests column, total tests column, positivity column).
_LAB_VIRUSES: dict[str, tuple[str, str, str]] = {
    "flu": ("TOTAL Flu Positive Tests", "TOTAL FLU TESTS ", "TOTAL FLU % POSITIVITY"),
    "rsv": ("RSV POSITIVE TESTS", "RSV TOTAL TESTS", "RSV % POSITIVITY"),
    "covid": ("SARS-CoV-2 POSITIVE TESTS", "SARS-CoV-2 TOTAL TESTS", "SARS-CoV-2 % POSITIVITY"),
    "rhino_enterovirus": ("Rhino/Entero POSITIVE TESTS", "Rhino/Entero TOTAL TESTS", "Rhino/Entero % POSITIVITY"),
    "parainfluenza": ("Paraflu POSITIVE TESTS", "Paraflu TOTAL TESTS", "Paraflu % POSITIVITY"),
    "hmpv": ("Human Meta POSITIVE TESTS", "Human Meta TOTAL TESTS", "Human Meta % POSITIVITY"),
    "adenovirus": ("Adeno POSITIVE TESTS", "Adeno TOTAL TESTS", "Adeno % POSITIVITY"),
    "seasonal_coronavirus": ("Endemic Corona POSITIVE TESTS", "Endemic Corona TOTAL TESTS", "Endemic Corona % POSITIVTY"),
}
_LAB_FLU_TYPES: dict[str, str] = {"TOTAL FLU A TESTS": "flu_a_positive_test_count", "TOTAL FLU B TESTS": "flu_b_positive_test_count"}
#: Count columns of the laboratory table: every virus's positive and total tests, and flu A and B positives.
_LAB_COUNT_COLUMNS: list[str] = [c for positive, total, _ in _LAB_VIRUSES.values() for c in (positive, total)] + list(_LAB_FLU_TYPES)

#: The 2023-24 season's laboratory counts. `Summary (2)` holds only the current season, but the viruses
#: model still holds an older table, `Summary`, with the same columns for 2023-09-09 to 2024-09-28. It is
#: a leftover the county may delete at any time, so it is kept in this folder byte for byte as fetched on
#: 2026-12-14 (README) and read on every run, not downloaded.
LAB_2023_24_FILE = Path(__file__).with_name("viruses-summary-2023-09-09_2024-09-28.json")
_LAB_2023_24_WEEKS = (date(2023, 9, 9), date(2024, 9, 28), 56)
#: Its first four weeks (MMWR 36 to 39 of 2023, the tail of the 2022-23 season) disagree with the
#: positivity published from `Past seasons` and from the season-comparison table, so only the weeks from
#: the 2023-24 season's first week are loaded. Those match the published positivity exactly.
LAB_2023_24_FROM = date(2023, 10, 7)
#: Largest difference, in percentage points, allowed between positivity computed from the 2023-24
#: counts and the positivity series published for the same weeks.
_LAB_2023_24_TOLERANCE = 0.01

#: Positivity history table: column -> virus.
_LAB_HISTORY: dict[str, str] = {
    "Flu": "flu",
    "RSV": "rsv",
    "SARS-CoV-2": "covid",
    "Rhino": "rhino_enterovirus",
    "Paraflu": "parainfluenza",
    "HPMV": "hmpv",
    "Adeno": "adenovirus",
    "Corona": "seasonal_coronavirus",
}

#: Names the tables use for a virus, in column prefixes and in the ED table's `Disease` column.
_PATHOGENS: dict[str, str] = {
    "Covid": "covid",
    "COVID": "covid",
    "COVID-19": "covid",
    "Flu": "flu",
    "Influenza": "flu",
    "Influenza A": "flu_a",
    "Influenza B": "flu_b",
    "RSV": "rsv",
    "ILI": "ili",
}

_SEASON_RE = r"(\d{4})-\d{2,4}$"


def lab_tests_2023_24(content: bytes) -> pl.DataFrame:
    """The frozen `Summary` table's weeks from `LAB_2023_24_FROM`, after checking it is the table expected."""
    frame = decode_table(content)
    missing = [c for c in ["End Date", *_LAB_COUNT_COLUMNS] if c not in frame.columns]
    if missing:
        raise RuntimeError(f"{LAB_2023_24_FILE.name} lacks columns {missing}; it has {frame.columns}")
    frame = _numbers(frame, _LAB_COUNT_COLUMNS).with_columns(epoch_ms_to_date_expr("End Date").alias("end"))
    first, last, weeks = _LAB_2023_24_WEEKS
    shape = (frame["end"].min(), frame["end"].max(), frame.height, frame["end"].n_unique())
    if shape != (first, last, weeks, weeks) or frame["end"].dt.weekday().unique().to_list() != [6]:
        raise RuntimeError(f"{LAB_2023_24_FILE.name}: expected {weeks} Saturdays {first} to {last}, got (first, last, rows, distinct) {shape}")
    if frame.select(pl.col(_LAB_COUNT_COLUMNS).is_null().any()).row(0) != (False,) * len(_LAB_COUNT_COLUMNS):
        raise RuntimeError(f"{LAB_2023_24_FILE.name} has blank or non-numeric counts")
    return frame.filter(pl.col("end") >= LAB_2023_24_FROM).drop("end")


def _numbers(df: pl.DataFrame, columns: list[str]) -> pl.DataFrame:
    return df.with_columns(pl.col(columns).cast(pl.Float64, strict=False))


def _season_year(week: str = "week") -> pl.Expr:
    """Calendar year of an MMWR week within a season that starts in week 40 of `season_start`."""
    return (pl.col("season_start") + (pl.col(week) < 40).cast(pl.Int32)).alias("year")


def _by_season(wide: pl.DataFrame, week: str) -> pl.DataFrame:
    """Unpivot a table with one row per MMWR week and one column per virus and season ("Covid 2025-2026").

    Returns `pathogen`, `year`, `week`, `value`. A new season adds columns, which are picked up by name.
    """
    columns = [c for c in wide.columns if c.rsplit(" ", 1)[0] in _PATHOGENS and " " in c]
    return (
        _numbers(wide, columns)
        .unpivot(index=week, on=columns, variable_name="series", value_name="value")
        .filter(pl.col("value").is_not_null())
        .with_columns(
            pl.col(week).cast(pl.Int32).alias("week"),
            pl.col("series").str.replace(r" \d{4}-\d{2,4}$", "").replace_strict(_PATHOGENS).alias("pathogen"),
            pl.col("series").str.extract(_SEASON_RE).cast(pl.Int32).alias("season_start"),
        )
        .with_columns(_season_year())
    )


def _check_lab_2023_24(lab: pl.DataFrame, positivity: pl.DataFrame) -> None:
    """Fail if flu, RSV or SARS-CoV-2 positivity computed from the 2023-24 counts differs from the published series."""
    for virus in ("flu", "rsv", "covid"):
        positive, total, _ = _LAB_VIRUSES[virus]
        computed = lab.select(
            epoch_ms_to_date_expr("End Date").alias("reference_time"), (pl.col(positive) / pl.col(total) * 100).alias("computed")
        )
        published = positivity.filter(pl.col("measure") == f"{virus}_test_positivity_pct").select("reference_time", "value")
        joined = computed.join(published, on="reference_time", how="left")
        bad = joined.filter(pl.col("value").is_null() | ((pl.col("computed") - pl.col("value")).abs() > _LAB_2023_24_TOLERANCE))
        if bad.height:
            raise RuntimeError(f"2023-24 {virus} counts disagree with the published positivity:\n{bad}")


@dataclass
class CaLosAngelesRespwatchPipeline(Pipeline):
    state: str = "ca"
    source: str = "los_angeles_respwatch"
    schedule: str | None = "daily"
    output_name: str = "hosp_census"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "RESPWatch": "http://publichealth.lacounty.gov/acd/respwatch/",
        **{f"{name} report (Power BI)": url for name, url in _REPORTS.items()},
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        parts: dict[str, bytes] = {}
        for report, url in _REPORTS.items():
            tables = [table for owner, table in _TABLES.values() if owner == report]
            parts.update({f"{report}.{name}": body for name, body in fetch_tables(url, tables).items()})
        return RawArtifact(parts=parts)

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        """The pulled tables, plus the frozen 2023-24 laboratory counts (read from this folder, not downloaded)."""
        frames = {name: decode_table(raw.parts[f"{report}.{table}"]) for name, (report, table) in _TABLES.items()}
        return frames | {"lab_tests_2023_24": lab_tests_2023_24(LAB_2023_24_FILE.read_bytes())}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(
            state=self.state,
            source=self.source,
            report_time=as_of or date.today(),
            geo=pl.lit(_COUNTY_FIPS),
            geo_level="county",
        )
        parts: list[pl.DataFrame] = []

        def week_ending(column: str) -> pl.Expr:
            return week_ending_expr(epoch_ms_to_date_expr(column), reported="end")

        # --- Laboratory tests. The current season's table lists every week of the season; weeks
        # not reported yet have no flu test total.
        lab = frames["lab_tests"]
        lab_columns = [c for columns in _LAB_VIRUSES.values() for c in columns] + list(_LAB_FLU_TYPES)
        lab = _numbers(lab, lab_columns).filter(pl.col("TOTAL FLU TESTS ") > 0)
        lab = lab.with_columns([pl.col(pct) * 100 for _, _, pct in _LAB_VIRUSES.values()])
        lab_measures = dict(_LAB_FLU_TYPES)
        for virus, (positive, total, pct) in _LAB_VIRUSES.items():
            lab_measures |= {positive: f"{virus}_positive_test_count", total: f"{virus}_test_count", pct: f"{virus}_test_positivity_pct"}
        parts.append(melt_to_canonical(lab, measures=lab_measures, reference_time=week_ending("End Date"), **common))
        first_current = lab.select(epoch_ms_to_date_expr("End Date").min()).item()

        # The 2023-24 season's counts, from the frozen copy of `Summary`. Counts only: that season's
        # positivity comes from the tables below, and this table must agree with it (checked at the end).
        # `Summary (2)` wins any overlap; `first_current` is still taken from it alone.
        lab_2023_24 = frames["lab_tests_2023_24"]
        if first_current is not None:
            lab_2023_24 = lab_2023_24.filter(epoch_ms_to_date_expr("End Date") < first_current)
        count_measures = {column: measure for column, measure in lab_measures.items() if column in _LAB_COUNT_COLUMNS}
        parts.append(melt_to_canonical(lab_2023_24, measures=count_measures, reference_time=week_ending("End Date"), **common))

        # Earlier seasons: positivity only. Weeks the current table covers are left to it.
        history = _numbers(frames["lab_positivity_history"], list(_LAB_HISTORY)).with_columns(
            pl.col(list(_LAB_HISTORY)) * 100, epoch_ms_to_date_expr("End").alias("end")
        )
        history = history.filter(pl.col("end") < first_current)
        parts.append(
            melt_to_canonical(
                history,
                measures={column: f"{virus}_test_positivity_pct" for column, virus in _LAB_HISTORY.items()},
                reference_time=week_ending_expr("end", reported="end"),
                **common,
            )
        )

        # The seasons between that table's end and this season exist only in the season-comparison
        # table (flu, RSV and SARS-CoV-2).
        last_history = history.select(pl.col("end").max()).item()
        between = _by_season(frames["lab_positivity_by_season"], "MMWR week").with_columns(
            epiweek_ending_expr("year", "week").alias("end"), (pl.col("value") * 100).alias("pct")
        )
        between = between.filter((pl.col("end") > last_history) & (pl.col("end") < first_current))
        parts.append(
            long_to_canonical(
                between,
                measure=pl.concat_str(pl.col("pathogen"), pl.lit("_test_positivity_pct")),
                value="pct",
                reference_time="end",
                **common,
            )
        )

        _check_lab_2023_24(lab_2023_24, pl.concat(parts[-2:]))

        # --- Wastewater: this season by week-ending date, earlier seasons by week and season.
        viruses = ["COVID-19", "RSV", "Influenza A", "Influenza B"]
        parts.append(
            melt_to_canonical(
                _numbers(frames["wastewater"], viruses),
                measures={v: f"{_PATHOGENS[v]}_wastewater_ratio" for v in viruses},
                reference_time=week_ending("Week ending date"),
                **common,
            )
        )
        parts.append(
            long_to_canonical(
                _by_season(frames["wastewater_history"], "Week"),
                measure=pl.concat_str(pl.col("pathogen"), pl.lit("_wastewater_ratio")),
                value="value",
                reference_time=epiweek_ending_expr("year", "week"),
                **common,
            )
        )

        # --- Emergency department: one row per MMWR week and condition, one column per season,
        # as a fraction of all ED visits.
        ed = frames["ed_visits"]
        seasons = [c for c in ed.columns if c[:4].isdigit()]
        ed_long = (
            _numbers(ed, seasons)
            .unpivot(index=["CDCWeek", "Disease"], on=seasons, variable_name="season", value_name="fraction")
            .filter(pl.col("fraction").is_not_null())
            .with_columns(
                pl.col("CDCWeek").cast(pl.Int32).alias("week"),
                pl.col("season").str.extract(_SEASON_RE).cast(pl.Int32).alias("season_start"),
                (pl.col("fraction") * 100).alias("pct"),
            )
            .with_columns(_season_year())
        )
        parts.append(
            long_to_canonical(
                ed_long,
                measure=pl.concat_str(pl.col("Disease").replace_strict(_PATHOGENS), pl.lit("_ed_visits_pct")),
                value="pct",
                reference_time=epiweek_ending_expr("year", "week"),
                **common,
            )
        )

        # --- Hospitalizations.
        parts.append(
            melt_to_canonical(
                _numbers(frames["hosp_census"], list(_CENSUS_MEASURES)).filter(pl.col("Week Ending").is_not_null()),
                measures=_CENSUS_MEASURES,
                reference_time=week_ending("Week Ending"),
                **common,
            )
        )
        parts.append(
            long_to_canonical(
                _by_season(frames["hosp_admissions"], "MMWR Week"),
                measure=pl.concat_str(pl.col("pathogen"), pl.lit("_hosp_admission_count")),
                value="value",
                reference_time=epiweek_ending_expr("year", "week"),
                **common,
            )
        )

        # --- Mortality.
        parts.append(
            melt_to_canonical(
                _numbers(frames["deaths"], list(_DEATH_MEASURES)),
                measures=_DEATH_MEASURES,
                reference_time=week_ending("Week Ending Date"),
                **common,
            )
        )
        parts.append(
            melt_to_canonical(
                _numbers(frames["pic_deaths"], list(_PIC_MEASURES)).filter(pl.col("Total Deaths").is_not_null()),
                measures=_PIC_MEASURES,
                reference_time=week_ending_expr(parse_date_expr("Week ending date", formats=("%m/%d/%Y",)), reported="end"),
                **common,
            )
        )
        parts.append(
            long_to_canonical(
                _numbers(frames["pic_mortality"], ["Observed PIC mortality"]),
                measure=pl.lit("pic_death_pct"),
                value="Observed PIC mortality",
                reference_time=week_ending("Week Ending Date"),
                **common,
            )
        )

        # --- MIS-C, by month.
        parts.append(
            long_to_canonical(
                _numbers(frames["misc"], ["Confirmed Cases"]),
                measure=pl.lit("misc_case_count"),
                value="Confirmed Cases",
                reference_time=month_ending_expr(epoch_ms_to_date_expr("Month")),
                time_type="month",
                **common,
            )
        )

        out = pl.concat(parts).filter(pl.col("value").is_not_null() & pl.col("reference_time").is_not_null())
        out = drop_key_conflicts(drop_in_progress_weeks(out, name=self.pipeline_id), name=self.pipeline_id)
        return finalize_canonical(out)


pipeline = CaLosAngelesRespwatchPipeline()
