"""San Antonio Metropolitan Health District (TX) — respiratory illnesses dashboard (Power BI).

Page: https://www.sa.gov/Directory/Departments/SAMHD/Reports-Statistics/Health-Data-Statistics
The figures are for Bexar County. Whole tables of the report's data model are queried over plain HTTP
(`fiftystate.common.powerbi_http`, no browser).
Tables, measures and quirks: README.md next to this file.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from typing import ClassVar

import polars as pl

from fiftystate.common.pipeline import Pipeline
from fiftystate.common.powerbi_http import decode_table, fetch_tables
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import (
    drop_in_progress_weeks,
    drop_key_conflicts,
    epoch_ms_to_date_expr,
    finalize_canonical,
    long_to_canonical,
    melt_to_canonical,
    week_ending_expr,
)

logger = logging.getLogger("fiftystate.tx.san_antonio_respiratory")

_PAGE_URL = "https://www.sa.gov/Directory/Departments/SAMHD/Reports-Statistics/Health-Data-Statistics"
_REPORT_URL = (
    "https://app.powerbigov.us/view?r=eyJrIjoiNmYxMTU3YzItNjBmNS00NzE0LWIwMWMtNGI5YzQyOWRkZjFlIiwidCI6"
    "IjFhYjAyMTRmLWFjNGEtNDQwNy1hN2M2LTJlZjFlYjc2ZGFjNSJ9"
)

#: The report's notes describe every local series as Bexar County, not the city.
_COUNTY_FIPS = "48029"

#: Long tables, one row per week and series. Frame -> (model table, week column, series column or None,
#: value column, series value -> measure). Every value is a fraction and is multiplied by 100.
_FRACTION_TABLES: dict[str, tuple[str, str, str | None, str, dict[str, str]]] = {
    "ed_visits": (
        "ESSENCE",
        "endofweek",
        "Disease",
        "Percentages",
        {"COVID-19": "covid_ed_visits_pct", "Flu": "flu_ed_visits_pct", "RSV": "rsv_ed_visits_pct"},
    ),
    "hospital_labs": (
        "Hospital Data (2)",
        "Week_Ending",
        "Disease",
        "Percentages",
        {"COVID-19": "covid_test_positivity_pct", "Flu": "flu_test_positivity_pct", "RSV": "rsv_test_positivity_pct"},
    ),
    "ili": ("ILINet", "Week_Ending", None, "Percentages", {"": "ili_visits_pct"}),
}

#: `Hospital Data`.`Hospital Lab` -> measure (positive tests at hospital laboratories, current season).
_FLU_TYPES: dict[str, str] = {
    "Flu A (not subtyped)": "flu_a_unsubtyped_positive_test_count",
    "Flu A H1N1": "flu_a_h1n1_positive_test_count",
    "Flu A H3N2": "flu_a_h3n2_positive_test_count",
    "Flu B": "flu_b_positive_test_count",
}

#: `Sentinel` column -> measure. A different set of providers than the hospital laboratories, hence
#: `sentinel` in the names. The percentage is a fraction and is multiplied by 100.
_SENTINEL: dict[str, str] = {
    "total_a": "flu_a_sentinel_positive_test_count",
    "total_b": "flu_b_sentinel_positive_test_count",
    "percent_positive": "flu_sentinel_test_positivity_pct",
}

_TABLES: dict[str, str] = {
    **{name: spec[0] for name, spec in _FRACTION_TABLES.items()},
    "flu_types": "Hospital Data",
    "sentinel": "Sentinel",
    "texas_ili": "Texas ILI",
}


def latest_upload(df: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    """Keep, for each key, the row the department uploaded last.

    The tables are appended to at each weekly upload and a corrected week is uploaded again without
    removing the first attempt, so a week can be there two or three times. `upload_time` is epoch
    milliseconds in most tables and ISO text in `Texas ILI`.
    """
    uploaded = pl.coalesce(
        pl.col("upload_time").cast(pl.Float64, strict=False),
        pl.col("upload_time").str.to_datetime(strict=False, time_unit="ms").dt.epoch("ms").cast(pl.Float64),
    )
    if df.filter(uploaded.is_null()).height:
        raise RuntimeError(f"upload_time is not readable in {df.filter(uploaded.is_null()).height} row(s)")
    return (
        df.with_columns(uploaded.alias("_uploaded"))
        .sort("_uploaded")
        .unique(subset=keys, keep="last", maintain_order=True)
        .drop("_uploaded")
    )


def fraction_to_pct(df: pl.DataFrame, column: str, *, name: str) -> pl.DataFrame:
    """A 0-1 fraction column as a 0-100 percentage; raises on a value that is not a fraction."""
    out = df.with_columns(pl.col(column).cast(pl.Float64))
    bad = out.filter((pl.col(column) < 0) | (pl.col(column) > 1))
    if bad.height:
        raise RuntimeError(f"{name}: {column} is not a fraction between 0 and 1 in {bad.height} row(s): {bad.head(3).to_dicts()}")
    return out.with_columns(pl.col(column) * 100)


def _require_series(df: pl.DataFrame, column: str, known: dict[str, str], *, name: str) -> None:
    unknown = set(df[column].drop_nulls().unique()) - set(known)
    if unknown:
        raise RuntimeError(f"{name}: {column} has series this pipeline does not know: {sorted(unknown)}")


@dataclass
class TxSanAntonioRespiratoryPipeline(Pipeline):
    state: str = "tx"
    source: str = "san_antonio_respiratory"
    schedule: str | None = "daily"
    output_name: str = "ed_visits"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Health data and statistics": _PAGE_URL,
        "Report (Power BI)": _REPORT_URL,
    }

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts=fetch_tables(_REPORT_URL, list(_TABLES.values())))

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return {name: decode_table(raw.parts[table]) for name, table in _TABLES.items()}

    def transform(self, raw: dict[str, pl.DataFrame], as_of: date | None = None) -> dict[str, pl.DataFrame]:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        common = dict(state=self.state, source=self.source, report_time=as_of or date.today(), time_type="week")
        county = dict(geo=pl.lit(_COUNTY_FIPS), geo_level="county")
        parts = []

        for name, (_, week, series, value, measures) in _FRACTION_TABLES.items():
            where = f"{self.pipeline_id} {name}"
            df = frames[name].with_columns(pl.lit("").alias("_series") if series is None else pl.col(series).alias("_series"))
            _require_series(df, "_series", measures, name=where)
            df = latest_upload(df, [week, "_series"]).filter(pl.col(value).is_not_null())
            parts.append(
                long_to_canonical(
                    fraction_to_pct(df, value, name=where),
                    measure=pl.col("_series").replace_strict(measures, default=None),
                    value=value,
                    reference_time=week_ending_expr(epoch_ms_to_date_expr(week), reported="end"),
                    **county,
                    **common,
                )
            )

        flu_types = frames["flu_types"]
        _require_series(flu_types, "Hospital Lab", _FLU_TYPES, name=f"{self.pipeline_id} flu_types")
        parts.append(
            long_to_canonical(
                latest_upload(flu_types, ["Week_Ending", "Hospital Lab"]).with_columns(pl.col("Value").cast(pl.Float64)),
                measure=pl.col("Hospital Lab").replace_strict(_FLU_TYPES, default=None),
                value="Value",
                reference_time=week_ending_expr(epoch_ms_to_date_expr("Week_Ending"), reported="end"),
                **county,
                **common,
            )
        )

        sentinel = latest_upload(frames["sentinel"], ["Week_Ending"]).with_columns(pl.col("total_a", "total_b").cast(pl.Float64))
        parts.append(
            melt_to_canonical(
                fraction_to_pct(sentinel, "percent_positive", name=f"{self.pipeline_id} sentinel"),
                measures=_SENTINEL,
                reference_time=week_ending_expr(epoch_ms_to_date_expr("Week_Ending"), reported="end"),
                **county,
                **common,
            )
        )

        # Texas as a whole, which the department draws beside the county's ILI line.
        texas = latest_upload(frames["texas_ili"], ["week_ending"])
        parts.append(
            long_to_canonical(
                fraction_to_pct(texas, "texas", name=f"{self.pipeline_id} texas_ili"),
                measure=pl.lit("ili_visits_pct"),
                value="texas",
                reference_time=week_ending_expr(epoch_ms_to_date_expr("week_ending"), reported="end"),
                geo=pl.lit(self.state),
                geo_level="state",
                **common,
            )
        )

        out = pl.concat(parts).filter(pl.col("value").is_not_null())

        # The hospital table carries COVID-19 positivity of 0 for every week from October 2019 until the
        # first positive in March 2020: weeks with nothing to test for, not a measured 0%. Not loaded.
        covid = pl.col("measure") == "covid_test_positivity_pct"
        first_positive = out.filter(covid & (pl.col("value") > 0))["reference_time"].min()
        if first_positive is not None:
            out = out.filter(~(covid & (pl.col("reference_time") < first_positive)))
        out = drop_key_conflicts(drop_in_progress_weeks(out, name=self.pipeline_id), name=self.pipeline_id)
        return finalize_canonical(out)


pipeline = TxSanAntonioRespiratoryPipeline()
