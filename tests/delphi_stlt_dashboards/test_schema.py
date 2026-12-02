"""Canonical long-schema contract tests (fiftystate.common.schema)."""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from fiftystate.common.schema import (
    CANONICAL_COLUMNS,
    CanonicalSchemaError,
    empty_canonical,
    epiweek_ending,
    epiweek_of,
    epoch_ms_to_date_expr,
    finalize_canonical,
    long_to_canonical,
    melt_to_canonical,
    parse_date_expr,
    stratum,
    stratum_expr,
    validate_canonical,
    week_ending_expr,
)

REPORT = date(2026, 8, 4)


# --- time normalization -------------------------------------------------


@pytest.mark.parametrize(
    ("year", "week", "expected"),
    [
        # Known MMWR week-ending dates (CDC published calendars).
        (2026, 1, date(2026, 1, 10)),
        (2025, 1, date(2025, 1, 4)),
        (2025, 52, date(2025, 12, 27)),
        (2024, 1, date(2024, 1, 6)),
        (2020, 53, date(2021, 1, 2)),  # 2020 was a 53-week MMWR year
    ],
)
def test_epiweek_ending_known_dates(year: int, week: int, expected: date) -> None:
    assert epiweek_ending(year, week) == expected


def test_epiweek_ending_always_saturday() -> None:
    for year in range(2019, 2028):
        for week in range(1, 53):
            assert epiweek_ending(year, week).weekday() == 5


def test_epiweek_of_round_trips() -> None:
    for year in (2024, 2025, 2026):
        for week in range(1, 53):
            end = epiweek_ending(year, week)
            assert epiweek_of(end) == (year, week)
            # Any day inside the Sun..Sat week maps to the same epiweek.
            for offset in range(7):
                from datetime import timedelta

                assert epiweek_of(end - timedelta(days=offset)) == (year, week)


def test_epiweek_ending_rejects_out_of_range() -> None:
    with pytest.raises(ValueError, match="out of range"):
        epiweek_ending(2026, 54)


def test_week_ending_expr_from_start_shifts_six_days() -> None:
    df = pl.DataFrame({"d": [date(2026, 1, 4), date(2026, 3, 1)]})  # Sundays
    got = df.select(week_ending_expr("d", reported="start"))["d"].to_list()
    assert got == [date(2026, 1, 10), date(2026, 3, 7)]


def test_week_ending_expr_from_end_is_idempotent_on_saturdays() -> None:
    saturdays = [epiweek_ending(2026, week) for week in (1, 10, 30)]
    df = pl.DataFrame({"d": saturdays})
    assert df.select(week_ending_expr("d"))["d"].to_list() == saturdays


def test_week_ending_expr_from_end_snaps_midweek_to_saturday() -> None:
    # Mon 2026-01-05 .. Fri 2026-01-09 all sit in the week ending 2026-01-10.
    df = pl.DataFrame({"d": [date(2026, 1, 5), date(2026, 1, 9), date(2026, 1, 4)]})
    got = df.select(week_ending_expr("d"))["d"].to_list()
    assert got == [date(2026, 1, 10), date(2026, 1, 10), date(2026, 1, 10)]


def test_week_ending_expr_rejects_unknown_reported() -> None:
    with pytest.raises(ValueError, match="reported must be"):
        week_ending_expr("d", reported="middle")


def test_parse_date_expr_handles_mixed_formats() -> None:
    df = pl.DataFrame({"d": ["2026-01-10", "1/10/2026", "10-Jan-2026", "garbage"]})
    got = df.select(parse_date_expr("d"))["d"].to_list()
    assert got == [date(2026, 1, 10)] * 3 + [None]


def test_parse_date_expr_two_digit_year_is_20yy() -> None:
    """`%Y` happily reads "20" as year 20 AD; two-digit years must land in 20YY."""
    df = pl.DataFrame({"d": ["07/12/20", "10/17/26", "1/3/2026"]})
    got = df.select(parse_date_expr("d"))["d"].to_list()
    assert got == [date(2020, 7, 12), date(2026, 10, 17), date(2026, 1, 3)]


def test_parse_date_expr_handles_iso_datetimes() -> None:
    """Socrata CSVs date every column as an ISO datetime; that must not need a
    per-pipeline `.str.slice(0, 10)` workaround."""
    df = pl.DataFrame({"d": ["2022-04-30T00:00:00.000", "2022-04-30 12:34:56", "2022-04-30"]})
    assert df.select(parse_date_expr("d"))["d"].to_list() == [date(2022, 4, 30)] * 3


def test_parse_date_expr_iso_fallback_does_not_shadow_real_formats() -> None:
    """The truncating fallback is last resort — an explicit format still wins."""
    df = pl.DataFrame({"d": ["1/10/2026"]})
    assert df.select(parse_date_expr("d"))["d"].to_list() == [date(2026, 1, 10)]


def test_epoch_ms_to_date_expr() -> None:
    # ArcGIS/Tableau hand out epoch milliseconds.
    df = pl.DataFrame({"t": [1767657600000]})
    assert df.select(epoch_ms_to_date_expr("t"))["t"].to_list() == [date(2026, 1, 6)]


# --- stratum encoding ---------------------------------------------------


def test_stratum_sorts_keys_and_drops_all() -> None:
    assert stratum(sex="female", age="0-17") == "age=0-17;sex=female"
    assert stratum(age="All Ages") is None
    assert stratum(age=None, sex="  ") is None
    assert stratum(age="0-17", sex="total") == "age=0-17"


def test_stratum_rejects_reserved_characters() -> None:
    with pytest.raises(ValueError, match="may not contain"):
        stratum(age="0-17;18+")


def test_stratum_expr_matches_scalar_stratum() -> None:
    df = pl.DataFrame({"a": ["0-17", "All Ages", None], "s": ["female", "female", None]})
    got = df.select(stratum_expr(age="a", sex="s"))
    assert got.to_series().to_list() == ["age=0-17;sex=female", "sex=female", None]


def test_stratum_expr_with_no_dimensions_is_null() -> None:
    df = pl.DataFrame({"a": ["x"]})
    assert df.select(stratum_expr())["literal"].to_list() == [None]


# --- melt ---------------------------------------------------------------


def _wide() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "region": ["Bay Area", "Bay Area", "Los Angeles"],
            "week": [date(2026, 1, 10), date(2026, 1, 17), date(2026, 1, 10)],
            "age": ["All Ages", "0-17 yrs", "All Ages"],
            "FLU_TP": ["12.5", "8.0", "1,024"],
            "FLU_LEVEL": ["High", "Minimal", "High"],
            "ignored": ["a", "b", "c"],
        }
    )


def _melted() -> pl.DataFrame:
    return melt_to_canonical(
        _wide(),
        state="ca",
        source="respiratory_dashboard",
        measures={"FLU_TP": "flu_test_positivity_pct", "FLU_LEVEL": "flu_activity_level"},
        categorical={"flu_activity_level"},
        reference_time="week",
        report_time=REPORT,
        geo="region",
        geo_level="state_region",
        stratum=stratum_expr(age="age"),
    )


def test_melt_produces_canonical_columns_and_row_count() -> None:
    out = _melted()
    assert tuple(out.columns) == CANONICAL_COLUMNS
    assert out.height == 6  # 3 source rows x 2 mapped measures
    assert "ignored" not in out.columns


def test_melt_strips_separators_and_percent_signs() -> None:
    out = _melted().filter(pl.col("measure") == "flu_test_positivity_pct")
    assert sorted(out["value"].to_list()) == [8.0, 12.5, 1024.0]
    assert out["value_text"].null_count() == out.height


def test_melt_routes_categorical_measures_to_value_text() -> None:
    out = _melted().filter(pl.col("measure") == "flu_activity_level")
    assert out["value"].null_count() == out.height
    assert sorted(out["value_text"].to_list()) == ["High", "High", "Minimal"]


def test_melt_encodes_stratum_and_constant_dimensions() -> None:
    out = _melted()
    assert set(out["stratum"].to_list()) == {None, "age=0-17 yrs"}
    assert out["state"].unique().to_list() == ["ca"]
    assert out["geo_level"].unique().to_list() == ["state_region"]
    assert out["time_type"].unique().to_list() == ["week"]
    assert out["report_time"].unique().to_list() == [REPORT]


def test_melt_accepts_literal_geo_for_statewide_sources() -> None:
    out = melt_to_canonical(
        pl.DataFrame({"week": [date(2026, 1, 10)], "n": [5]}),
        state="sd",
        source="flu_cases",
        measures={"n": "flu_case_count"},
        reference_time="week",
        report_time=REPORT,
        geo=pl.lit("sd"),
        geo_level="state",
    )
    assert out["geo"].to_list() == ["sd"]
    validate_canonical(out)


def test_melt_rejects_missing_measure_column() -> None:
    with pytest.raises(KeyError, match="absent from frame"):
        melt_to_canonical(
            _wide(),
            state="ca",
            source="x",
            measures={"NOPE": "flu_case_count"},
            reference_time="week",
            report_time=REPORT,
            geo="region",
            geo_level="state",
        )


def test_melt_rejects_unknown_enums() -> None:
    common = dict(
        state="ca",
        source="x",
        measures={"FLU_TP": "flu_test_positivity_pct"},
        reference_time="week",
        report_time=REPORT,
        geo="region",
    )
    with pytest.raises(ValueError, match="unknown geo_level"):
        melt_to_canonical(_wide(), geo_level="planet", **common)
    with pytest.raises(ValueError, match="unknown time_type"):
        melt_to_canonical(_wide(), geo_level="state", time_type="fortnight", **common)


def test_melt_with_no_measures_returns_empty_canonical() -> None:
    out = melt_to_canonical(
        _wide(),
        state="ca",
        source="x",
        measures={},
        reference_time="week",
        report_time=REPORT,
        geo="region",
        geo_level="state",
    )
    assert out.height == 0
    assert tuple(out.columns) == CANONICAL_COLUMNS


# --- finalize + validate ------------------------------------------------


def test_finalize_drops_valueless_rows_and_sorts() -> None:
    df = melt_to_canonical(
        pl.DataFrame({"week": [date(2026, 1, 17), date(2026, 1, 10)], "n": ["", "5"]}),
        state="sd",
        source="flu_cases",
        measures={"n": "flu_case_count"},
        reference_time="week",
        report_time=REPORT,
        geo=pl.lit("sd"),
        geo_level="state",
    )
    out = finalize_canonical(df)
    assert out.height == 1
    assert out["reference_time"].to_list() == [date(2026, 1, 10)]


def test_finalize_dedupes_exact_repeats() -> None:
    single = pl.DataFrame({"week": [date(2026, 1, 10)], "n": ["5"]})
    df = pl.concat([_one(single), _one(single)])
    assert finalize_canonical(df).height == 1


def _one(source_df: pl.DataFrame) -> pl.DataFrame:
    return melt_to_canonical(
        source_df,
        state="sd",
        source="flu_cases",
        measures={"n": "flu_case_count"},
        reference_time="week",
        report_time=REPORT,
        geo=pl.lit("sd"),
        geo_level="state",
    )


def test_validate_accepts_finalized_frame_and_empty_frame() -> None:
    validate_canonical(empty_canonical())
    validate_canonical(finalize_canonical(_melted()))


def test_validate_rejects_wrong_columns() -> None:
    with pytest.raises(CanonicalSchemaError, match="columns are"):
        validate_canonical(pl.DataFrame({"measure": ["flu_case_count"]}))


def test_validate_rejects_wrong_dtype() -> None:
    df = finalize_canonical(_melted()).with_columns(pl.col("reference_time").cast(pl.String))
    with pytest.raises(CanonicalSchemaError, match="dtype"):
        validate_canonical(df)


def test_validate_rejects_unknown_geo_level() -> None:
    df = finalize_canonical(_melted()).with_columns(pl.lit("planet").alias("geo_level"))
    with pytest.raises(CanonicalSchemaError, match="unknown geo_level"):
        validate_canonical(df)


@pytest.mark.parametrize("bad", ["FluCases_count", "flu cases_count", "flu_cases", "flu_cases_"])
def test_validate_rejects_bad_measure_names(bad: str) -> None:
    df = finalize_canonical(_melted()).with_columns(pl.lit(bad).alias("measure"))
    with pytest.raises(CanonicalSchemaError, match="measure names"):
        validate_canonical(df)


def test_validate_rejects_both_value_and_value_text() -> None:
    df = finalize_canonical(_melted()).with_columns(
        pl.lit(1.0).alias("value"), pl.lit("High").alias("value_text")
    )
    with pytest.raises(CanonicalSchemaError, match="both value and value_text"):
        validate_canonical(df)


def test_validate_rejects_rows_with_neither_value() -> None:
    df = finalize_canonical(_melted()).with_columns(
        pl.lit(None, dtype=pl.Float64).alias("value"), pl.lit(None, dtype=pl.String).alias("value_text")
    )
    with pytest.raises(CanonicalSchemaError, match="neither value"):
        validate_canonical(df)


def test_validate_rejects_null_key_column() -> None:
    df = finalize_canonical(_melted()).with_columns(pl.lit(None, dtype=pl.Date).alias("reference_time"))
    with pytest.raises(CanonicalSchemaError, match="null values in key column"):
        validate_canonical(df)


def test_validate_allows_null_stratum() -> None:
    df = finalize_canonical(_melted()).with_columns(pl.lit(None, dtype=pl.String).alias("stratum"))
    # Nulling stratum collapses the age-stratified rows onto the unstratified
    # ones, so dedupe first — the point here is that null stratum is legal.
    validate_canonical(df.unique(keep="first").sort(list(df.columns)))


def test_validate_rejects_duplicate_keys() -> None:
    df = finalize_canonical(_melted())
    doubled = pl.concat([df, df.head(1)])
    with pytest.raises(CanonicalSchemaError, match="duplicate rows"):
        validate_canonical(doubled)


def test_validate_rejects_reference_time_after_report_time() -> None:
    df = finalize_canonical(_melted()).with_columns(pl.lit(date(2020, 1, 4), dtype=pl.Date).alias("report_time"))
    with pytest.raises(CanonicalSchemaError, match="reference_time after report_time"):
        validate_canonical(df)


def test_validate_allows_an_in_progress_season_to_end_after_report_time() -> None:
    df = finalize_canonical(_melted()).with_columns(
        pl.lit(date(2020, 1, 4), dtype=pl.Date).alias("report_time"), pl.lit("season").alias("time_type")
    )
    validate_canonical(df)


# --- long_to_canonical -------------------------------------------------


def _long() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "pathogen": ["COVID", "Influenza", "RSV", "Adenovirus"],
            "week": [date(2026, 1, 10)] * 4,
            "pct": ["2.5", "8.0", "1,024", "9.9"],
            "level": ["High", "Low", "High", "Low"],
        }
    )


_PATHOGEN_MAP = {"COVID": "covid_ed_visits_pct", "Influenza": "flu_ed_visits_pct", "RSV": "rsv_ed_visits_pct"}


def test_long_to_canonical_maps_measure_from_a_column() -> None:
    out = long_to_canonical(
        _long(),
        state="pa",
        source="nssp_ed",
        measure=pl.col("pathogen").replace_strict(_PATHOGEN_MAP, default=None),
        value="pct",
        reference_time="week",
        report_time=REPORT,
        geo=pl.lit("pa"),
        geo_level="state",
    )
    validate_canonical(finalize_canonical(out))
    # "Adenovirus" is unmapped, so it is dropped rather than becoming a null measure.
    assert sorted(out["measure"].to_list()) == sorted(_PATHOGEN_MAP.values())
    assert sorted(out["value"].to_list()) == [2.5, 8.0, 1024.0]


def test_long_to_canonical_supports_categorical_only() -> None:
    out = long_to_canonical(
        _long(),
        state="pa",
        source="x",
        measure=pl.col("pathogen").replace_strict({"COVID": "covid_ed_visits_level"}, default=None),
        value_text="level",
        reference_time="week",
        report_time=REPORT,
        geo=pl.lit("pa"),
        geo_level="state",
    )
    validate_canonical(finalize_canonical(out))
    assert out["value_text"].to_list() == ["High"]
    assert out["value"].to_list() == [None]


def test_long_to_canonical_requires_a_value_source() -> None:
    with pytest.raises(ValueError, match="needs value and/or value_text"):
        long_to_canonical(
            _long(),
            state="pa",
            source="x",
            measure=pl.lit("covid_ed_visits_pct"),
            reference_time="week",
            report_time=REPORT,
            geo=pl.lit("pa"),
            geo_level="state",
        )


def test_long_to_canonical_accepts_per_row_report_time_and_geo_level() -> None:
    df = _long().with_columns(
        published=pl.Series([date(2026, 8, 1)] * 4),
        level_col=pl.Series(["state", "county", "state", "county"]),
        geo_col=pl.Series(["pa", "42001", "pa", "42003"]),
    )
    out = long_to_canonical(
        df,
        state="pa",
        source="x",
        measure=pl.col("pathogen").replace_strict(_PATHOGEN_MAP, default=None),
        value="pct",
        reference_time="week",
        report_time="published",
        geo="geo_col",
        geo_level=pl.col("level_col"),
    )
    validate_canonical(finalize_canonical(out))
    assert set(out["geo_level"].to_list()) == {"state", "county"}
    assert out["report_time"].unique().to_list() == [date(2026, 8, 1)]


def test_validate_accepts_a_pull_timestamp_and_checks_the_reference_against_its_date() -> None:
    from datetime import datetime, time, timedelta

    df = finalize_canonical(_melted())
    last = df["reference_time"].max()

    def stamped(day: date) -> pl.DataFrame:
        return df.with_columns(report_time=pl.lit(datetime.combine(day, time(23, 30)), dtype=pl.Datetime("us")))

    validate_canonical(stamped(last))  # pulled late on the reference day: allowed
    with pytest.raises(CanonicalSchemaError, match="after report_time"):
        validate_canonical(stamped(last - timedelta(days=1)))
