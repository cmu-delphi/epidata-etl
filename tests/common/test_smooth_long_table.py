"""Real-postgres tests for the unified long-table smoother.

Exercises the guarantees of include/sql/common/smooth_long_table.sql on tiny
hand-computable datasets: per-series bounded scaffold (no left NULL padding,
no right padding past a lagging series' own last real day), tolerant interior
(min_required), NULL/NaN treated identically as missing, withholding a series
that never reaches a full window, and the null_fill modes ('null'/'zero'/
'avg') for how a missing day within a window contributes to the aggregate.
Values are the day-of-month so every expected window average is checkable by
hand.
"""

from datetime import date, timedelta

import math

import polars as pl
import pytest

from tests.conftest import CONSTS, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "common" / "smooth_long_table.sql"
SRC = f"test_schema.smooth_src__{CONSTS.DEFAULT_DS_NODASH}"
OUT = f"test_schema.smooth_out__{CONSTS.DEFAULT_DS_NODASH}"

# window_periods=7, min_required=4 -- the sleepcycle configuration.
PARAMS = {
    "params": {
        "source": "test_schema",
        "from_table_name": f"smooth_src__{CONSTS.DEFAULT_DS_NODASH}",
        "to_table_name": f"smooth_out__{CONSTS.DEFAULT_DS_NODASH}",
        "partition_cols": ["geo_type", "geo_value", "measure"],
        "value_col": "value",
        "agg": "avg",
        "window_periods": 7,
        "min_required": 4,
    }
}


def _write_src(pg_hook, rows: list[tuple[str, date, float]]):
    """rows: (geo_value, time_value, value) for geo_type=county, measure=m."""
    df = pl.DataFrame(
        {
            "time_value": [r[1] for r in rows],
            "geo_type": ["county"] * len(rows),
            "geo_value": [r[0] for r in rows],
            "measure": ["m"] * len(rows),
            "value": [r[2] for r in rows],
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(
        df,
        SRC,
        schema_types={
            "time_value": "date",
            "geo_type": "varchar",
            "geo_value": "varchar",
            "measure": "varchar",
            "value": "float8",
        },
        mode="drop-create",
    )


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {SRC}; DROP TABLE IF EXISTS {OUT};")


def _out_map(pg_hook, geo="A") -> dict[date, float | None]:
    df = get_table_data(pg_hook, OUT, "polars").filter(pl.col("geo_value") == geo).sort("time_value")
    return dict(zip(df["time_value"].to_list(), df["value"].to_list()))


def test_trims_leading_partial_windows(pg_hook_delphi):
    """Dense d1-d10: the first possible fully-in-range window starts at d7 (d1+6).

    d1-d6 are never emitted at all (not even as NULL) since no window ending
    there can be entirely inside the series' own real range.
    """
    d = [date(2025, 1, n) for n in range(1, 11)]
    rows = [("A", d[n], float(n + 1)) for n in range(10)]  # Jan1..Jan10 = value 1..10
    _write_src(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    assert sorted(out.keys()) == [date(2025, 1, n) for n in range(7, 11)]
    assert out[date(2025, 1, 7)] == pytest.approx(4.0)  # mean(1..7)
    assert out[date(2025, 1, 8)] == pytest.approx(5.0)  # mean(2..8)
    assert out[date(2025, 1, 9)] == pytest.approx(6.0)  # mean(3..9)
    assert out[date(2025, 1, 10)] == pytest.approx(7.0)  # mean(4..10)


def test_lagging_series_ends_at_its_own_last_real_day(pg_hook_delphi):
    """Series A reports through d20; series B lags and stops at d10.

    B's scaffold is bounded by its own (min, max), not A's, so B never gets
    padded with trailing NULLs out to d20.
    """
    dA = [date(2025, 1, n) for n in range(1, 21)]
    dB = [date(2025, 1, n) for n in range(1, 11)]
    rows = [("A", dA[n], float(n + 1)) for n in range(20)]
    rows += [("B", dB[n], float(n + 1)) for n in range(10)]
    _write_src(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    a = _out_map(pg_hook_delphi, "A")
    b = _out_map(pg_hook_delphi, "B")

    assert sorted(a.keys()) == [date(2025, 1, n) for n in range(7, 21)]
    assert sorted(b.keys()) == [date(2025, 1, n) for n in range(7, 11)]
    assert b[date(2025, 1, 10)] == pytest.approx(7.0)  # mean(4..10), same as A's d10


def test_bridges_interior_gap(pg_hook_delphi):
    """Dense d1-d14 with an interior hole at d10 (inside the emitted range).

    d10's window (d4-d10) has only 6 present days (d10 itself missing) --
    still >= min_required(4), so it reports the mean of the present days
    rather than going NULL.
    """
    d = [date(2025, 1, n) for n in range(1, 15)]
    rows = [("A", d[n], float(n + 1)) for n in range(14) if n != 9]  # drop Jan10
    _write_src(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    assert sorted(out.keys()) == [date(2025, 1, n) for n in range(7, 15)]
    # mean of present days Jan4..Jan9 (Jan10 missing): (4+5+6+7+8+9)/6
    assert out[date(2025, 1, 10)] == pytest.approx(6.5)
    assert out[date(2025, 1, 14)] is not None

def test_reports_long_series_never_achieves_full_window(pg_hook_delphi):
    """Dense d1-d14 with interior holes at d5 and d10.

    Interior gaps are bridged and the full series reported (when
    `min_required` is met) even  when the raw series has NO full windows (no
    windows of N contiguous non-NULL non-NA values).
    """
    d = [date(2025, 1, n) for n in range(1, 15)]
    rows = [("A", d[n], float(n + 1)) for n in range(14) if n != 9 and n != 4]  # drop Jan5 and Jan10
    _write_src(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    assert sorted(out.keys()) == [date(2025, 1, n) for n in range(7, 15)]
    # mean of present days Jan4..Jan9 (Jan5 and Jan10 missing): (4+6+7+8+9)/5
    assert out[date(2025, 1, 10)] == pytest.approx(6.8)
    assert out[date(2025, 1, 14)] is not None


def test_no_full_window_cutoff_on_right_edge(pg_hook_delphi):
    """Dense d1-d10, then a gap (d11,d12), then a lone late day d13.

    There is no "last fully-present window" cutoff anymore: the series' own
    last real day (d13) is the right edge, and each day out to d13 reports as
    long as min_required is met -- even though none of d11-d13's windows are
    ever fully populated.
    """
    d = [date(2025, 1, n) for n in range(1, 14)]  # d[0]=Jan1 .. d[12]=Jan13
    rows = [("A", d[n], float(n + 1)) for n in range(10)]  # Jan1..Jan10 = value 1..10
    rows.append(("A", d[12], 13.0))  # lone late day Jan13
    _write_src(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    assert sorted(out.keys()) == [date(2025, 1, n) for n in range(7, 14)]
    assert out[date(2025, 1, 7)] == pytest.approx(4.0)  # mean(1..7)
    assert out[date(2025, 1, 10)] == pytest.approx(7.0)  # mean(4..10)
    # Jan11: window Jan5-11, present Jan5..Jan10 (6 days)
    assert out[date(2025, 1, 11)] == pytest.approx(7.5)
    # Jan12: window Jan6-12, present Jan6..Jan10 (5 days)
    assert out[date(2025, 1, 12)] == pytest.approx(8.0)
    # Jan13: window Jan7-13, present Jan7..Jan10 and Jan13 (5 days)
    assert out[date(2025, 1, 13)] == pytest.approx(9.4)


def test_prunes_unreachable_desert_dates(pg_hook_delphi):
    """Dense d1-d7, then nothing until a lone d20. Gap dates within window
    reach of d7 (d8-d13) are emitted -- valued while min_required holds, NULL
    once it doesn't -- but the deep-desert dates d14-d19, whose windows contain
    no data at all, are not emitted even as NULLs (the pruned scaffold never
    materializes them).
    """
    rows = [("A", date(2025, 1, n), float(n)) for n in range(1, 8)]
    rows.append(("A", date(2025, 1, 20), 20.0))
    _write_src(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    # d7-d13 (reachable) and d20 (real) -- nothing for d14-d19.
    assert sorted(out.keys()) == [date(2025, 1, n) for n in range(7, 14)] + [date(2025, 1, 20)]
    assert out[date(2025, 1, 7)] == pytest.approx(4.0)  # mean(1..7)
    # d10: window d4-d10, present d4..d7 = 4 days >= min_required(4)
    assert out[date(2025, 1, 10)] == pytest.approx(5.5)  # mean(4..7)
    # d11-d13: window still reaches real days, but fewer than min_required
    assert out[date(2025, 1, 11)] is None
    assert out[date(2025, 1, 13)] is None
    # d20: real day, but its window (d14-d20) has only itself
    assert out[date(2025, 1, 20)] is None


def test_rerun_is_idempotent(pg_hook_delphi):
    """Running the macro twice against the same to_table must not error --
    regression test for a whitespace bug where DROP TABLE got swallowed into
    the preceding SQL comment and silently never ran, so a second CREATE TABLE
    against an already-existing table would fail.
    """
    d = [date(2025, 1, n) for n in range(1, 11)]
    rows = [("A", d[n], float(n + 1)) for n in range(10)]
    _write_src(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    assert sorted(out.keys()) == [date(2025, 1, n) for n in range(7, 11)]


def test_withholds_series_that_never_reaches_a_full_window(pg_hook_delphi):
    """A series with fewer than window_periods of real data ever has no valid
    output day (its own range is never wide enough for one full window), so
    it is withheld entirely rather than emitting a churny partial series.
    """
    d = [date(2025, 1, n) for n in range(1, 4)]
    rows = [("B", d[n], 100.0) for n in range(3)]  # B: only Jan1..Jan3
    _write_src(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)

    b = _out_map(pg_hook_delphi, "B")
    assert b == {}


def test_treats_nan_like_null(pg_hook_delphi):
    """A NaN value is missing data, exactly like NULL: excluded from the
    per-series (min, max) real-range calc, not counted as present, and does
    not poison the window average.
    """
    d = [date(2025, 1, n) for n in range(1, 12)]
    rows = [("A", d[n], float(n + 1)) for n in range(10)]  # Jan1..Jan10 = value 1..10
    rows[9] = ("A", d[9], math.nan)  # Jan10 reported as NaN, not a real value
    _write_src(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)

    # max_time is Jan9 (last non-NaN day), not Jan10 -- no trailing NaN-derived row.
    assert sorted(out.keys()) == [date(2025, 1, n) for n in range(7, 10)]
    assert out[date(2025, 1, 7)] == pytest.approx(4.0)  # mean(1..7)
    # Jan9's window (Jan3-9) excludes the NaN at Jan10 entirely (it's outside anyway)
    # and averages the 7 present real days.
    assert out[date(2025, 1, 9)] == pytest.approx(6.0)  # mean(3..9)


def test_integer_value_col_does_not_error_on_nan_check(pg_hook_delphi):
    """Regression test: an INTEGER value_col (e.g. nrevss's Detections column)
    must not hit Postgres's "invalid input syntax for type integer: NaN" --
    NaN only exists in the float/numeric domain, so the NaN-check casts to
    double precision first rather than comparing the raw column to 'NaN'.
    """
    int_src = f"test_schema.smooth_int_src__{CONSTS.DEFAULT_DS_NODASH}"
    int_out = f"test_schema.smooth_int_out__{CONSTS.DEFAULT_DS_NODASH}"
    d = [date(2025, 1, n) for n in range(1, 11)]
    df = pl.DataFrame(
        {
            "time_value": d,
            "geo_type": ["county"] * 10,
            "geo_value": ["A"] * 10,
            "measure": ["m"] * 10,
            "value": [n + 1 for n in range(10)],
        },
        strict=False,
    )
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        int_src,
        schema_types={
            "time_value": "date",
            "geo_type": "varchar",
            "geo_value": "varchar",
            "measure": "varchar",
            "value": "integer",
        },
        mode="drop-create",
    )
    try:
        params = {
            "params": {
                **PARAMS["params"],
                "from_table_name": f"smooth_int_src__{CONSTS.DEFAULT_DS_NODASH}",
                "to_table_name": f"smooth_int_out__{CONSTS.DEFAULT_DS_NODASH}",
            }
        }
        run_sql_file(pg_hook_delphi, SQL, params)
        out = get_table_data(pg_hook_delphi, int_out, "polars").sort("time_value")
        assert out["time_value"].to_list() == [date(2025, 1, n) for n in range(7, 11)]
        assert out["value"].to_list() == [pytest.approx(4.0 + n) for n in range(4)]
    finally:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS {int_src}; DROP TABLE IF EXISTS {int_out};")


def test_timestamp_time_value_does_not_error_on_trim(pg_hook_delphi):
    """Regression test: a TIMESTAMP time_value column (e.g. nrevss's
    Mmwrweek_end) must not hit Postgres's "operator does not exist: timestamp
    without time zone + integer" -- bounds casts min_time/max_time to date so
    the trim arithmetic (`min_time + window_span_days`) stays valid regardless
    of whether the source column is date or timestamp.
    """
    ts_src = f"test_schema.smooth_ts_src__{CONSTS.DEFAULT_DS_NODASH}"
    ts_out = f"test_schema.smooth_ts_out__{CONSTS.DEFAULT_DS_NODASH}"
    d = [date(2025, 1, n) for n in range(1, 11)]
    df = pl.DataFrame(
        {
            "time_value": d,
            "geo_type": ["county"] * 10,
            "geo_value": ["A"] * 10,
            "measure": ["m"] * 10,
            "value": [float(n + 1) for n in range(10)],
        },
        strict=False,
    )
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        ts_src,
        schema_types={
            "time_value": "timestamp",
            "geo_type": "varchar",
            "geo_value": "varchar",
            "measure": "varchar",
            "value": "float8",
        },
        mode="drop-create",
    )
    try:
        params = {
            "params": {
                **PARAMS["params"],
                "from_table_name": f"smooth_ts_src__{CONSTS.DEFAULT_DS_NODASH}",
                "to_table_name": f"smooth_ts_out__{CONSTS.DEFAULT_DS_NODASH}",
            }
        }
        run_sql_file(pg_hook_delphi, SQL, params)
        out = get_table_data(pg_hook_delphi, ts_out, "polars").sort("time_value")
        assert out["time_value"].to_list() == [date(2025, 1, n) for n in range(7, 11)]
        assert out["value"].to_list() == [pytest.approx(4.0 + n) for n in range(4)]
    finally:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS {ts_src}; DROP TABLE IF EXISTS {ts_out};")


# Dense Jan1-Jan10 with an interior hole at Jan9. Jan10's window (Jan4-Jan10)
# has present days {4,5,6,7,8,10} (Jan9 missing) -- present_count=6, sum=40.
_FILL_MODE_ROWS = [("A", date(2025, 1, n + 1), float(n + 1)) for n in range(10) if n != 8]


def test_null_fill_default_divides_by_present_count(pg_hook_delphi):
    """Default ('null') fill: missing days contribute nothing, AVG divides by
    present_count (6), not window_periods (7).
    """
    _write_src(pg_hook_delphi, _FILL_MODE_ROWS)
    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    out = _out_map(pg_hook_delphi)
    assert out[date(2025, 1, 10)] == pytest.approx(40 / 6)


def test_null_fill_zero_changes_avg_divisor_to_window_periods(pg_hook_delphi):
    """'zero' fill: the missing day counts as 0, so AVG divides by the fixed
    window_periods (7) instead of present_count (6).
    """
    _write_src(pg_hook_delphi, _FILL_MODE_ROWS)
    params = {"params": {**PARAMS["params"], "null_fill": "zero"}}
    run_sql_file(pg_hook_delphi, SQL, params)
    out = _out_map(pg_hook_delphi)
    assert out[date(2025, 1, 10)] == pytest.approx(40 / 7)


def test_null_fill_zero_is_noop_for_sum(pg_hook_delphi):
    """'zero' fill leaves SUM unchanged -- adding zeros doesn't change a total."""
    _write_src(pg_hook_delphi, _FILL_MODE_ROWS)
    null_params = {"params": {**PARAMS["params"], "agg": "sum"}}
    zero_params = {"params": {**PARAMS["params"], "agg": "sum", "null_fill": "zero"}}
    run_sql_file(pg_hook_delphi, SQL, null_params)
    null_out = _out_map(pg_hook_delphi)
    run_sql_file(pg_hook_delphi, SQL, zero_params)
    zero_out = _out_map(pg_hook_delphi)
    assert null_out[date(2025, 1, 10)] == pytest.approx(40.0)
    assert zero_out[date(2025, 1, 10)] == pytest.approx(40.0)


def test_null_fill_avg_is_noop_for_avg_agg(pg_hook_delphi):
    """'avg' fill (impute missing days at the window's present-day mean) is
    mathematically identical to 'null' fill when agg=avg -- filling with the
    mean and then averaging over window_periods algebraically collapses back to
    sum_present / present_count.
    """
    _write_src(pg_hook_delphi, _FILL_MODE_ROWS)
    params = {"params": {**PARAMS["params"], "null_fill": "avg"}}
    run_sql_file(pg_hook_delphi, SQL, params)
    out = _out_map(pg_hook_delphi)
    assert out[date(2025, 1, 10)] == pytest.approx(40 / 6)


def test_period_days_smooths_weekly_cadence(pg_hook_delphi):
    """period_days=7 grids the scaffold weekly instead of daily, so a
    window_periods=3 window spans 3 weekly periods (14 days), not 3 days --
    mirrors nrevss's weekly reporting cadence.
    """
    weekly_dates = [date(2025, 1, 5) + timedelta(weeks=n) for n in range(6)]
    rows = [("A", weekly_dates[n], float(n + 1)) for n in range(6)]
    _write_src(pg_hook_delphi, rows)

    params = {"params": {**PARAMS["params"], "period_days": 7, "window_periods": 3, "min_required": 1}}
    run_sql_file(pg_hook_delphi, SQL, params)
    out = _out_map(pg_hook_delphi)

    # Only the weekly dates appear -- no daily filler rows leak into the output.
    assert sorted(out.keys()) == weekly_dates[2:]
    assert out[weekly_dates[2]] == pytest.approx(2.0)  # mean(1,2,3)
    assert out[weekly_dates[3]] == pytest.approx(3.0)  # mean(2,3,4)
    assert out[weekly_dates[4]] == pytest.approx(4.0)  # mean(3,4,5)
    assert out[weekly_dates[5]] == pytest.approx(5.0)  # mean(4,5,6)


def test_null_fill_avg_extrapolates_a_full_window_sum(pg_hook_delphi):
    """'avg' fill with agg=sum extrapolates a full-window total from a partial
    one: present_avg * window_periods, distinct from both 'null' and 'zero'.
    """
    _write_src(pg_hook_delphi, _FILL_MODE_ROWS)
    params = {"params": {**PARAMS["params"], "agg": "sum", "null_fill": "avg"}}
    run_sql_file(pg_hook_delphi, SQL, params)
    out = _out_map(pg_hook_delphi)
    assert out[date(2025, 1, 10)] == pytest.approx((40 / 6) * 7)


# --- noise_var propagation (var of a mean over present days) -----------------

def _write_src_with_noise_var(pg_hook, rows: list[tuple[str, date, float, float]]):
    """rows: (geo_value, time_value, value, noise_var) for geo_type=county, measure=m."""
    df = pl.DataFrame(
        {
            "time_value": [r[1] for r in rows],
            "geo_type": ["county"] * len(rows),
            "geo_value": [r[0] for r in rows],
            "measure": ["m"] * len(rows),
            "value": [r[2] for r in rows],
            "noise_var": [r[3] for r in rows],
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(
        df,
        SRC,
        schema_types={
            "time_value": "date",
            "geo_type": "varchar",
            "geo_value": "varchar",
            "measure": "varchar",
            "value": "float8",
            "noise_var": "float8",
        },
        mode="drop-create",
    )


def _out_noise_var_map(pg_hook, geo="A") -> dict[date, float | None]:
    df = get_table_data(pg_hook, OUT, "polars").filter(pl.col("geo_value") == geo).sort("time_value")
    return dict(zip(df["time_value"].to_list(), df["noise_var"].to_list()))


_NV_PARAMS = {"params": {**PARAMS["params"], "noise_var_col": "noise_var"}}


def test_noise_var_smoothed_as_variance_of_mean_full_window(pg_hook_delphi):
    """noise_var is smoothed as the variance of a MEAN over the present days:
    sum(noise_var)/m^2, not the plain window mean. Dense d1-d10, noise_var=2.0/day,
    so a full 7-day window has sum=14, m=7 -> 14/49."""
    rows = [("A", date(2025, 1, n), float(n), 2.0) for n in range(1, 11)]
    _write_src_with_noise_var(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, _NV_PARAMS)
    nv = _out_noise_var_map(pg_hook_delphi)

    # d7: window d1-d7, present_count=7, sum(noise_var)=14 -> 14/7^2
    assert nv[date(2025, 1, 7)] == pytest.approx(14.0 / 49.0)


def test_noise_var_uses_present_days_when_window_has_missing_days(pg_hook_delphi):
    """When a window has fewer than window_periods present (m < 7), the divisor is
    m^2 (present days), not window_periods^2 -- consistent with the value's mean over
    present days. Dense d1-d10 with an interior hole at d9: d10's window (d4-d10)
    has present days {4,5,6,7,8,10} = 6, so sum=12 -> 12/6^2."""
    rows = [("A", date(2025, 1, n), float(n), 2.0) for n in range(1, 11) if n != 9]
    _write_src_with_noise_var(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, _NV_PARAMS)
    nv = _out_noise_var_map(pg_hook_delphi)

    assert nv[date(2025, 1, 10)] == pytest.approx(12.0 / 36.0)  # m=6, not 7


# --- multiple value columns over one shared scaffold -------------------------

_MULTI_PARAMS = {
    "params": {
        **{k: v for k, v in PARAMS["params"].items() if k != "value_col"},
        "partition_cols": ["geo_type", "geo_value"],
        "value_cols": ["a", "b"],
    }
}


def _write_src_wide(pg_hook, rows: list[tuple[date, float | None, float | None]]):
    """rows: (time_value, a, b) for geo_type=county, geo_value=A."""
    df = pl.DataFrame(
        {
            "time_value": [r[0] for r in rows],
            "geo_type": ["county"] * len(rows),
            "geo_value": ["A"] * len(rows),
            "a": [r[1] for r in rows],
            "b": [r[2] for r in rows],
        },
        strict=False,
    )
    pg_hook.write_polars_df_to_postgres(
        df,
        SRC,
        schema_types={
            "time_value": "date",
            "geo_type": "varchar",
            "geo_value": "varchar",
            "a": "float8",
            "b": "float8",
        },
        mode="drop-create",
    )


def _out_wide(pg_hook) -> dict[date, tuple[float | None, float | None]]:
    df = get_table_data(pg_hook, OUT, "polars").sort("time_value")
    return {t: (a, b) for t, a, b in zip(df["time_value"], df["a"], df["b"])}


def test_multi_col_scaffold_bounds_use_any_column(pg_hook_delphi):
    """The scaffold's bounds are the days where ANY column has data.

    `a` is present d1-d10; `b` only d3-d12. The emitted range runs d7 (d1+6,
    a's first day) to d12 (b's last day) -- neither column's own range on its
    own -- and each column reports NULL outside its own data where the shared
    window can no longer reach min_required.
    """
    rows = [
        (date(2025, 1, n), float(n) if n <= 10 else None, float(n) if n >= 3 else None) for n in range(1, 13)
    ]
    _write_src_wide(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, _MULTI_PARAMS)
    out = _out_wide(pg_hook_delphi)

    assert sorted(out.keys()) == [date(2025, 1, n) for n in range(7, 13)]
    # d9: both columns have a full 7-day window of their own data.
    assert out[date(2025, 1, 9)][0] == pytest.approx(6.0)  # mean(3..9)
    assert out[date(2025, 1, 9)][1] == pytest.approx(6.0)
    # d12: a's window (d6-d12) holds only d6..d10 = 5 present >= min_required(4)
    assert out[date(2025, 1, 12)][0] == pytest.approx(8.0)  # mean(6..10)
    assert out[date(2025, 1, 12)][1] == pytest.approx(9.0)  # mean(6..12)


def test_multi_col_min_required_gates_each_column_separately(pg_hook_delphi):
    """Each column is gated on its OWN present count, not the row's.

    d1-d10 with `b` missing on d7-d10: at d10, a has 7 present days but b has
    only 3 (< min_required(4)), so a reports and b goes NULL on the same row.
    """
    rows = [(date(2025, 1, n), float(n), float(n) if n <= 6 else None) for n in range(1, 11)]
    _write_src_wide(pg_hook_delphi, rows)

    run_sql_file(pg_hook_delphi, SQL, _MULTI_PARAMS)
    out = _out_wide(pg_hook_delphi)

    assert out[date(2025, 1, 10)][0] == pytest.approx(7.0)  # mean(4..10)
    assert out[date(2025, 1, 10)][1] is None  # only d4,d5,d6 present -> 3 < 4
