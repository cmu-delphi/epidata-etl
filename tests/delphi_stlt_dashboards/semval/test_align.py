import datetime

import polars as pl
import pytest

from fiftystate.semval.align import (
    align_pair,
    epiweek_to_week_end,
    mmwr_week_end,
    per_capita,
    sum_to_state,
    to_weekly,
)


@pytest.mark.parametrize(
    "epiweek,expected",
    [
        (202001, datetime.date(2020, 1, 4)),
        (202340, datetime.date(2023, 10, 7)),
        (202453, datetime.date(2025, 1, 4)),
        (202101, datetime.date(2021, 1, 9)),
    ],
)
def test_epiweek_to_week_end_known_values(epiweek, expected):
    assert epiweek_to_week_end(epiweek) == expected


def test_mmwr_week_end_mid_week():
    # Wednesday 2023-10-04 -> Saturday 2023-10-07
    df = pl.DataFrame({"d": [datetime.date(2023, 10, 4)]})
    out = df.select(mmwr_week_end(pl.col("d")))
    assert out.item() == datetime.date(2023, 10, 7)


def test_mmwr_week_end_saturday_maps_to_itself():
    df = pl.DataFrame({"d": [datetime.date(2023, 10, 7)]})
    out = df.select(mmwr_week_end(pl.col("d")))
    assert out.item() == datetime.date(2023, 10, 7)


def test_to_weekly_daily_mmwr_mean():
    # MMWR week containing these days ends 2023-10-07 (Sat).
    df = pl.DataFrame(
        {
            "date": [
                datetime.date(2023, 10, 1),
                datetime.date(2023, 10, 2),
                datetime.date(2023, 10, 3),
            ],
            "val": [10.0, 20.0, 30.0],
        }
    )
    out = to_weekly(df, date_col="date", value_col="val", convention="mmwr", agg="mean")
    assert out.columns == ["week_end", "value"]
    assert out.height == 1
    row = out.row(0, named=True)
    assert row["week_end"] == datetime.date(2023, 10, 7)
    assert row["value"] == pytest.approx(20.0)


def test_to_weekly_week_ending_sun_shifts_back_a_day():
    df = pl.DataFrame({"date": [datetime.date(2023, 10, 8)], "val": [5.0]})
    out = to_weekly(df, date_col="date", value_col="val", convention="week_ending_sun", agg="last")
    assert out.row(0, named=True)["week_end"] == datetime.date(2023, 10, 7)


def test_to_weekly_agg_sum():
    df = pl.DataFrame(
        {
            "date": [datetime.date(2023, 10, 2), datetime.date(2023, 10, 3)],
            "val": [10.0, 5.0],
        }
    )
    out = to_weekly(df, date_col="date", value_col="val", convention="mmwr", agg="sum")
    assert out.row(0, named=True)["value"] == pytest.approx(15.0)


def test_to_weekly_agg_last_by_date_order():
    df = pl.DataFrame(
        {
            "date": [datetime.date(2023, 10, 3), datetime.date(2023, 10, 1)],
            "val": [999.0, 1.0],
        }
    )
    out = to_weekly(df, date_col="date", value_col="val", convention="mmwr", agg="last")
    # last by date_col order -> the row with the latest date (10-03) wins.
    assert out.row(0, named=True)["value"] == pytest.approx(999.0)


def test_to_weekly_drops_nulls_before_agg():
    df = pl.DataFrame(
        {
            "date": [datetime.date(2023, 10, 2), datetime.date(2023, 10, 3)],
            "val": [10.0, None],
        }
    )
    out = to_weekly(df, date_col="date", value_col="val", convention="mmwr", agg="mean")
    assert out.row(0, named=True)["value"] == pytest.approx(10.0)


def test_sum_to_state():
    df = pl.DataFrame(
        {
            "date": [
                datetime.date(2023, 10, 1),
                datetime.date(2023, 10, 1),
                datetime.date(2023, 10, 2),
            ],
            "county": ["a", "b", "a"],
            "val": [1.0, 2.0, 3.0],
        }
    )
    out = sum_to_state(df, date_col="date", value_col="val", geo_col="county")
    assert "county" not in out.columns
    assert out.filter(pl.col("date") == datetime.date(2023, 10, 1)).row(0, named=True)["val"] == pytest.approx(3.0)
    assert out.filter(pl.col("date") == datetime.date(2023, 10, 2)).row(0, named=True)["val"] == pytest.approx(3.0)


def test_per_capita():
    df = pl.DataFrame({"week_end": [datetime.date(2023, 10, 7)], "value": [100.0]})
    out = per_capita(df, state="ca", value_col="value", per=100_000)
    expected = 100.0 / 38_965_000 * 100_000
    assert out.row(0, named=True)["value"] == pytest.approx(expected, rel=1e-6)


def test_per_capita_unknown_state():
    df = pl.DataFrame({"value": [1.0]})
    with pytest.raises(KeyError):
        per_capita(df, state="zz")


def test_align_pair_lag_weeks_direction():
    # State leads federal by 1 week: state's week W value equals federal's
    # week W+1 value.
    week_w = datetime.date(2023, 10, 7)
    week_w1 = datetime.date(2023, 10, 14)
    state_weekly = pl.DataFrame({"week_end": [week_w], "value": [42.0]})
    federal_weekly = pl.DataFrame({"week_end": [week_w1], "value": [42.0]})

    out = align_pair(state_weekly, federal_weekly, lag_weeks=1)
    assert out.height == 1
    row = out.row(0, named=True)
    assert row["week_end"] == week_w
    assert row["value_state"] == pytest.approx(42.0)
    assert row["value_federal"] == pytest.approx(42.0)

    # Without the lag, they don't line up.
    out_no_lag = align_pair(state_weekly, federal_weekly, lag_weeks=0)
    assert out_no_lag.height == 0
