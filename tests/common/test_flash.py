"""Tests for the flash algorithm (flash.py). No Airflow, no Postgres.

The streams are small enough to check every expected value by hand.
"""

import datetime as dt
import math

import polars as pl
import pytest

from dags.common.pipeline.utils.flash import (
    FlashConfig,
    build_geo_avg,
    build_signal_counts,
    compute_stream_diffs,
    fold_extra_keys,
    rank_and_filter,
    score_against_groups,
    trim_to_common_frontier,
)


KEYS = ["signal", "geo_type", "geo_value"]


def _dates(start: str, count: int, step_days: int = 1) -> list[dt.date]:
    first = dt.date.fromisoformat(start)
    return [first + dt.timedelta(days=step_days * ii) for ii in range(count)]


# --- fold_extra_keys ----------------------------------------------------------


def test_fold_extra_keys_is_noop_with_no_extra_keys():
    df = pl.DataFrame({"signal": ["a", "b"], "value": [1.0, 2.0]})
    assert fold_extra_keys(df).equals(df)


def test_fold_extra_keys_composes_signal_and_keeps_original_columns():
    df = pl.DataFrame({"signal": ["s"], "age": ["65+"], "sex": ["f"], "value": [3.0]})
    out = fold_extra_keys(df, extra_key_cols=["age", "sex"])
    assert out["signal"].to_list() == ["s::65+::f"]
    assert out["age"].to_list() == ["65+"]


# --- trim_to_common_frontier ---------------------------------------------------


def test_trim_drops_dates_that_most_peers_have_not_reached():
    """Two of three states end on day 3 and one already has day 4. The hhs
    streams are other peers and keep their own frontier."""
    dates = _dates("2024-01-01", 5)
    rows = (
        [("s", "state", "a", day) for day in dates[:4]]
        + [("s", "state", "b", day) for day in dates[:4]]
        + [("s", "state", "c", day) for day in dates]
        + [("s", "hhs", "1", day) for day in dates]
    )
    df = pl.DataFrame(rows, schema=["signal", "geo_type", "geo_value", "time_value"], orient="row")
    out = trim_to_common_frontier(df, key_cols=KEYS, peer_cols=["signal", "geo_type"], time_col="time_value")
    newest = dict(out.group_by("geo_value").agg(pl.col("time_value").max()).rows())
    assert newest == {"a": dates[3], "b": dates[3], "c": dates[3], "1": dates[4]}
    assert out.columns == df.columns


# --- compute_stream_diffs ------------------------------------------------------


def test_stream_diffs_match_hand_computed_values():
    """Window 3 at the spike (index 5): the stream has 11 observed values that
    sum to 145 and the window [40, 10, 11] sums to 61, so the prediction is
    (145 - 61) / (11 - 3) = 10.5 and the offset-0 diff is (40 - 10.5) * ln(11)."""
    dates = _dates("2024-01-01", 12)
    values = [10.0, 12.0, 11.0, None, 9.0, 40.0, 10.0, 11.0, 9.0, 10.0, 12.0, 11.0]
    df = pl.DataFrame({"geo": ["a"] * 12, "date": dates, "value": values}).drop_nulls("value")

    diffs = compute_stream_diffs(df, key_cols=["geo"], time_col="date", value_col="value", windows=[3])

    spike = diffs.filter((pl.col("date") == dates[5]) & (pl.col("offset") == 0))
    assert spike["diff"].to_list() == pytest.approx([29.5 * math.log(11)])
    assert diffs["window_days"].unique().to_list() == [3]
    # A window does not start at the missing day.
    assert dates[3] not in diffs["date"].to_list()
    # A window that covers the missing day has a null diff at that offset.
    assert diffs.filter((pl.col("date") == dates[2]) & (pl.col("offset") == 1))["diff"].to_list() == [None]


def test_stream_diffs_treat_nan_as_missing():
    dates = _dates("2024-01-01", 6)
    values = [1.0, 2.0, float("nan"), 4.0, 5.0, 6.0]
    with_nan = pl.DataFrame({"geo": ["a"] * 6, "date": dates, "value": values})
    without = with_nan.filter(pl.col("value").is_not_nan())
    kwargs = {"key_cols": ["geo"], "time_col": "date", "value_col": "value", "windows": [1, 2]}
    sort_cols = ["window_days", "date", "offset"]
    diffs = compute_stream_diffs(with_nan, **kwargs).sort(sort_cols)
    assert diffs.equals(compute_stream_diffs(without, **kwargs).sort(sort_cols))
    assert diffs["diff"].is_nan().sum() == 0


def test_stream_diffs_never_put_the_last_step_in_a_window():
    dates = _dates("2024-01-01", 10)
    df = pl.DataFrame({"geo": ["a"] * 10, "date": dates, "value": [float(ii) for ii in range(10)]})
    diffs = compute_stream_diffs(df, key_cols=["geo"], time_col="date", value_col="value", windows=[1, 3])
    covered = diffs.with_columns((pl.col("date") + pl.duration(days=pl.col("offset"))).alias("covered"))
    assert covered["covered"].max() == dates[8]
    assert diffs.filter(pl.col("window_days") == 1)["date"].max() == dates[8]
    assert diffs.filter(pl.col("window_days") == 3)["date"].max() == dates[6]


def test_stream_diffs_on_a_weekly_grid():
    """With step_days=7 a window of 2 covers two weekly values, and
    window_days reports it as 14 days."""
    dates = _dates("2024-01-06", 6, step_days=7)
    df = pl.DataFrame({"geo": ["a"] * 6, "date": dates, "value": [10.0, 10.0, 30.0, 20.0, 10.0, 10.0]})
    diffs = compute_stream_diffs(df, key_cols=["geo"], time_col="date", value_col="value", windows=[2], step_days=7)

    assert diffs["window_days"].unique().to_list() == [14]
    window = diffs.filter(pl.col("date") == dates[2]).sort("offset")
    # Prediction without weeks 2 and 3: (90 - 50) / (6 - 2) = 10.
    assert window["diff"].to_list() == pytest.approx([20.0 * math.log(6), 10.0 * math.log(6)])


def test_stream_diffs_reject_dates_off_the_grid():
    dates = _dates("2024-01-06", 4, step_days=7)
    dates[2] += dt.timedelta(days=1)
    df = pl.DataFrame({"geo": ["a"] * 4, "date": dates, "value": [1.0] * 4})
    with pytest.raises(ValueError, match="off the 7-day grid"):
        compute_stream_diffs(df, key_cols=["geo"], time_col="date", value_col="value", windows=[1], step_days=7)


def test_stream_diffs_require_valid_windows():
    df = pl.DataFrame({"geo": ["a"], "date": _dates("2024-01-01", 1), "value": [1.0]})
    with pytest.raises(ValueError, match="windows must be non-empty"):
        compute_stream_diffs(df, key_cols=["geo"], time_col="date", value_col="value", windows=[])
    with pytest.raises(ValueError, match="must be >= 1"):
        compute_stream_diffs(df, key_cols=["geo"], time_col="date", value_col="value", windows=[0])


def test_stream_diffs_scale_with_the_weight_column():
    dates = _dates("2024-01-01", 5)
    df = pl.DataFrame(
        {
            "geo": ["a"] * 5 + ["b"] * 5,
            "date": dates + dates,
            "value": [10.0, 10.0, 20.0, 10.0, 10.0] * 2,
            "population": [100.0] * 5 + [10_000.0] * 5,
        }
    )
    diffs = compute_stream_diffs(
        df, key_cols=["geo"], time_col="date", value_col="value", windows=[1], weight_col="population"
    )
    spike = diffs.filter(pl.col("date") == dates[2]).sort("geo")["diff"].to_list()
    assert spike == pytest.approx([10.0 * math.log(5) * math.log(100), 10.0 * math.log(5) * math.log(10_000)])


# --- score_against_groups -------------------------------------------------------

def _diffs(rows: list[tuple[str, float | None]], *, geo_type: str = "state", offset: int = 0) -> pl.DataFrame:
    """One cell: each (geo, diff) is a stream on the same signal, window and date."""
    return pl.DataFrame(
        {
            "signal": ["s"] * len(rows),
            "geo_type": [geo_type] * len(rows),
            "geo_value": [geo for geo, _ in rows],
            "time_value": [dt.date(2024, 1, 1)] * len(rows),
            "window_days": [1] * len(rows),
            "offset": [offset] * len(rows),
            "diff": [diff for _, diff in rows],
        },
        schema_overrides={"diff": pl.Float64},
    )


def _groups(membership: dict[str, str], geo_type: str = "state") -> pl.DataFrame:
    return pl.DataFrame(
        {
            "geo_type": [geo_type] * len(membership),
            "geo_value": list(membership),
            "sibling_group": list(membership.values()),
        }
    )


def _scores(scored: pl.DataFrame) -> dict[str, float]:
    return dict(zip(scored["geo_value"].to_list(), scored["score"].to_list(), strict=True))


def test_margin_is_the_ratio_to_the_largest_other_group():
    """Group maxima: g1 = 9, g2 = 6, g3 = 2. a and b are in the leading group,
    so they face the runner-up g2: 9/6 and 3/6. c and e face the leader g1: 6/9 and 2/9."""
    diffs = _diffs([("a", 9.0), ("b", -3.0), ("c", 6.0), ("e", 2.0)])
    groups = _groups({"a": "g1", "b": "g1", "c": "g2", "e": "g3"})
    scored = score_against_groups(diffs, groups, key_cols=KEYS)
    margins = dict(zip(scored["geo_value"].to_list(), scored["margin"].to_list(), strict=True))
    assert margins == pytest.approx({"a": 1.5, "b": 0.5, "c": 6 / 9, "e": 2 / 9})


def test_scores_are_the_fraction_of_other_groups_beaten():
    """Group maxima: g1 = 9 (from a), g2 = 5 (from c), g3 = 2.
    a beats g2 and g3: 2/2. b (|−4|) beats only g3: 1/2. c beats g3: 1/2.
    d (1) beats no group: 0. e is its own group's maximum and beats none: 0."""
    diffs = _diffs([("a", 9.0), ("b", -4.0), ("c", 5.0), ("d", 1.0), ("e", 2.0)])
    groups = _groups({"a": "g1", "b": "g1", "c": "g2", "d": "g2", "e": "g3"})
    scored = score_against_groups(diffs, groups, key_cols=KEYS)
    assert _scores(scored) == {"a": 1.0, "b": 0.5, "c": 0.5, "d": 0.0, "e": 0.0}


def test_high_score_means_more_anomalous():
    """The stream with the largest deviation scores highest (the first port had this inverted)."""
    diffs = _diffs([("quiet1", 0.1), ("quiet2", 0.2), ("spike", 50.0)])
    groups = _groups({"quiet1": "g1", "quiet2": "g2", "spike": "g3"})
    scores = _scores(score_against_groups(diffs, groups, key_cols=KEYS))
    assert scores["spike"] == 1.0
    assert scores["spike"] > scores["quiet2"] > scores["quiet1"]


def test_a_tie_with_another_group_is_not_a_win():
    diffs = _diffs([("a", 3.0), ("b", 3.0)])
    scores = _scores(score_against_groups(diffs, _groups({"a": "g1", "b": "g2"}), key_cols=KEYS))
    assert scores == {"a": 0.0, "b": 0.0}


def test_cells_with_one_group_and_geos_without_a_group_are_not_scored():
    diffs = pl.concat(
        [
            _diffs([("a", 9.0), ("b", 1.0)]),
            _diffs([("hhs1", 9.0), ("hhs2", 1.0)], geo_type="hhs"),
            _diffs([("us", 9.0)], geo_type="nation"),
        ]
    )
    groups = pl.concat([_groups({"a": "g1", "b": "g2"}), _groups({"hhs1": "us", "hhs2": "us"}, geo_type="hhs")])
    scored = score_against_groups(diffs, groups, key_cols=KEYS)
    assert sorted(scored["geo_value"].to_list()) == ["a", "b"]


def test_score_is_the_mean_over_observed_offsets():
    """c is a quiet third group. a scores 1 then 1/2; its offset-2 diff is null
    and is left out of the mean. b scores 1/2, 1 and 1 (one other group left)."""
    diffs = pl.concat(
        [
            _diffs([("a", 9.0), ("b", 1.0), ("c", 0.5)], offset=0),
            _diffs([("a", 1.0), ("b", 9.0), ("c", 0.5)], offset=1),
            _diffs([("a", None), ("b", 9.0), ("c", 0.5)], offset=2),
        ]
    )
    scores = _scores(score_against_groups(diffs, _groups({"a": "g1", "b": "g2", "c": "g3"}), key_cols=KEYS))
    assert scores == {"a": 0.75, "b": pytest.approx(2.5 / 3), "c": 0.0}


def _cell_on(day: dt.date, signal: str = "s") -> pl.DataFrame:
    return _diffs([("a", 9.0), ("b", 1.0)]).with_columns(
        pl.lit(day).alias("time_value"), pl.lit(signal).alias("signal")
    )


def test_scoring_days_limits_scored_dates():
    """Window starts on days 1, 8 and 15. With scoring_days=14 a start is
    scored when it is less than 14 days before day 15: days 8 and 15."""
    days = _dates("2024-01-01", 3, step_days=7)
    scored = score_against_groups(
        pl.concat([_cell_on(day) for day in days]), _groups({"a": "g1", "b": "g2"}), key_cols=KEYS, scoring_days=14
    )
    assert sorted(scored["time_value"].unique().to_list()) == days[1:]


def test_scoring_days_counts_from_the_newest_date_of_each_signal():
    """The signal `late` ends 5 weeks before `s`. It is scored on its own newest date."""
    days = _dates("2024-01-01", 7, step_days=7)
    diffs = pl.concat([_cell_on(days[6]), _cell_on(days[0], "late"), _cell_on(days[1], "late")])
    scored = score_against_groups(diffs, _groups({"a": "g1", "b": "g2"}), key_cols=KEYS, scoring_days=7)
    assert scored.select("signal", "time_value").unique().sort("signal").rows() == [("late", days[1]), ("s", days[6])]


# --- rank_and_filter ------------------------------------------------------------


def _scored_rows(rows: list[tuple], *, window_days: int = 7) -> pl.DataFrame:
    """rows: (signal, geo_type, geo_value, score) or (..., score, margin), all on one date."""
    return pl.DataFrame(
        {
            "signal": [row[0] for row in rows],
            "geo_type": [row[1] for row in rows],
            "geo_value": [row[2] for row in rows],
            "time_value": [dt.date(2024, 1, 6)] * len(rows),
            "window_days": [window_days] * len(rows),
            "score": [row[3] for row in rows],
            "margin": [row[4] if len(row) > 4 else 1.0 for row in rows],
            "value": [1.0] * len(rows),
        }
    )


def test_rank_keeps_streams_above_the_threshold_best_geo_first():
    scored = _scored_rows(
        [("s1", "state", "pa", 1.0), ("s2", "state", "pa", 0.995), ("s1", "state", "oh", 0.999), ("s1", "state", "ny", 0.5)]
    )
    ranked = rank_and_filter(scored, stream_key_cols=KEYS, config=FlashConfig(score_threshold=0.99))
    assert list(zip(ranked["geo_value"], ranked["signal"], ranked["rank"], strict=True)) == [
        ("pa", "s1", 1),
        ("pa", "s2", 2),
        ("oh", "s1", 3),
    ]
    assert ranked["reviewed"].to_list() == [0, 0, 0]


def test_rank_orders_equal_scores_by_margin():
    """Most flagged rows tie at 1.0; the margin over the runner-up group decides."""
    scored = _scored_rows(
        [("s1", "state", "al", 1.0, 1.01), ("s1", "state", "wy", 1.0, 40.0), ("s2", "state", "al", 1.0, 3.0)]
    )
    ranked = rank_and_filter(scored, stream_key_cols=KEYS)
    assert list(zip(ranked["geo_value"], ranked["signal"], strict=True)) == [("wy", "s1"), ("al", "s2"), ("al", "s1")]


def test_rank_keeps_the_best_window_per_stream_and_date():
    scored = pl.concat(
        [_scored_rows([("s1", "state", "pa", 0.995)], window_days=7), _scored_rows([("s1", "state", "pa", 1.0)], window_days=14)]
    )
    ranked = rank_and_filter(scored, stream_key_cols=KEYS)
    assert ranked.select("window_days", "score").rows() == [(14, 1.0)]


def test_rank_caps_the_number_of_streams():
    scored = _scored_rows([("s1", "state", geo, 1.0) for geo in ("a", "b", "c", "d")])
    ranked = rank_and_filter(scored, stream_key_cols=KEYS, config=FlashConfig(max_streams=2))
    assert ranked["geo_value"].to_list() == ["a", "b"]


def test_rank_appends_a_backfill_row_for_unflagged_streams_in_backfill_geo_types():
    """al sorts first by name and has a higher score than oh, but it is not flagged, so it goes after pa."""
    scored = _scored_rows(
        [("s1", "state", "al", 0.9), ("s1", "state", "pa", 1.0), ("s1", "state", "oh", 0.2), ("s1", "county", "42003", 0.3)]
    )
    ranked = rank_and_filter(scored, stream_key_cols=KEYS, config=FlashConfig(backfill_geo_types=["state"]))
    assert ranked["geo_value"].to_list() == ["pa", "al", "oh"]


def test_rank_splices_one_insurance_row_per_block_of_ten():
    flagged = [("s1", "state", f"flag{ii:02d}", 1.0) for ii in range(25)]
    quiet = [("s1", "state", f"quiet{ii:02d}", 0.1) for ii in range(5)]
    config = FlashConfig(rng_seed=7)
    ranked = rank_and_filter(_scored_rows(flagged + quiet), stream_key_cols=KEYS, config=config)

    insurance = ranked.filter(pl.col("geo_value").str.starts_with("quiet"))
    assert ranked.height == 27
    assert ranked["rank"].to_list() == list(range(1, 28))
    # 25 streams give 2 insurance rows, one in each of the first two blocks, never first in a block.
    assert insurance.height == 2
    first, second = insurance["rank"].to_list()
    assert 2 <= first <= 9
    assert 12 <= second <= 20
    again = rank_and_filter(_scored_rows(flagged + quiet), stream_key_cols=KEYS, config=config)
    assert again.equals(ranked)


def test_insurance_rows_are_never_above_the_threshold():
    """max_streams cuts 10 of the 30 anomalous streams. They are not flagged,
    but they are not unremarkable, so they must not become insurance rows."""
    scored = _scored_rows(
        [("s1", "state", f"flag{ii:02d}", 1.0) for ii in range(30)]
        + [("s1", "state", f"quiet{ii:02d}", 0.1) for ii in range(5)]
    )
    for seed in range(20):
        ranked = rank_and_filter(scored, stream_key_cols=KEYS, config=FlashConfig(max_streams=20, rng_seed=seed))
        assert ranked.filter(pl.col("score") > 0.99).height == 20
        assert ranked.height == 22


def test_a_stream_is_listed_once_when_it_is_insurance_and_backfill():
    """Every quiet state is a backfill candidate and an insurance candidate."""
    scored = _scored_rows(
        [("s1", "state", f"flag{ii:02d}", 1.0) for ii in range(12)]
        + [("s1", "state", f"quiet{ii:02d}", 0.1) for ii in range(5)]
    )
    config = FlashConfig(backfill_geo_types=["state"], rng_seed=3)
    ranked = rank_and_filter(scored, stream_key_cols=KEYS, config=config)
    assert ranked.height == 17
    assert ranked.select(KEYS).is_duplicated().sum() == 0
    # One quiet row is inside the first block of 10; the other four are at the end.
    quiet_ranks = ranked.filter(pl.col("geo_value").str.starts_with("quiet"))["rank"].to_list()
    assert 2 <= quiet_ranks[0] <= 9
    assert quiet_ranks[1:] == [14, 15, 16, 17]


def test_rank_of_an_empty_frame_is_empty():
    scored = _scored_rows([("s1", "state", "pa", 0.2)])
    ranked = rank_and_filter(scored, stream_key_cols=KEYS)
    assert ranked.is_empty()
    assert {"rank", "reviewed"} <= set(ranked.columns)


# --- summary tables -------------------------------------------------------------


def test_summary_tables():
    ranked = _scored_rows([("s1", "state", "pa", 1.0), ("s2", "state", "pa", 0.5), ("s1", "state", "oh", 0.25)])
    geo_avg = build_geo_avg(ranked).sort("geo_value")
    assert geo_avg.rows() == [("state", "oh", 0.25), ("state", "pa", 0.75)]
    assert build_signal_counts(ranked).sort("signal").rows() == [("s1", 2), ("s2", 1)]
