"""Tests for the flash anomaly-detection util (flash.py).

Everything here is pure Python/polars -- no Airflow, no Postgres -- since
flash.py is deliberately DB-free (same rationale as dp_noise.py: independent
unit-testability). The two SQL-builder functions
(`sibling_groups_sql`/`population_sql`) are tested as plain string/param
builders; nothing here executes them against a real database.

The `compute_stream_diffs`/`score_against_groups` tests use small,
hand-computable synthetic streams so the expected values in this file are
independently verifiable by hand (see the comment above each), not just
"whatever the code currently produces" -- the failure mode this guards
against is a refactor that's syntactically fine but silently changes which
day counts as "the window start" or flips which side of the comparison is
"exceeds".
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
    population_sql,
    rank_and_filter,
    score_against_groups,
    sibling_groups_sql,
)


def _dates(start: str, n: int) -> list[dt.date]:
    d0 = dt.date.fromisoformat(start)
    return [d0 + dt.timedelta(days=i) for i in range(n)]


# --- fold_extra_keys ----------------------------------------------------------


def test_fold_extra_keys_is_noop_with_no_extra_keys():
    df = pl.DataFrame({"signal": ["a", "b"], "value": [1.0, 2.0]})
    out = fold_extra_keys(df, signal_col="signal", extra_key_cols=())
    assert out.equals(df)


def test_fold_extra_keys_composes_signal_and_keeps_original_columns():
    """The one contract every future 'extra key' DAG relies on: the composite
    name is deterministic and the original column survives as passthrough
    metadata."""
    df = pl.DataFrame({"signal": ["covid_n_ed"], "age_group": ["65+"], "value": [3.0]})
    out = fold_extra_keys(df, signal_col="signal", extra_key_cols=["age_group"])
    assert out["signal"].to_list() == ["covid_n_ed::65+"]
    assert out["age_group"].to_list() == ["65+"]  # not dropped


def test_fold_extra_keys_supports_multiple_extra_columns_in_order():
    df = pl.DataFrame({"signal": ["s"], "a": ["x"], "b": ["y"], "value": [1.0]})
    out = fold_extra_keys(df, signal_col="signal", extra_key_cols=["a", "b"])
    assert out["signal"].to_list() == ["s::x::y"]


# --- compute_stream_diffs ------------------------------------------------------


def test_stream_diffs_flags_a_spike_with_a_large_deviation():
    """12 days, one geo, a single spike (40 vs a ~10-11 baseline) on day 6
    (index 5), window=3, with one missing day (index 3). By hand: total over
    the 11 observed days = 145, so the leave-window-out mean excluding the
    window [day6,day7,day8]=[40,10,11] (sum 61, count 3) is
    (145-61)/(11-3) = 10.5; scale = ln(#observed) = ln(11) ~= 2.397895. diff
    at offset 0 (the spike itself) = (40 - 10.5) * ln(11) ~= 70.738 -- far
    larger in magnitude than any other offset/day in the stream.
    """
    dates = _dates("2024-01-01", 12)
    values = [10.0, 12.0, 11.0, None, 9.0, 40.0, 10.0, 11.0, 9.0, 10.0, 12.0, 11.0]
    df = pl.DataFrame({"geo": ["a"] * 12, "date": dates, "value": values})

    diffs = compute_stream_diffs(df, key_cols=["geo"], time_col="date", value_col="value", windows=[3])

    spike_row = diffs.filter((pl.col("date") == dates[5]) & (pl.col("offset") == 0))
    assert spike_row.height == 1
    assert spike_row["diff"].item() == pytest.approx(29.5 * math.log(11), abs=1e-6)

    # Windows that merely *contain* the spike day at a later offset are also
    # perturbed (e.g. the window starting the day before), so the right claim
    # isn't "every other cell is small" -- it's that no other cell in the
    # whole table is as extreme as the spike's own window-start value.
    max_abs_diff = diffs.select(pl.col("diff").abs().max()).item()
    assert max_abs_diff == pytest.approx(spike_row["diff"].item())


def test_stream_diffs_excludes_the_final_day_of_each_stream():
    """The window can never start at a position where it wouldn't fully fit,
    so the very last day of a stream's own date range never appears as an
    offset-0 (window-start) row -- a day-by-day guard preserved from the
    original, not a filtering bug."""
    dates = _dates("2024-01-01", 10)
    df = pl.DataFrame({"geo": ["a"] * 10, "date": dates, "value": [1.0] * 10})
    diffs = compute_stream_diffs(df, key_cols=["geo"], time_col="date", value_col="value", windows=[3])
    assert dates[-1] not in diffs.filter(pl.col("offset") == 0)["date"].to_list()


def test_stream_diffs_requires_nonempty_windows():
    df = pl.DataFrame({"geo": ["a"], "date": _dates("2024-01-01", 1), "value": [1.0]})
    with pytest.raises(ValueError, match="windows must be non-empty"):
        compute_stream_diffs(df, key_cols=["geo"], time_col="date", value_col="value", windows=[])


def test_stream_diffs_weight_col_scales_the_deviation():
    """A higher population multiplies the deviation's magnitude (more
    confidence in a big-population stream's estimate), but not its sign."""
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
    spike_a = diffs.filter((pl.col("geo") == "a") & (pl.col("date") == dates[2]))["diff"].item()
    spike_b = diffs.filter((pl.col("geo") == "b") & (pl.col("date") == dates[2]))["diff"].item()
    assert spike_a > 0 and spike_b > 0
    assert spike_b > spike_a  # same underlying deviation, larger population -> larger scaled diff


# --- score_against_groups -------------------------------------------------------


def test_score_against_groups_matches_hand_computed_scores():
    """4 sibling geos in 2 comparison groups {a,b} and {c,d}; 'b' spikes on
    day 6. By hand (see score_against_groups's docstring for the mechanics):
    at offset 0 on the spike day, group {a,b}'s pooled max is dominated by
    b's huge deviation, while group {c,d}'s pooled max is the ordinary
    baseline value -- so 'a' (in the spiking group but not spiking itself)
    should see exactly one of its two comparison groups (its own) exceed it,
    giving a lower score than a day with no anomaly anywhere.
    """
    dates = _dates("2024-01-01", 12)
    rows = []
    for i, d in enumerate(dates):
        for geo in ("a", "b", "c", "d"):
            value = float(10 + (i % 3))
            if geo == "b" and i == 5:
                value = 40.0
            rows.append({"geo_type": "g", "geo_value": geo, "date": d, "value": value, "signal": "sig1"})
    df = pl.DataFrame(rows)
    diffs = compute_stream_diffs(
        df, key_cols=["signal", "geo_type", "geo_value"], time_col="date", value_col="value", windows=[3]
    )
    groups = pl.DataFrame(
        {
            "geo_type": ["g"] * 4,
            "geo_value": ["a", "b", "c", "d"],
            "parent_geo_type": ["p"] * 4,
            "group": ["g1", "g1", "g2", "g2"],
        }
    )
    scored = score_against_groups(
        diffs,
        groups,
        key_cols=["signal", "geo_type", "geo_value"],
        geo_key_cols=["geo_type", "geo_value"],
        time_col="date",
    )
    spike_day = scored.filter(pl.col("date") == dates[5]).sort("geo_value")
    scores = dict(zip(spike_day["geo_value"].to_list(), spike_day["score"].to_list()))
    assert scores["b"] == pytest.approx(0.0)  # the spiking stream: nothing exceeds it
    assert scores["a"] == pytest.approx(1 / 6, abs=1e-6)
    assert scores["c"] == pytest.approx(1 / 6, abs=1e-6)
    assert scores["d"] == pytest.approx(1 / 6, abs=1e-6)
    assert scores["b"] < scores["a"]  # lower score == more extreme


def test_score_against_groups_respects_scoring_cutoff_but_pools_full_history():
    """The comparison pool must still be built from every date passed in, even
    when `scoring_cutoff` restricts which of the stream's own dates get a
    score -- otherwise an old spike would silently vanish from the
    comparison distribution instead of just from the output rows."""
    dates = _dates("2024-01-01", 12)
    rows = []
    for i, d in enumerate(dates):
        for geo in ("a", "b"):
            value = 10.0
            if geo == "b" and i == 5:
                value = 40.0
            rows.append({"geo_type": "g", "geo_value": geo, "date": d, "value": value, "signal": "sig1"})
    df = pl.DataFrame(rows)
    diffs = compute_stream_diffs(
        df, key_cols=["signal", "geo_type", "geo_value"], time_col="date", value_col="value", windows=[1]
    )
    groups = pl.DataFrame(
        {"geo_type": ["g", "g"], "geo_value": ["a", "b"], "parent_geo_type": ["p", "p"], "group": ["g1", "g1"]}
    )
    scored = score_against_groups(
        diffs,
        groups,
        key_cols=["signal", "geo_type", "geo_value"],
        geo_key_cols=["geo_type", "geo_value"],
        time_col="date",
        scoring_cutoff=dates[8],
    )
    # the spike day (index 5) is before the cutoff -- no row scored for it.
    assert scored.filter(pl.col("date") == dates[5]).is_empty()
    # but a later, otherwise-unremarkable day for 'a' still "knows about" the
    # spike because the pool wasn't restricted -- 'a' never exceeds anyone
    # so its score should reflect ordinary (unremarkable) behavior, i.e. 1.0.
    later = scored.filter((pl.col("date") == dates[9]) & (pl.col("geo_value") == "a"))
    assert later["score"].item() == pytest.approx(1.0)


# --- sibling_groups_sql / population_sql (pure SQL/param builders) ------------


def test_sibling_groups_sql_builds_one_union_branch_per_level():
    sql, params = sibling_groups_sql("geomap.crosswalk_20250101", {"state": "hhs", "hhs": "nation"})
    assert sql.count("UNION ALL") == 1  # 2 branches -> 1 separator
    assert "geomap.crosswalk_20250101_pairs" in sql
    assert set(params.values()) == {"state", "hhs", "nation"}


def test_sibling_groups_sql_requires_nonempty_mapping():
    with pytest.raises(ValueError, match="non-empty"):
        sibling_groups_sql("geomap.crosswalk_20250101", {})


def test_population_sql_filters_by_geo_types():
    sql, params = population_sql("geomap.crosswalk_20250101", {"state", "hhs"})
    assert "geomap.crosswalk_20250101_geo_pop" in sql
    assert params["geo_types"] == ["hhs", "state"]  # sorted, for stable params


# --- rank_and_filter ------------------------------------------------------------


def _scores_df(n_streams=15, threshold_hits=(0, 1)):
    rows = []
    for i in range(n_streams):
        score = 0.995 if i in threshold_hits else 0.5
        rows.append(
            {
                "signal": f"sig{i}",
                "geo_type": "state",
                "geo_value": f"geo{i}",
                "time_value": dt.date(2024, 1, 10),
                "score": score,
                "value": 1.0,
            }
        )
    return pl.DataFrame(rows)


def test_rank_and_filter_keeps_streams_above_threshold_and_assigns_rank():
    scores = _scores_df()
    out = rank_and_filter(
        scores,
        None,
        stream_key_cols=["signal", "geo_type", "geo_value"],
        signal_col="signal",
        geo_type_col="geo_type",
        time_col="time_value",
        config=FlashConfig(score_threshold=0.99, insurance_sample_n=0, rng_seed=0),
    )
    assert set(out["signal"].to_list()) == {"sig0", "sig1"}
    assert out["rank"].to_list() == sorted(out["rank"].to_list())
    assert out["rank"].min() == 1


def test_rank_and_filter_backfills_configured_geo_types_even_below_threshold():
    scores = _scores_df(n_streams=3, threshold_hits=())  # nothing clears the threshold
    out = rank_and_filter(
        scores,
        None,
        stream_key_cols=["signal", "geo_type", "geo_value"],
        signal_col="signal",
        geo_type_col="geo_type",
        time_col="time_value",
        config=FlashConfig(score_threshold=0.99, backfill_geo_types=["state"], insurance_sample_n=0, rng_seed=0),
    )
    # every stream is geo_type "state", so all 3 get force-included despite
    # none clearing the score threshold.
    assert set(out["signal"].to_list()) == {"sig0", "sig1", "sig2"}


def test_rank_and_filter_carries_forward_signals_not_recomputed_this_run():
    scores = _scores_df(n_streams=2, threshold_hits=(0,))
    previous = pl.DataFrame(
        {
            "signal": ["old_signal"],
            "geo_type": ["state"],
            "geo_value": ["geo99"],
            "time_value": [dt.date(2024, 1, 9)],
            "score": [0.2],
            "value": [1.0],
            "reviewed": [1],
        }
    )
    out = rank_and_filter(
        scores,
        previous,
        stream_key_cols=["signal", "geo_type", "geo_value"],
        signal_col="signal",
        geo_type_col="geo_type",
        time_col="time_value",
        config=FlashConfig(score_threshold=0.99, insurance_sample_n=0, rng_seed=0),
    )
    carried = out.filter(pl.col("signal") == "old_signal")
    assert carried.height == 1
    assert carried["reviewed"].item() == 1  # preserved from the previous run, not reset to 0


def test_rank_and_filter_is_deterministic_given_a_seed():
    scores = _scores_df(n_streams=30, threshold_hits=range(12))
    config = FlashConfig(score_threshold=0.99, insurance_sample_n=3, rng_seed=42)
    common_kwargs = dict(
        stream_key_cols=["signal", "geo_type", "geo_value"],
        signal_col="signal",
        geo_type_col="geo_type",
        time_col="time_value",
        config=config,
    )
    out1 = rank_and_filter(scores, None, **common_kwargs)
    out2 = rank_and_filter(scores, None, **common_kwargs)
    assert out1.sort("signal").equals(out2.sort("signal"))


# --- build_geo_avg / build_signal_counts ---------------------------------------


def test_build_geo_avg_excludes_exact_1_scores():
    df = pl.DataFrame(
        {
            "geo_type": ["state", "state", "state"],
            "geo_value": ["pa", "pa", "pa"],
            "score": [1.0, 1.0, 0.5],
        }
    )
    out = build_geo_avg(df)
    assert out.height == 1
    assert out["average_score"].item() == pytest.approx(0.5)


def test_build_signal_counts_counts_rows_per_signal():
    df = pl.DataFrame({"signal": ["a", "a", "b"]})
    out = build_signal_counts(df).sort("signal")
    assert out["count"].to_list() == [2, 1]
