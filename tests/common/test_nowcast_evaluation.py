"""Tests for nowcast evaluation data-transformation helpers.

Pure polars — no Airflow, no DB, no parquet files.
"""

from datetime import date, timedelta

import polars as pl
import pytest

from dags.common.pipeline.nowcast.evaluation import (
    JOIN_COLS,
    NULL_NOWCASTERS,
    REL_METRICS,
    build_fan_wide,
    build_scores,
    compute_coverage_data,
    compute_cross_geo_data,
    compute_cross_lag_data,
    compute_joint_over_time_data,
    compute_support_table,
    restrict_to_common_support,
    select_fan_pairs,
)

_D0 = date(2024, 1, 7)
_D1 = date(2024, 1, 14)
_D2 = date(2024, 1, 21)


def _raw_scores(
    nowcasters=("null", "mymodel"),
    artifact_id="abcd1234efgh5678",
    geos=(("state", "ca"), ("state", "tx")),
    horizons=(-1,),
    wis_val=2.0,
) -> pl.DataFrame:
    rows = []
    for nowcaster in nowcasters:
        for geo_type, geo_value in geos:
            for horizon in horizons:
                rows.append(
                    {
                        "nowcaster": nowcaster,
                        "artifact_id": artifact_id,
                        "signal": "hosp",
                        "report_time": _D0,
                        "reference_time": _D1,
                        "geo_type": geo_type,
                        "geo_value": geo_value,
                        "horizon": horizon,
                        "wis": wis_val,
                        "ae_median": wis_val,
                    }
                )
    return pl.DataFrame(rows)


def _config_lookup(*models: str) -> pl.DataFrame:
    return pl.DataFrame(
        [{"model": m, "config": f"cfg-{m}"} for m in models],
        schema={"model": pl.String, "config": pl.String},
    )


# ---------------------------------------------------------------------------
# build_scores
# ---------------------------------------------------------------------------


class TestBuildScores:
    def test_null_nowcaster_keeps_name(self):
        df = _raw_scores(nowcasters=("null",))
        out = build_scores(df)
        assert out["model"].to_list() == ["null", "null"]

    def test_real_nowcaster_gets_short_hash(self):
        df = _raw_scores(nowcasters=("mymodel",))
        out = build_scores(df)
        assert out.filter(pl.col("nowcaster") == "mymodel")["model"].to_list() == [
            "mymodel/abcd1234",
            "mymodel/abcd1234",
        ]

    def test_backfill_adds_missing_log_cols(self):
        df = _raw_scores(nowcasters=("null",))
        assert "log_wis" not in df.columns
        out = build_scores(df)
        assert "log_wis" in out.columns
        assert out["log_wis"].dtype == pl.Float64
        assert out["log_wis"].is_null().all()

    def test_backfill_preserves_existing_col(self):
        df = _raw_scores(nowcasters=("null",)).with_columns(log_wis=pl.lit(1.5))
        out = build_scores(df)
        assert out["log_wis"].to_list() == [1.5, 1.5]

    def test_geo_exclusion_removes_rows(self):
        df = _raw_scores()
        out = build_scores(df, exclude_geos=[("state", "ca")])
        assert "ca" not in out["geo_value"].to_list()
        assert "tx" in out["geo_value"].to_list()

    def test_empty_exclusion_list_passes_all(self):
        df = _raw_scores()
        out = build_scores(df, exclude_geos=[])
        assert len(out) == len(df)

    def test_none_exclusion_passes_all(self):
        df = _raw_scores()
        out = build_scores(df, exclude_geos=None)
        assert len(out) == len(df)


# ---------------------------------------------------------------------------
# compute_cross_lag_data — non-rel metric
# ---------------------------------------------------------------------------


class TestComputeCrossLagDataNonRel:
    def _scores_with_two_rows(self, wis_vals=(2.0, 4.0)):
        rows = [
            {
                "nowcaster": "mymodel",
                "artifact_id": "abcd1234",
                "model": "mymodel/abcd1234",
                "signal": "hosp",
                "report_time": _D0,
                "reference_time": _D1,
                "geo_type": "state",
                "geo_value": "ca",
                "horizon": -1,
                "wis": w,
                "ae_median": w,
                "log_wis": None,
            }
            for w in wis_vals
        ]
        return pl.DataFrame(rows)

    def test_mean_aggregation(self):
        df = self._scores_with_two_rows()
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_lag_data(df, "wis", "state", cfg, stat="mean")
        assert pytest.approx(out["val"][0]) == 3.0

    def test_median_aggregation(self):
        df = self._scores_with_two_rows()
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_lag_data(df, "wis", "state", cfg, stat="median")
        assert pytest.approx(out["val"][0]) == 3.0

    def test_lag_equals_negative_horizon(self):
        df = self._scores_with_two_rows()
        out = compute_cross_lag_data(df, "wis", "state", _config_lookup(), stat="mean")
        assert out["lag"].to_list() == [1]

    def test_config_join_populated(self):
        df = self._scores_with_two_rows()
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_lag_data(df, "wis", "state", cfg, stat="mean")
        assert out["config"].to_list() == ["cfg-mymodel/abcd1234"]

    def test_config_missing_gives_null(self):
        df = self._scores_with_two_rows()
        out = compute_cross_lag_data(df, "wis", "state", _config_lookup(), stat="mean")
        assert out["config"][0] is None

    def test_null_nowcaster_included_in_non_rel(self):
        # Non-rel metrics (wis, ae_median) include the null model so charts show the baseline.
        raw = _raw_scores()
        df = build_scores(raw)
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_lag_data(df, "wis", "state", cfg)
        assert "null" in out["model"].to_list()


def _make_combined_scores(model_geo_wis, null_geo_wis):
    """Build a scores DataFrame with model rows + null rows for rel-metric tests."""
    model_rows = [
        {
            "nowcaster": "mymodel", "artifact_id": "abcd1234",
            "model": "mymodel/abcd1234", "signal": "hosp",
            "report_time": _D0, "reference_time": _D1,
            "geo_type": "state", "geo_value": gv, "horizon": -1,
            "wis": wis, "ae_median": wis, "log_wis": None,
        }
        for gv, wis in model_geo_wis
    ]
    null_rows = [
        {
            "nowcaster": "null", "artifact_id": "null",
            "model": "null", "signal": "hosp",
            "report_time": _D0, "reference_time": _D1,
            "geo_type": "state", "geo_value": gv, "horizon": -1,
            "wis": wis, "ae_median": wis, "log_wis": None,
        }
        for gv, wis in null_geo_wis
    ]
    return pl.DataFrame(model_rows + null_rows)


# ---------------------------------------------------------------------------
# compute_cross_lag_data — rel metric, mean (pooled ratio)
# ---------------------------------------------------------------------------


class TestComputeCrossLagDataRelMean:
    def _make_data(self):
        return _make_combined_scores(
            model_geo_wis=[("ca", 1.0), ("tx", 2.0), ("ga", 5.0)],
            null_geo_wis=[("ca", 2.0), ("tx", 4.0)],
        )

    def test_pooled_ratio(self):
        scores = self._make_data()
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_lag_data(scores, "rel_wis", "state", cfg, stat="mean")
        # sum(1+2) / sum(2+4) = 3/6 = 0.5
        assert pytest.approx(out["val"][0]) == 0.5

    def test_unmatched_null_row_dropped(self):
        # null has a "ny" geo with no model counterpart; should be inner-joined away
        scores = _make_combined_scores(
            model_geo_wis=[("ca", 1.0), ("tx", 2.0)],
            null_geo_wis=[("ca", 2.0), ("tx", 4.0), ("ny", 10.0)],
        )
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_lag_data(scores, "rel_wis", "state", cfg, stat="mean")
        # ny null row is dropped; result = (1+2)/(2+4) = 0.5
        assert pytest.approx(out["val"][0]) == 0.5


# ---------------------------------------------------------------------------
# compute_cross_lag_data — rel metric, median
# ---------------------------------------------------------------------------


class TestComputeCrossLagDataRelMedian:
    def test_median_of_model_over_median_of_null(self):
        scores = _make_combined_scores(
            model_geo_wis=[("ca", 2.0), ("tx", 3.0), ("ga", 5.0)],
            null_geo_wis=[("ca", 4.0), ("tx", 6.0)],
        )
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_lag_data(scores, "rel_wis", "state", cfg, stat="median")
        # ga model row has no null match → dropped; median([2, 3]) / median([4, 6]) = 2.5/5.0 = 0.5
        assert pytest.approx(out["val"][0]) == 0.5

    def test_unmatched_null_row_dropped(self):
        scores = _make_combined_scores(
            model_geo_wis=[("ca", 2.0), ("tx", 3.0)],
            null_geo_wis=[("ca", 4.0), ("tx", 6.0), ("ny", 100.0)],
        )
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_lag_data(scores, "rel_wis", "state", cfg, stat="median")
        # ny null row dropped; median([2, 3]) / median([4, 6]) = 2.5/5.0 = 0.5
        assert pytest.approx(out["val"][0]) == 0.5

    def test_zero_null_row_excluded(self):
        # null_wis=0 rows are excluded before the join so they can't produce inf
        scores = _make_combined_scores(
            model_geo_wis=[("ca", 2.0)],
            null_geo_wis=[("ca", 0.0)],
        )
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_lag_data(scores, "rel_wis", "state", cfg, stat="median")
        assert out.is_empty()


# ---------------------------------------------------------------------------
# compute_cross_geo_data
# ---------------------------------------------------------------------------


class TestComputeCrossGeoData:
    def _scores(self, vals=(1.0, 2.0, 3.0)):
        rows = [
            {
                "nowcaster": "mymodel",
                "model": "mymodel/abcd1234",
                "geo_type": "state",
                "geo_value": "ca",
                "wis": v,
                "log_wis": None,
            }
            for v in vals
        ]
        return pl.DataFrame(rows)

    def test_non_rel_mean_std(self):
        df = self._scores()
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_geo_data(df, "wis", "state", cfg)
        assert pytest.approx(out["mean_val"][0]) == 2.0
        assert out["std_val"][0] == pytest.approx(1.0)

    def test_config_populated(self):
        df = self._scores()
        cfg = _config_lookup("mymodel/abcd1234")
        out = compute_cross_geo_data(df, "wis", "state", cfg)
        assert out["config"].to_list() == ["cfg-mymodel/abcd1234"]

    def _rel_rows(self, model_ted_wis, null_ted_wis):
        model_rows = [
            {
                "nowcaster": "mymodel", "model": "mymodel/abcd1234",
                "signal": "hosp", "report_time": _D0,
                "reference_time": ted, "geo_type": "state", "geo_value": "ca",
                "wis": wis, "log_wis": None,
            }
            for ted, wis in model_ted_wis
        ]
        null_rows = [
            {
                "nowcaster": "null", "model": "null",
                "signal": "hosp", "report_time": _D0,
                "reference_time": ted, "geo_type": "state", "geo_value": "ca",
                "wis": wis, "log_wis": None,
            }
            for ted, wis in null_ted_wis
        ]
        return pl.DataFrame(model_rows + null_rows)

    def test_rel_pooled_ratio(self):
        df = self._rel_rows(
            model_ted_wis=[(_D1, 1.0), (_D2, 2.0)],
            null_ted_wis=[(_D1, 2.0), (_D2, 4.0)],
        )
        out = compute_cross_geo_data(df, "rel_wis", "state", _config_lookup("mymodel/abcd1234"))
        # sum(1+2) / sum(2+4) = 3/6 = 0.5
        assert pytest.approx(out["mean_val"][0]) == 0.5

    def test_rel_unmatched_model_row_dropped(self):
        # model has D2 row with no null counterpart → inner join drops it
        df = self._rel_rows(
            model_ted_wis=[(_D1, 1.0), (_D2, 99.0)],
            null_ted_wis=[(_D1, 2.0)],
        )
        out = compute_cross_geo_data(df, "rel_wis", "state", _config_lookup("mymodel/abcd1234"))
        # only D1 survives: sum(1) / sum(2) = 0.5
        assert pytest.approx(out["mean_val"][0]) == 0.5

    def test_rel_unmatched_null_row_dropped(self):
        # null has D2 row with no model counterpart → inner join drops it
        df = self._rel_rows(
            model_ted_wis=[(_D1, 1.0)],
            null_ted_wis=[(_D1, 2.0), (_D2, 100.0)],
        )
        out = compute_cross_geo_data(df, "rel_wis", "state", _config_lookup("mymodel/abcd1234"))
        # only D1 survives: sum(1) / sum(2) = 0.5
        assert pytest.approx(out["mean_val"][0]) == 0.5


# ---------------------------------------------------------------------------
# compute_coverage_data
# ---------------------------------------------------------------------------


class TestComputeCoverageData:
    def _coverage(self):
        return pl.DataFrame(
            [
                {
                    "model": "m",
                    "signal": "hosp",
                    "geo_type": "state",
                    "geo_value": "ca",
                    "horizon": -1,
                    "quantile_level": 0.5,
                    "empirical_coverage": ec,
                    "n_obs": 100,
                }
                for ec in (0.8, 0.6)
            ]
        )

    def test_empty_returns_correct_schemas(self):
        global_cov, ace = compute_coverage_data(pl.DataFrame(), _config_lookup(), "state")
        assert global_cov.is_empty()
        assert ace.is_empty()
        assert "global_coverage" in global_cov.columns
        assert "ace" in ace.columns

    def test_global_coverage_weighted_average(self):
        cfg = _config_lookup("m")
        global_cov, _ = compute_coverage_data(self._coverage(), cfg, "state")
        row = global_cov.filter(pl.col("model") == "m")
        assert pytest.approx(row["global_coverage"][0]) == 0.7
        assert row["total_obs"][0] == 200

    def test_ace_calculation(self):
        cov = pl.DataFrame(
            [
                {
                    "model": "m",
                    "signal": "hosp",
                    "geo_type": "state",
                    "geo_value": "ca",
                    "horizon": -1,
                    "quantile_level": 0.8,
                    "empirical_coverage": 0.9,
                    "n_obs": 50,
                }
            ]
        )
        _, ace = compute_coverage_data(cov, _config_lookup("m"), "state")
        assert pytest.approx(ace["ace"][0]) == 0.1

    def test_multi_geo_produces_separate_rows(self):
        cov = pl.DataFrame(
            [
                {
                    "model": "m",
                    "signal": "hosp",
                    "geo_type": "state",
                    "geo_value": gv,
                    "horizon": -1,
                    "quantile_level": 0.5,
                    "empirical_coverage": 0.6,
                    "n_obs": 10,
                }
                for gv in ("ca", "tx")
            ]
        )
        _, ace = compute_coverage_data(cov, _config_lookup("m"), "state")
        assert ace["geo_value"].n_unique() == 2


# ---------------------------------------------------------------------------
# build_fan_wide
# ---------------------------------------------------------------------------


class TestBuildFanWide:
    def _preds(self, quantile_levels=(0.05, 0.50, 0.95)):
        rows = []
        for ql in quantile_levels:
            rows.append(
                {
                    "report_time": _D0,
                    "geo_value": "ca",
                    "signal": "hosp",
                    "reference_time": _D1,
                    "quantile_level": ql,
                    "value": 10.0 * ql,
                    "true_value": 5.0,
                    "as_of_value": 4.5,
                    "mean_rwis": 0.8,
                }
            )
        return pl.DataFrame(rows)

    def test_pivot_creates_quantile_columns(self):
        out = build_fan_wide(self._preds(), pl.DataFrame())
        assert "q05" in out.columns
        assert "q50" in out.columns
        assert "q95" in out.columns

    def test_quantile_column_naming_pads(self):
        out = build_fan_wide(self._preds(quantile_levels=(0.05,)), pl.DataFrame())
        assert "q05" in out.columns
        assert "q5" not in out.columns

    def test_empty_context_returns_wide(self):
        out = build_fan_wide(self._preds(), pl.DataFrame())
        assert not out.is_empty()

    def test_context_rows_have_null_quantiles(self):
        context = pl.DataFrame(
            [
                {
                    "report_time": _D0,
                    "geo_value": "ca",
                    "signal": "hosp",
                    "reference_time": _D2,
                    "true_value": 6.0,
                    "as_of_value": 5.5,
                }
            ]
        )
        out = build_fan_wide(self._preds(), context)
        ctx_row = out.filter(pl.col("reference_time") == _D2)
        assert not ctx_row.is_empty()
        assert ctx_row["q50"][0] is None

    def test_context_duplicate_not_added(self):
        context = pl.DataFrame(
            [
                {
                    "report_time": _D0,
                    "geo_value": "ca",
                    "signal": "hosp",
                    "reference_time": _D1,  # same as preds row
                    "true_value": 99.0,
                    "as_of_value": 99.0,
                }
            ]
        )
        out = build_fan_wide(self._preds(), context)
        d1_rows = out.filter(pl.col("reference_time") == _D1)
        assert len(d1_rows) == 1

    def test_empty_preds_returns_empty(self):
        out = build_fan_wide(pl.DataFrame(), pl.DataFrame())
        assert out.is_empty()


# ---------------------------------------------------------------------------
# select_fan_pairs
# ---------------------------------------------------------------------------


class TestSelectFanPairs:
    def _base_data(self, n_origins=5, col="mean_rwis"):
        origins = [_D0 + timedelta(weeks=ii) for ii in range(n_origins)]
        pair_rank = pl.DataFrame(
            {
                "report_time": origins,
                "mean_rwis": [float(ii) for ii in range(n_origins)],
                "mean_wis": [float(ii) for ii in range(n_origins)],
                "mean_ae": [float(ii) for ii in range(n_origins)],
                "max_abs_revision": [float(ii) for ii in range(n_origins)],
            }
        )
        per_geo_rank = pl.DataFrame(
            {
                "report_time": origins,
                "geo_value": ["ca"] * n_origins,
                "geo_rwis": [float(ii) for ii in range(n_origins)],
                "mean_wis": [float(ii) for ii in range(n_origins)],
                "mean_ae": [float(ii) for ii in range(n_origins)],
            }
        )
        available_pairs = pl.DataFrame({"report_time": origins, "geo_value": ["ca"] * n_origins})
        revision_by_pair = pl.DataFrame(
            {
                "report_time": origins,
                "geo_value": ["ca"] * n_origins,
                "max_abs_revision": [float(ii) for ii in range(n_origins)],
            }
        )
        return pair_rank, per_geo_rank, available_pairs, revision_by_pair

    def test_returns_at_most_nn(self):
        pair_rank, per_geo_rank, available_pairs, revision = self._base_data(5)
        out = select_fan_pairs(pair_rank, per_geo_rank, available_pairs, revision, "mean_rwis", nn=2)
        assert len(out) <= 2

    def test_min_gap_days_enforced(self):
        # origins spaced 7 days apart; require 28-day gap → only every 4th selected
        pair_rank, per_geo_rank, available_pairs, revision = self._base_data(10)
        out = select_fan_pairs(
            pair_rank, per_geo_rank, available_pairs, revision, "mean_rwis", nn=2, min_gap_days=28
        )
        assert len(out) == 2
        dates = out["report_time"].to_list()
        assert abs((dates[1] - dates[0]).days) >= 28

    def test_descending_selects_highest_first(self):
        pair_rank, per_geo_rank, available_pairs, revision = self._base_data(5)
        out = select_fan_pairs(
            pair_rank, per_geo_rank, available_pairs, revision, "mean_rwis", descending=True, nn=1
        )
        best = pair_rank.sort("mean_rwis", descending=True)["report_time"][0]
        assert out["report_time"][0] == best

    def test_unavailable_pair_skipped(self):
        pair_rank, per_geo_rank, _, revision = self._base_data(3)
        # make only the third origin available
        available_pairs = pl.DataFrame(
            {"report_time": [_D0 + timedelta(weeks=2)], "geo_value": ["ca"]}
        )
        out = select_fan_pairs(pair_rank, per_geo_rank, available_pairs, revision, "mean_rwis", nn=2)
        assert len(out) == 1
        assert out["report_time"][0] == _D0 + timedelta(weeks=2)

    def test_empty_available_pairs_returns_empty(self):
        pair_rank, per_geo_rank, _, revision = self._base_data(3)
        empty_pairs = pl.DataFrame({"report_time": [], "geo_value": []}).cast(
            {"report_time": pl.Date, "geo_value": pl.String}
        )
        out = select_fan_pairs(pair_rank, per_geo_rank, empty_pairs, revision, "mean_rwis", nn=2)
        assert out.is_empty()
        assert "report_time" in out.columns
        assert "geo_value" in out.columns


# ---------------------------------------------------------------------------
# restrict_to_common_support / compute_support_table
# ---------------------------------------------------------------------------


def _support_row(model, geo_value, horizon, wis=1.0):
    return {
        "model": model,
        "signal": "hosp",
        "report_time": _D0,
        "reference_time": _D0 + timedelta(weeks=horizon),
        "geo_type": "state",
        "geo_value": geo_value,
        "horizon": horizon,
        "wis": wis,
    }


class TestCommonSupport:
    # Lag 1: null and both models; model b has no tx row. Lag 2: null and model a only.
    _SCORES = pl.DataFrame([
        _support_row("null", "ca", -1),
        _support_row("null", "tx", -1),
        _support_row("a", "ca", -1),
        _support_row("a", "tx", -1),
        _support_row("b", "ca", -1),
        _support_row("null", "ca", -2),
        _support_row("null", "tx", -2),
        _support_row("a", "ca", -2),
        _support_row("a", "tx", -2),
        _support_row("b", "tx", -2, wis=None),
    ])

    def test_keeps_keys_that_every_model_at_the_lag_has(self):
        result = restrict_to_common_support(self._SCORES)
        lag_one = result.filter(pl.col("horizon") == -1)
        assert sorted(set(lag_one["geo_value"])) == ["ca"]
        assert lag_one.height == 3

    def test_model_without_scores_at_a_lag_does_not_limit_it(self):
        result = restrict_to_common_support(self._SCORES)
        lag_two = result.filter(pl.col("horizon") == -2)
        assert sorted(lag_two["model"].to_list()) == ["a", "a", "null", "null"]

    def test_support_table_counts(self):
        compared = restrict_to_common_support(self._SCORES)
        table = compute_support_table(self._SCORES, compared, "state")
        rows = {(row["model"], row["lag"]): row for row in table.iter_rows(named=True)}
        assert rows[("a", 1)]["n_scored"] == 2
        assert rows[("a", 1)]["n_compared"] == 1
        assert rows[("a", 1)]["pct_compared"] == 50.0
        assert rows[("a", 2)]["n_compared"] == 2
        assert ("b", 2) not in rows
