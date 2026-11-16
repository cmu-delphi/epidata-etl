"""Tests for nowcast evaluation assembly helpers.

Most tests are pure (no database) — they exercise the polars transform
functions extracted from the render_evaluation_notebook task.
The ``read_null_scores`` tests need the local postgres and skip without it.
"""

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from dags.common.pipeline.nowcast.scoring_exclusions import compared_rows_clause
from dags.common.pipeline.nowcast.assemble_evaluation import (
    asof_join_versioned,
    build_context_dates,
    build_coverage_from_preds,
    build_fan_predictions,
    compute_pair_scores,
    compute_revision_ranks,
    compute_supplemental_ranks,
    merge_score_frames,
    read_null_scores,
    select_fan_pairs,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_BASE_JOIN_COLS = ["signal", "report_time", "reference_time", "geo_type", "geo_value"]


def _score_row(
    *,
    nowcaster="model_a",
    artifact_id="abc12345",
    signal="flu_hosp",
    report_time=date(2024, 1, 10),
    reference_time=date(2024, 1, 3),
    horizon=-1,
    geo_type="state",
    geo_value="ca",
    wis=2.0,
    ae_median=3.0,
    null_data_available=None,
    log_wis=None,
    l1_calibration=None,
) -> dict:
    return {
        "nowcaster": nowcaster,
        "artifact_id": artifact_id,
        "signal": signal,
        "report_time": report_time,
        "reference_time": reference_time,
        "horizon": horizon,
        "geo_type": geo_type,
        "geo_value": geo_value,
        "wis": wis,
        "ae_median": ae_median,
        "null_data_available": null_data_available,
        "log_wis": log_wis,
        "l1_calibration": l1_calibration,
    }


def _null_score_frame(
    *,
    nowcaster="null",
    artifact_id="null",
    wis=5.0,
    log_wis=1.0,
) -> pl.DataFrame:
    return pl.DataFrame({
        "nowcaster": [nowcaster],
        "artifact_id": [artifact_id],
        "signal": ["flu_hosp"],
        "report_time": [date(2024, 1, 10)],
        "reference_time": [date(2024, 1, 3)],
        "horizon": [-1],
        "geo_type": ["state"],
        "geo_value": ["ca"],
        "wis": [wis],
        "ae_median": [wis],
        "l1_calibration": [None],
        "log_wis": [log_wis],
        "null_data_available": [True],
    })


def _model_score_frame() -> pl.DataFrame:
    return pl.DataFrame([
        _score_row(horizon=-1, wis=2.0, ae_median=3.0),
        _score_row(horizon=-2, wis=3.0, ae_median=4.0),
    ])


# ---------------------------------------------------------------------------
# merge_score_frames
# ---------------------------------------------------------------------------


class TestMergeScoreFrames:
    def test_model_only_returns_unchanged(self):
        model = _model_score_frame()
        result = merge_score_frames(model, None, None)
        assert result.shape == model.shape

    def test_model_plus_zero_null_concatenates(self):
        model = _model_score_frame()
        zero = _null_score_frame()
        result = merge_score_frames(model, zero, None)
        assert len(result) == len(model) + len(zero)
        assert set(result["nowcaster"].unique().to_list()) == {"model_a", "null"}

    def test_both_nulls_concatenates(self):
        model = _model_score_frame()
        zero = _null_score_frame(wis=4.0, log_wis=2.0)
        ff = _null_score_frame(nowcaster="null_fill_forward", wis=8.0, log_wis=4.0)
        result = merge_score_frames(model, zero, ff)
        assert set(result["nowcaster"].unique().to_list()) == {"model_a", "null", "null_fill_forward"}

    def test_ff_without_zero_still_concatenates(self):
        model = _model_score_frame()
        ff = _null_score_frame(nowcaster="null_fill_forward", wis=8.0)
        result = merge_score_frames(model, None, ff)
        assert len(result) == len(model) + 1


# ---------------------------------------------------------------------------
# asof_join_versioned
# ---------------------------------------------------------------------------


class TestAsofJoinVersioned:
    def _versioned(self, rows) -> pl.DataFrame:
        return pl.DataFrame(rows, schema={
            "signal": pl.String, "reference_time": pl.Date,
            "geo_type": pl.String, "geo_value": pl.String,
            "value": pl.Float64, "rts": pl.Date,
        })

    def test_picks_most_recent_rts_before_origin(self):
        versioned = self._versioned([
            ("flu_hosp", date(2024, 1, 3), "state", "ca", 95.0, date(2024, 1, 5)),
            ("flu_hosp", date(2024, 1, 3), "state", "ca", 100.0, date(2024, 1, 12)),
        ])
        query = pl.DataFrame({
            "signal": ["flu_hosp"], "reference_time": [date(2024, 1, 3)],
            "geo_type": ["state"], "geo_value": ["ca"],
            "report_time": [date(2024, 1, 10)],
        })
        result = asof_join_versioned(query, versioned)
        # rts=2024-01-12 > origin 2024-01-10, so picks rts=2024-01-05 (value=95.0)
        assert pytest.approx(result["as_of_value"][0]) == 95.0

    def test_no_match_gives_null_as_of_value(self):
        versioned = self._versioned([
            ("flu_hosp", date(2024, 1, 3), "state", "ca", 95.0, date(2024, 1, 20)),
        ])
        query = pl.DataFrame({
            "signal": ["flu_hosp"], "reference_time": [date(2024, 1, 3)],
            "geo_type": ["state"], "geo_value": ["ca"],
            "report_time": [date(2024, 1, 10)],
        })
        result = asof_join_versioned(query, versioned)
        assert result["as_of_value"][0] is None

    def test_by_cols_are_respected(self):
        versioned = self._versioned([
            ("flu_hosp", date(2024, 1, 3), "state", "ca", 95.0, date(2024, 1, 5)),
            ("flu_hosp", date(2024, 1, 3), "state", "tx", 200.0, date(2024, 1, 5)),
        ])
        query = pl.DataFrame({
            "signal": ["flu_hosp", "flu_hosp"],
            "reference_time": [date(2024, 1, 3), date(2024, 1, 3)],
            "geo_type": ["state", "state"],
            "geo_value": ["ca", "tx"],
            "report_time": [date(2024, 1, 10), date(2024, 1, 10)],
        })
        result = asof_join_versioned(query, versioned).sort("geo_value")
        assert pytest.approx(result["as_of_value"][0]) == 95.0   # ca
        assert pytest.approx(result["as_of_value"][1]) == 200.0  # tx


# ---------------------------------------------------------------------------
# compute_pair_scores
# ---------------------------------------------------------------------------


class TestComputePairScores:
    def _scores_and_preds(self):
        # model_a: horizon=-1 wis=2.0, horizon=-2 wis=3.0
        # null:    horizon=-1 wis=5.0, horizon=-2 wis=6.0
        # mean_rwis = sum(model) / sum(null) = 5/11
        scores = pl.DataFrame({
            "nowcaster": ["model_a", "model_a", "null", "null"],
            "artifact_id": ["abc12345", "abc12345", "null", "null"],
            "signal": ["flu_hosp"] * 4,
            "report_time": [date(2024, 1, 10)] * 4,
            "reference_time": [date(2024, 1, 3), date(2023, 12, 27), date(2024, 1, 3), date(2023, 12, 27)],
            "horizon": [-1, -2, -1, -2],
            "geo_type": ["state"] * 4,
            "geo_value": ["ca"] * 4,
            "wis": [2.0, 3.0, 5.0, 6.0],
            "ae_median": [3.0, 4.0, 5.0, 6.0],
            "null_data_available": [None, None, True, True],
            "log_wis": [0.5, 0.7, 1.0, 1.2],
            "l1_calibration": [None] * 4,
        })
        preds = pl.DataFrame({
            "nowcaster": ["model_a"],
            "artifact_id": ["abc12345"],
            "signal": ["flu_hosp"],
            "report_time": [date(2024, 1, 10)],
            "reference_time": [date(2024, 1, 3)],
            "horizon": [-1],
            "geo_type": ["state"],
            "geo_value": ["ca"],
            "quantile_level": [0.5],
            "value": [95.0],
            "model": ["model_a/abc12345"],
        })
        return scores, preds

    def test_basic_computes_mean_rwis(self):
        scores, preds = self._scores_and_preds()
        result = compute_pair_scores(scores, preds, {"model_a"})
        assert len(result) == 1
        row = result.row(0, named=True)
        assert pytest.approx(row["mean_wis"]) == 2.5        # mean(2.0, 3.0)
        assert pytest.approx(row["mean_rwis"]) == 5.0 / 11  # sum(2,3) / sum(5,6)

    def test_requires_at_least_two_horizons(self):
        scores, preds = self._scores_and_preds()
        scores_one_horizon = scores.filter(pl.col("horizon") == -1)
        result = compute_pair_scores(scores_one_horizon, preds, {"model_a"})
        assert len(result) == 0

    def test_filters_nonzero_median_predictions(self):
        scores, _ = self._scores_and_preds()
        preds_low = pl.DataFrame({
            "nowcaster": ["model_a"],
            "artifact_id": ["abc12345"],
            "signal": ["flu_hosp"],
            "report_time": [date(2024, 1, 10)],
            "reference_time": [date(2024, 1, 3)],
            "horizon": [-1],
            "geo_type": ["state"],
            "geo_value": ["ca"],
            "quantile_level": [0.5],
            "value": [0.5],
            "model": ["model_a/abc12345"],
        })
        result = compute_pair_scores(scores, preds_low, {"model_a"})
        assert len(result) == 0


# ---------------------------------------------------------------------------
# compute_revision_ranks
# ---------------------------------------------------------------------------


class TestComputeRevisionRanks:
    def _base_frames(self):
        revision_aoi = pl.DataFrame({
            "signal": ["flu_hosp", "flu_hosp"],
            "reference_time": [date(2024, 1, 3), date(2024, 1, 3)],
            "geo_type": ["state", "state"],
            "geo_value": ["ca", "ny"],
            "report_time": [date(2024, 1, 10), date(2024, 1, 10)],
            "as_of_value": [90.0, 110.0],
        })
        truth_df = pl.DataFrame({
            "signal": ["flu_hosp", "flu_hosp"],
            "reference_time": [date(2024, 1, 3), date(2024, 1, 3)],
            "geo_type": ["state", "state"],
            "geo_value": ["ca", "ny"],
            "true_value": [100.0, 100.0],  # ca: |100-90|=10, ny: |100-110|=10
        })
        pair_scores = pl.DataFrame({
            "nowcaster": ["model_a", "model_a"],
            "artifact_id": ["abc12345", "abc12345"],
            "signal": ["flu_hosp", "flu_hosp"],
            "geo_type": ["state", "state"],
            "report_time": [date(2024, 1, 10), date(2024, 1, 10)],
            "geo_value": ["ca", "ny"],
            "mean_rwis": [0.5, 0.8],
            "mean_wis": [2.5, 4.0],
            "mean_ae": [3.0, 5.0],
            "n_horizons": [2, 2],
        })
        return revision_aoi, truth_df, pair_scores

    def test_basic_ranks_assigned(self):
        rev_aoi, truth, pairs = self._base_frames()
        result = compute_revision_ranks(rev_aoi, truth, pairs)
        assert len(result) == 2
        assert set(result.columns) >= {"nowcaster", "artifact_id", "report_time", "geo_value", "max_abs_revision", "rn_revision"}

    def test_larger_revision_ranked_first(self):
        rev_aoi = pl.DataFrame({
            "signal": ["flu_hosp", "flu_hosp"],
            "reference_time": [date(2024, 1, 3), date(2024, 1, 3)],
            "geo_type": ["state", "state"],
            "geo_value": ["ca", "ny"],
            "report_time": [date(2024, 1, 10), date(2024, 1, 10)],
            "as_of_value": [80.0, 99.0],  # ca: |100-80|=20, ny: |100-99|=1
        })
        truth = pl.DataFrame({
            "signal": ["flu_hosp", "flu_hosp"],
            "reference_time": [date(2024, 1, 3), date(2024, 1, 3)],
            "geo_type": ["state", "state"],
            "geo_value": ["ca", "ny"],
            "true_value": [100.0, 100.0],
        })
        pairs = pl.DataFrame({
            "nowcaster": ["model_a", "model_a"],
            "artifact_id": ["abc12345", "abc12345"],
            "signal": ["flu_hosp", "flu_hosp"],
            "geo_type": ["state", "state"],
            "report_time": [date(2024, 1, 10), date(2024, 1, 10)],
            "geo_value": ["ca", "ny"],
            "mean_rwis": [0.5, 0.8],
            "mean_wis": [2.5, 4.0],
            "mean_ae": [3.0, 5.0],
            "n_horizons": [2, 2],
        })
        result = compute_revision_ranks(rev_aoi, truth, pairs).sort("geo_value")
        ca = result.filter(pl.col("geo_value") == "ca").row(0, named=True)
        ny = result.filter(pl.col("geo_value") == "ny").row(0, named=True)
        assert ca["rn_revision"] < ny["rn_revision"]  # ca has bigger revision → lower rank number

    def test_us_geo_excluded(self):
        rev_aoi = pl.DataFrame({
            "signal": ["flu_hosp"],
            "reference_time": [date(2024, 1, 3)],
            "geo_type": ["nation"],
            "geo_value": ["us"],
            "report_time": [date(2024, 1, 10)],
            "as_of_value": [80.0],
        })
        truth = pl.DataFrame({
            "signal": ["flu_hosp"],
            "reference_time": [date(2024, 1, 3)],
            "geo_type": ["nation"],
            "geo_value": ["us"],
            "true_value": [100.0],
        })
        pairs = pl.DataFrame({
            "nowcaster": ["model_a"],
            "artifact_id": ["abc12345"],
            "signal": ["flu_hosp"],
            "geo_type": ["nation"],
            "report_time": [date(2024, 1, 10)],
            "geo_value": ["us"],
            "mean_rwis": [0.5],
            "mean_wis": [2.5],
            "mean_ae": [3.0],
            "n_horizons": [2],
        })
        result = compute_revision_ranks(rev_aoi, truth, pairs)
        assert len(result) == 0


# ---------------------------------------------------------------------------
# compute_supplemental_ranks
# ---------------------------------------------------------------------------


class TestComputeSupplementalRanks:
    def _pair_scores(self):
        return pl.DataFrame({
            "nowcaster": ["model_a"] * 3,
            "artifact_id": ["abc12345"] * 3,
            "signal": ["flu_hosp"] * 3,
            "geo_type": ["state"] * 3,
            "report_time": [date(2024, 1, 3), date(2024, 1, 10), date(2024, 1, 17)],
            "geo_value": ["ca", "ca", "ca"],
            "mean_rwis": [1.2, 0.8, 1.5],
            "mean_wis": [6.0, 4.0, 7.5],
            "mean_ae": [3.0, 1.5, 5.0],
            "n_horizons": [2, 2, 2],
        })

    def test_ae_ranks_smallest_ae_is_rank_one(self):
        pairs = self._pair_scores()
        ae_ranks, _ = compute_supplemental_ranks(pairs)
        best = ae_ranks.sort("rn_ae_best").row(0, named=True)
        assert best["geo_value"] == "ca"
        assert best["rn_ae_best"] == 1

    def test_origin_rwis_ranks_per_origin(self):
        pairs = self._pair_scores()
        _, origin_ranks = compute_supplemental_ranks(pairs)
        # Each origin has exactly one row (geo aggregated)
        assert len(origin_ranks) == 3
        assert set(origin_ranks.columns) >= {"rn_origin_best", "rn_origin_worst"}

    def test_best_worst_are_symmetric(self):
        pairs = self._pair_scores()
        _, origin_ranks = compute_supplemental_ranks(pairs)
        best_row = origin_ranks.sort("rn_origin_best").row(0, named=True)
        worst_row = origin_ranks.sort("rn_origin_worst").row(0, named=True)
        assert best_row["report_time"] != worst_row["report_time"]


# ---------------------------------------------------------------------------
# select_fan_pairs
# ---------------------------------------------------------------------------


class TestSelectFanPairs:
    def _fixtures(self, n: int = 5):
        origin_dates = [date(2024, 1, 3 + ii * 7) for ii in range(n)]
        mean_rwis = [0.5 + ii * 0.2 for ii in range(n)]
        mean_wis = [1.0 + ii * 0.5 for ii in range(n)]
        mean_ae = [2.0 + ii * 0.3 for ii in range(n)]
        pair_scores = pl.DataFrame({
            "nowcaster": ["model_a"] * n,
            "artifact_id": ["abc12345"] * n,
            "signal": ["flu_hosp"] * n,
            "geo_type": ["state"] * n,
            "report_time": origin_dates,
            "geo_value": ["ca"] * n,
            "mean_rwis": mean_rwis,
            "mean_wis": mean_wis,
            "mean_ae": mean_ae,
            "n_horizons": [2] * n,
        })
        ae_ranks, origin_rwis_ranks = compute_supplemental_ranks(pair_scores)
        empty_revision = pl.DataFrame(schema={
            "nowcaster": pl.String, "artifact_id": pl.String,
            "report_time": pl.Date, "geo_type": pl.String, "geo_value": pl.String,
            "max_abs_revision": pl.Float64, "rn_revision": pl.UInt32,
        })
        return pair_scores, ae_ranks, empty_revision, origin_rwis_ranks

    def test_top_n_best_rwis_included(self):
        pairs, ae, rev, orig = self._fixtures()
        result = select_fan_pairs(pairs, ae, rev, orig, top_n=2)
        sorted_rwis = pairs.sort("mean_rwis")["report_time"].to_list()
        included_dates = set(result["report_time"].to_list())
        assert sorted_rwis[0] in included_dates  # best rwis
        assert sorted_rwis[1] in included_dates

    def test_top_n_worst_rwis_included(self):
        pairs, ae, rev, orig = self._fixtures()
        result = select_fan_pairs(pairs, ae, rev, orig, top_n=2)
        sorted_rwis = pairs.sort("mean_rwis", descending=True)["report_time"].to_list()
        included_dates = set(result["report_time"].to_list())
        assert sorted_rwis[0] in included_dates  # worst rwis
        assert sorted_rwis[1] in included_dates

    def test_result_has_required_columns(self):
        pairs, ae, rev, orig = self._fixtures()
        result = select_fan_pairs(pairs, ae, rev, orig)
        assert set(result.columns) == {"nowcaster", "artifact_id", "report_time", "geo_value", "signal", "geo_type"}


# ---------------------------------------------------------------------------
# build_context_dates
# ---------------------------------------------------------------------------


class TestBuildContextDates:
    def test_generates_correct_number_of_dates(self):
        fan_pairs = pl.DataFrame({
            "nowcaster": ["model_a"],
            "artifact_id": ["abc12345"],
            "report_time": [date(2024, 1, 10)],
            "geo_value": ["ca"],
            "signal": ["flu_hosp"],
            "geo_type": ["state"],
        })
        result = build_context_dates(fan_pairs, dow_int=3, weeks_back=4, weeks_forward=2)
        # 1 pair × (4 + 2 + 1) = 7 dates
        assert len(result) == 7

    def test_target_end_date_snapped_to_wednesday(self):
        # report_time is a Wednesday (2024-01-10). offset=0 → same Wednesday.
        fan_pairs = pl.DataFrame({
            "nowcaster": ["model_a"],
            "artifact_id": ["abc12345"],
            "report_time": [date(2024, 1, 10)],
            "geo_value": ["ca"],
            "signal": ["flu_hosp"],
            "geo_type": ["state"],
        })
        result = build_context_dates(fan_pairs, dow_int=3, weeks_back=0, weeks_forward=0)
        ted = result["reference_time"][0]
        assert ted.weekday() == 2  # Wednesday = 2 in Python (Mon=0)

    def test_model_column_uses_first_8_chars(self):
        fan_pairs = pl.DataFrame({
            "nowcaster": ["model_a"],
            "artifact_id": ["abcdefgh12345678"],
            "report_time": [date(2024, 1, 10)],
            "geo_value": ["ca"],
            "signal": ["flu_hosp"],
            "geo_type": ["state"],
        })
        result = build_context_dates(fan_pairs, dow_int=3, weeks_back=0, weeks_forward=0)
        assert result["model"][0] == "model_a/abcdefgh"


# ---------------------------------------------------------------------------
# build_coverage_from_preds
# ---------------------------------------------------------------------------


class TestBuildCoverageFromPreds:
    def test_basic_coverage(self):
        preds = pl.DataFrame({
            "model": ["m/abc12345", "m/abc12345"],
            "nowcaster": ["m", "m"],
            "artifact_id": ["abc12345", "abc12345"],
            "signal": ["flu_hosp", "flu_hosp"],
            "report_time": [date(2024, 1, 10), date(2024, 1, 10)],
            "reference_time": [date(2024, 1, 3), date(2024, 1, 3)],
            "horizon": [-1, -1],
            "geo_type": ["state", "state"],
            "geo_value": ["ca", "ca"],
            "quantile_level": [0.5, 0.95],
            "value": [90.0, 110.0],
        })
        truth = pl.DataFrame({
            "signal": ["flu_hosp"],
            "reference_time": [date(2024, 1, 3)],
            "geo_type": ["state"],
            "geo_value": ["ca"],
            "true_value": [100.0],
        })
        result = build_coverage_from_preds(preds, truth)
        # q50=90 < truth=100 → not covered; q95=110 >= truth=100 → covered
        q50 = result.filter(pl.col("quantile_level") == 0.5)
        q95 = result.filter(pl.col("quantile_level") == 0.95)
        assert pytest.approx(q50["empirical_coverage"][0]) == 0.0
        assert pytest.approx(q95["empirical_coverage"][0]) == 1.0

    def test_empty_preds_returns_empty_schema(self):
        empty_preds = pl.DataFrame(schema={
            "model": pl.String, "nowcaster": pl.String, "artifact_id": pl.String,
            "signal": pl.String, "report_time": pl.Date, "reference_time": pl.Date,
            "horizon": pl.Int32, "geo_type": pl.String, "geo_value": pl.String,
            "quantile_level": pl.Float64, "value": pl.Float64,
        })
        truth = pl.DataFrame(schema={
            "signal": pl.String, "reference_time": pl.Date,
            "geo_type": pl.String, "geo_value": pl.String, "true_value": pl.Float64,
        })
        result = build_coverage_from_preds(empty_preds, truth)
        assert len(result) == 0
        assert "empirical_coverage" in result.columns


# ---------------------------------------------------------------------------
# build_fan_predictions
# ---------------------------------------------------------------------------


class TestBuildFanPredictions:
    def test_empty_fan_preds_returns_empty_schema(self):
        empty_preds = pl.DataFrame(schema={
            "signal": pl.String, "report_time": pl.Date, "reference_time": pl.Date,
            "horizon": pl.Int32, "geo_type": pl.String, "geo_value": pl.String,
            "quantile_level": pl.Float64, "value": pl.Float64,
            "nowcaster": pl.String, "artifact_id": pl.String, "model": pl.String,
        })
        versioned = pl.DataFrame(schema={
            "signal": pl.String, "reference_time": pl.Date, "geo_type": pl.String,
            "geo_value": pl.String, "value": pl.Float64, "rts": pl.Date,
        })
        truth = pl.DataFrame(schema={
            "signal": pl.String, "reference_time": pl.Date,
            "geo_type": pl.String, "geo_value": pl.String, "true_value": pl.Float64,
        })
        pair_mean_rwis = pl.DataFrame(schema={
            "nowcaster": pl.String, "artifact_id": pl.String, "signal": pl.String,
            "report_time": pl.Date, "geo_type": pl.String, "geo_value": pl.String,
            "mean_rwis": pl.Float64,
        })
        rev = pl.DataFrame(schema={
            "nowcaster": pl.String, "artifact_id": pl.String,
            "report_time": pl.Date, "geo_type": pl.String, "geo_value": pl.String,
            "max_abs_revision": pl.Float64, "rn_revision": pl.UInt32,
        })
        result = build_fan_predictions(empty_preds, versioned, truth, pair_mean_rwis, rev)
        assert len(result) == 0
        assert "true_value" in result.columns
        assert "as_of_value" in result.columns

    def test_joins_truth_and_mean_rwis(self):
        preds = pl.DataFrame({
            "nowcaster": ["model_a"],
            "artifact_id": ["abc12345"],
            "model": ["model_a/abc12345"],
            "signal": ["flu_hosp"],
            "report_time": [date(2024, 1, 10)],
            "reference_time": [date(2024, 1, 3)],
            "horizon": [-1],
            "geo_type": ["state"],
            "geo_value": ["ca"],
            "quantile_level": [0.5],
            "value": [95.0],
        })
        versioned = pl.DataFrame(schema={
            "signal": pl.String, "reference_time": pl.Date, "geo_type": pl.String,
            "geo_value": pl.String, "value": pl.Float64, "rts": pl.Date,
        })
        truth = pl.DataFrame({
            "signal": ["flu_hosp"],
            "reference_time": [date(2024, 1, 3)],
            "geo_type": ["state"],
            "geo_value": ["ca"],
            "true_value": [100.0],
        })
        pair_mean_rwis = pl.DataFrame({
            "nowcaster": ["model_a"],
            "artifact_id": ["abc12345"],
            "signal": ["flu_hosp"],
            "report_time": [date(2024, 1, 10)],
            "geo_type": ["state"],
            "geo_value": ["ca"],
            "mean_rwis": [0.45],
        })
        rev = pl.DataFrame(schema={
            "nowcaster": pl.String, "artifact_id": pl.String,
            "report_time": pl.Date, "geo_type": pl.String, "geo_value": pl.String,
            "max_abs_revision": pl.Float64, "rn_revision": pl.UInt32,
        })
        result = build_fan_predictions(preds, versioned, truth, pair_mean_rwis, rev)
        assert len(result) == 1
        row = result.row(0, named=True)
        assert pytest.approx(row["true_value"]) == 100.0
        assert pytest.approx(row["mean_rwis"]) == 0.45
        assert row["as_of_value"] is None  # versioned_df is empty



# ---------------------------------------------------------------------------
# geo_value collisions — '1' is both an hhs region and a census region
# ---------------------------------------------------------------------------


def _shared_geo_value_scores() -> pl.DataFrame:
    rows = []
    for geo_type, model_wis in (("hhs", 1.0), ("census_region", 4.0)):
        for reference_time, horizon in ((date(2024, 1, 3), -1), (date(2023, 12, 27), -2)):
            rows.append(_score_row(geo_type=geo_type, geo_value="1", reference_time=reference_time, horizon=horizon, wis=model_wis))
            rows.append(
                _score_row(
                    nowcaster="null", artifact_id="null", geo_type=geo_type, geo_value="1",
                    reference_time=reference_time, horizon=horizon, wis=2.0, null_data_available=True,
                )
            )
    return pl.DataFrame(rows)


def _shared_geo_value_preds(hhs_median: float, census_median: float) -> pl.DataFrame:
    return pl.DataFrame({
        "nowcaster": ["model_a"] * 2,
        "artifact_id": ["abc12345"] * 2,
        "model": ["model_a/abc12345"] * 2,
        "signal": ["flu_hosp"] * 2,
        "report_time": [date(2024, 1, 10)] * 2,
        "reference_time": [date(2024, 1, 3)] * 2,
        "horizon": [-1] * 2,
        "geo_type": ["hhs", "census_region"],
        "geo_value": ["1", "1"],
        "quantile_level": [0.5] * 2,
        "value": [hhs_median, census_median],
    })


class TestSharedGeoValueAcrossGeoTypes:
    def test_pair_scores_median_check_is_per_geo_type(self):
        # Only the hhs median is above 1, so census_region 1 must not qualify.
        result = compute_pair_scores(_shared_geo_value_scores(), _shared_geo_value_preds(50.0, 0.5), {"model_a"})
        assert result["geo_type"].to_list() == ["hhs"]
        assert pytest.approx(result["mean_rwis"][0]) == 0.5

    def test_revision_ranks_and_fan_predictions_keep_each_geo_type(self):
        pair_scores = compute_pair_scores(_shared_geo_value_scores(), _shared_geo_value_preds(50.0, 60.0), {"model_a"})
        revision_aoi = pl.DataFrame({
            "signal": ["flu_hosp"] * 2,
            "reference_time": [date(2024, 1, 3)] * 2,
            "geo_type": ["hhs", "census_region"],
            "geo_value": ["1", "1"],
            "report_time": [date(2024, 1, 10)] * 2,
            "as_of_value": [90.0, 70.0],
        })
        truth = pl.DataFrame({
            "signal": ["flu_hosp"] * 2,
            "reference_time": [date(2024, 1, 3)] * 2,
            "geo_type": ["hhs", "census_region"],
            "geo_value": ["1", "1"],
            "true_value": [100.0, 100.0],
        })
        revision_ranks = compute_revision_ranks(revision_aoi, truth, pair_scores)
        assert dict(revision_ranks.select("geo_type", "max_abs_revision").rows()) == {"hhs": 10.0, "census_region": 30.0}

        versioned = pl.DataFrame(schema={
            "signal": pl.String, "reference_time": pl.Date, "geo_type": pl.String,
            "geo_value": pl.String, "value": pl.Float64, "rts": pl.Date,
        })
        pair_mean_rwis = pair_scores.select(["nowcaster", "artifact_id", "report_time", "geo_value", "signal", "geo_type", "mean_rwis"])
        result = build_fan_predictions(_shared_geo_value_preds(50.0, 60.0), versioned, truth, pair_mean_rwis, revision_ranks)
        assert dict(result.select("geo_type", "max_abs_revision").rows()) == {"hhs": 10.0, "census_region": 30.0}
        assert result.height == 2

# ---------------------------------------------------------------------------
# read_null_scores — integration (requires local postgres)
# ---------------------------------------------------------------------------

_NULL_NSCHEMA = "test_assemble_null_nowcasts"


@pytest.fixture
def null_scores_db(pg_hook_delphi):
    """One model score table with a state row, and a null table with extra keys.

    Null rows that are not in the model scores: the county row, the state row
    at a different reference_time, and the row for a signal that is not evaluated.
    """
    hook = pg_hook_delphi
    hook.run(f"CREATE SCHEMA IF NOT EXISTS {_NULL_NSCHEMA}")
    hook.run(
        Path("include/sql/nowcasting/null_score_ddl.sql").read_text().format(schema=_NULL_NSCHEMA)
    )
    hook.run(
        Path("include/sql/nowcasting/score_table_ddl.sql")
        .read_text()
        .format(schema=_NULL_NSCHEMA, score_table="mymodel_abcd1234efgh5678_scores")
    )
    hook.run(f"""
        INSERT INTO {_NULL_NSCHEMA}.mymodel_abcd1234efgh5678_scores
            (signal, report_time, reference_time, horizon, geo_type, geo_value, wis, ae_median)
        VALUES ('flu', '2024-01-10', '2024-01-03', -1, 'state', 'ca', 1.0, 1.0)
    """)
    hook.run(f"""
        INSERT INTO {_NULL_NSCHEMA}.null_scores
            (signal, report_time, reference_time, horizon, geo_type, geo_value,
             null_wis, null_log_wis, null_data_available)
        VALUES
            ('flu', '2024-01-10', '2024-01-03', -1, 'state',  'ca',    5.0, 0.5, TRUE),
            ('flu', '2024-01-10', '2023-12-27', -2, 'state',  'ca',    6.0, 0.6, TRUE),
            ('flu', '2024-01-10', '2024-01-03', -1, 'county', '06001', 7.0, 0.7, TRUE),
            ('rsv', '2024-01-10', '2024-01-03', -1, 'state',  'ca',    8.0, 0.8, TRUE)
    """)
    yield hook
    hook.run(f"DROP SCHEMA IF EXISTS {_NULL_NSCHEMA} CASCADE")


class TestReadNullScores:
    def _read(self, hook, score_tables):
        return read_null_scores(
            hook, _NULL_NSCHEMA, "null_scores", "null", score_tables, ["flu"], "2024-01-01", "2024-12-31"
        )

    def test_keeps_only_model_scored_keys(self, null_scores_db):
        result = self._read(null_scores_db, ["mymodel_abcd1234efgh5678_scores"])
        assert result is not None
        assert result.select(_BASE_JOIN_COLS).rows() == [("flu", date(2024, 1, 10), date(2024, 1, 3), "state", "ca")]
        row = result.row(0, named=True)
        assert row["wis"] == 5.0
        assert row["horizon"] == -1
        assert row["nowcaster"] == "null"

    def test_compared_clause_drops_stale_keys(self, null_scores_db):
        null_scores_db.run(
            f"INSERT INTO {_NULL_NSCHEMA}.data_latency VALUES (3, 'flu', '2024-01-10', 'state', 'ca', NULL)"
        )
        result = read_null_scores(
            null_scores_db,
            _NULL_NSCHEMA,
            "null_scores",
            "null",
            ["mymodel_abcd1234efgh5678_scores"],
            ["flu"],
            "2024-01-01",
            "2024-12-31",
            compared_rows_clause("null_rows", _NULL_NSCHEMA, 3, 4, None),
        )
        assert result is not None
        assert result.is_empty()

    def test_no_score_tables_returns_none(self, null_scores_db):
        assert self._read(null_scores_db, []) is None

    def test_missing_null_table_returns_none(self, null_scores_db):
        result = read_null_scores(
            null_scores_db,
            _NULL_NSCHEMA,
            "no_such_table",
            "null",
            ["mymodel_abcd1234efgh5678_scores"],
            ["flu"],
            "2024-01-01",
            "2024-12-31",
        )
        assert result is None
