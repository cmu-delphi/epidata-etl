from __future__ import annotations

import datetime
import math

import polars as pl
import pytest

from fiftystate.semval.mapping import CompareConfig
from fiftystate.semval.metrics import (
    GateResult,
    PairMetrics,
    compute_pair_metrics,
    coverage_gate,
    divergence_verdict,
    pearson,
    spearman,
)


# --- spearman -------------------------------------------------------------


def test_spearman_monotone_is_one():
    x = [1.0, 2.0, 3.0, 4.0, 5.0]
    y = [10.0, 20.0, 30.0, 40.0, 50.0]
    assert spearman(x, y) == pytest.approx(1.0)


def test_spearman_anti_monotone_is_minus_one():
    x = [1.0, 2.0, 3.0, 4.0, 5.0]
    y = [50.0, 40.0, 30.0, 20.0, 10.0]
    assert spearman(x, y) == pytest.approx(-1.0)


def test_spearman_ties_average_ranks():
    # x has a tie at rank (2,3); still perfectly monotone in expectation.
    x = [1.0, 2.0, 2.0, 4.0]
    y = [1.0, 2.0, 2.0, 4.0]
    assert spearman(x, y) == pytest.approx(1.0)


def test_spearman_too_few_points_is_none():
    assert spearman([1.0, 2.0], [1.0, 2.0]) is None


def test_spearman_zero_variance_is_none():
    assert spearman([1.0, 1.0, 1.0], [1.0, 2.0, 3.0]) is None


def test_pearson_basic():
    x = [1.0, 2.0, 3.0]
    y = [2.0, 4.0, 6.0]
    assert pearson(x, y) == pytest.approx(1.0)


# --- coverage_gate ----------------------------------------------------------


def _aligned(n: int, start: datetime.date, both_null_tail: int = 0) -> pl.DataFrame:
    weeks = [start + datetime.timedelta(weeks=i) for i in range(n)]
    state_vals = [float(i) for i in range(n)]
    fed_vals = [float(i) for i in range(n)]
    if both_null_tail:
        for i in range(n - both_null_tail, n):
            fed_vals[i] = None
    return pl.DataFrame(
        {"week_end": weeks, "value_state": state_vals, "value_federal": fed_vals},
        schema={"week_end": pl.Date, "value_state": pl.Float64, "value_federal": pl.Float64},
    )


def test_coverage_gate_ok():
    start = datetime.date(2024, 1, 6)
    aligned = _aligned(10, start)
    as_of = start + datetime.timedelta(weeks=9)
    result = coverage_gate(aligned, as_of=as_of)
    assert result == GateResult(status="ok", n_overlap=10, last_common_week=start + datetime.timedelta(weeks=9))


def test_coverage_gate_insufficient_overlap():
    start = datetime.date(2024, 1, 6)
    aligned = _aligned(5, start)
    as_of = start + datetime.timedelta(weeks=4)
    result = coverage_gate(aligned, as_of=as_of, min_overlap=8)
    assert result.status == "insufficient_overlap"
    assert result.n_overlap == 5


def test_coverage_gate_stale():
    start = datetime.date(2024, 1, 6)
    aligned = _aligned(10, start)
    as_of = start + datetime.timedelta(weeks=9) + datetime.timedelta(weeks=10)
    result = coverage_gate(aligned, as_of=as_of, max_staleness_weeks=4)
    assert result.status == "stale"


def test_coverage_gate_no_overlap_at_all():
    aligned = _aligned(5, datetime.date(2024, 1, 6), both_null_tail=5)
    result = coverage_gate(aligned, as_of=datetime.date(2024, 3, 1))
    assert result.status == "insufficient_overlap"
    assert result.n_overlap == 0
    assert result.last_common_week is None


# --- compute_pair_metrics: planted lag --------------------------------------


def _build_seasonal_pair(planted_lag_weeks: int = 1, scale: float = 0.5, n_weeks: int = 104):
    """State = seasonal sine + small deterministic noise; federal = state shifted
    forward in calendar time by planted_lag_weeks and scaled -- i.e. state leads
    federal by planted_lag_weeks (per align_pair's convention)."""
    start = datetime.date(2022, 1, 8)  # a Saturday
    state_weeks = [start + datetime.timedelta(weeks=i) for i in range(n_weeks)]
    base = [100.0 + 50.0 * math.sin(2 * math.pi * i / 52.0) + 2.0 * math.sin(i * 0.7) for i in range(n_weeks)]

    state_weekly = pl.DataFrame(
        {"week_end": state_weeks, "value": base},
        schema={"week_end": pl.Date, "value": pl.Float64},
    )
    federal_weeks = [w + datetime.timedelta(weeks=planted_lag_weeks) for w in state_weeks]
    federal_vals = [scale * v for v in base]
    federal_weekly = pl.DataFrame(
        {"week_end": federal_weeks, "value": federal_vals},
        schema={"week_end": pl.Date, "value": pl.Float64},
    )
    return state_weekly, federal_weekly


def test_compute_pair_metrics_recovers_planted_lag():
    state_weekly, federal_weekly = _build_seasonal_pair(planted_lag_weeks=1, scale=0.5)
    compare = CompareConfig(lag_band_days=(-21, 21), transform="diff")
    metrics = compute_pair_metrics(
        state_weekly, federal_weekly, compare=compare, as_of=datetime.date(2024, 1, 1)
    )
    assert metrics.best_lag_weeks == 1
    assert metrics.spearman_corr is not None
    assert metrics.spearman_corr > 0.9
    assert metrics.log_ratio_mean == pytest.approx(math.log10(2.0), abs=0.05)


def test_compute_pair_metrics_negative_planted_lag():
    # federal leads state by 2 weeks -> state's week W == federal's week W-2,
    # i.e. best_lag_weeks should come out negative.
    state_weekly, federal_weekly = _build_seasonal_pair(planted_lag_weeks=-2, scale=1.0)
    compare = CompareConfig(lag_band_days=(-21, 21), transform="diff")
    metrics = compute_pair_metrics(
        state_weekly, federal_weekly, compare=compare, as_of=datetime.date(2024, 1, 1)
    )
    assert metrics.best_lag_weeks == -2


# --- divergence_verdict -------------------------------------------------------


def _history(n: int, spearman_mean: float = 0.8, spearman_sd: float = 0.02, log_ratio_mean: float = 0.3) -> pl.DataFrame:
    # deterministic small oscillation instead of RNG
    spearmans = [spearman_mean + spearman_sd * math.sin(i) for i in range(n)]
    log_ratios = [log_ratio_mean + 0.02 * math.sin(i * 1.3) for i in range(n)]
    return pl.DataFrame({"spearman_corr": spearmans, "log_ratio_mean": log_ratios})


def test_divergence_verdict_cold_start():
    current = PairMetrics(
        n_overlap=20,
        best_lag_weeks=1,
        spearman_corr=0.8,
        log_ratio_mean=0.3,
        log_ratio_std=0.05,
        latest_zscore=0.5,
        same_direction_rate=0.8,
    )
    history = _history(3)
    verdict = divergence_verdict(current, history, min_history=6)
    assert verdict.status == "cold_start"
    assert verdict.score == 0.0


def test_divergence_verdict_ok():
    current = PairMetrics(
        n_overlap=20,
        best_lag_weeks=1,
        spearman_corr=0.79,
        log_ratio_mean=0.31,
        log_ratio_std=0.05,
        latest_zscore=0.5,
        same_direction_rate=0.8,
    )
    history = _history(10, spearman_mean=0.8, spearman_sd=0.02, log_ratio_mean=0.3)
    verdict = divergence_verdict(current, history, min_history=6)
    assert verdict.status == "ok"


def test_divergence_verdict_diverged_on_spearman_drop():
    current = PairMetrics(
        n_overlap=20,
        best_lag_weeks=1,
        spearman_corr=0.1,  # historically ~0.8
        log_ratio_mean=0.3,
        log_ratio_std=0.05,
        latest_zscore=0.2,
        same_direction_rate=0.5,
    )
    history = _history(10, spearman_mean=0.8, spearman_sd=0.02, log_ratio_mean=0.3)
    verdict = divergence_verdict(current, history, min_history=6)
    assert verdict.status == "diverged"
    assert "spearman" in verdict.evidence


def test_divergence_verdict_diverged_on_latest_zscore():
    current = PairMetrics(
        n_overlap=20,
        best_lag_weeks=1,
        spearman_corr=0.8,
        log_ratio_mean=0.3,
        log_ratio_std=0.05,
        latest_zscore=6.0,
        same_direction_rate=0.8,
    )
    history = _history(10, spearman_mean=0.8, spearman_sd=0.02, log_ratio_mean=0.3)
    verdict = divergence_verdict(current, history, min_history=6)
    assert verdict.status == "diverged"
    assert "latest_zscore" in verdict.evidence
