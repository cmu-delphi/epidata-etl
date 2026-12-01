"""Calibration harness for the divergence detector: synthetically corrupt
known-good data and confirm each fault class is caught (see faults.py).

Builds a deterministic clean synthetic pair, simulates ~10 weekly runs of
history on clean growing windows, then for each fault in faults.py corrupts
the final window's state side and checks divergence_verdict flags it -- while
the clean final window stays "ok" (no false positive).
"""

from __future__ import annotations

import datetime
import math

import polars as pl
import pytest

from fiftystate.semval import faults
from fiftystate.semval.mapping import CompareConfig
from fiftystate.semval.metrics import PairMetrics, coverage_gate, compute_pair_metrics, divergence_verdict

COMPARE = CompareConfig(lag_band_days=(-7, 7), transform="diff")
N_WEEKS = 130  # ~2.5 years, enough for 10 growing-window history runs + margin
N_HISTORY_RUNS = 10


def _clean_pair(n_weeks: int = N_WEEKS):
    start = datetime.date(2021, 1, 9)  # a Saturday
    weeks = [start + datetime.timedelta(weeks=i) for i in range(n_weeks)]
    base = [200.0 + 60.0 * math.sin(2 * math.pi * i / 52.0) + 3.0 * math.sin(i * 0.9) for i in range(n_weeks)]

    state = pl.DataFrame({"week_end": weeks, "value": base}, schema={"week_end": pl.Date, "value": pl.Float64})
    federal_vals = [0.5 * v for v in base]
    federal = pl.DataFrame(
        {"week_end": weeks, "value": federal_vals}, schema={"week_end": pl.Date, "value": pl.Float64}
    )
    return state, federal


def _metrics_as_row(m: PairMetrics) -> dict:
    return {
        "n_overlap": m.n_overlap,
        "best_lag_weeks": m.best_lag_weeks,
        "spearman_corr": m.spearman_corr,
        "log_ratio_mean": m.log_ratio_mean,
        "log_ratio_std": m.log_ratio_std,
        "latest_zscore": m.latest_zscore,
        "same_direction_rate": m.same_direction_rate,
    }


def _build_history(state: pl.DataFrame, federal: pl.DataFrame, as_of: datetime.date) -> pl.DataFrame:
    """Simulate N_HISTORY_RUNS weekly runs on growing windows of clean data."""
    rows = []
    min_window = 40  # enough weeks for a stable lag-optimized spearman
    total = state.height
    # window ends, spaced weekly, for the last N_HISTORY_RUNS runs before the final week
    window_ends = [total - 1 - N_HISTORY_RUNS + i for i in range(N_HISTORY_RUNS)]
    for end in window_ends:
        assert end >= min_window
        s = state.slice(0, end + 1)
        f = federal.slice(0, end + 1)
        run_as_of = s["week_end"].to_list()[-1]
        m = compute_pair_metrics(s, f, compare=COMPARE, as_of=run_as_of)
        rows.append(_metrics_as_row(m))
    return pl.DataFrame(rows)


def _final_window(state: pl.DataFrame, federal: pl.DataFrame):
    return state, federal, state["week_end"].to_list()[-1]


@pytest.fixture(scope="module")
def clean_setup():
    state, federal = _clean_pair()
    history = _build_history(state, federal, state["week_end"].to_list()[-1])
    return state, federal, history


def test_clean_final_window_is_ok(clean_setup):
    state, federal, history = clean_setup
    s, f, as_of = _final_window(state, federal)
    metrics = compute_pair_metrics(s, f, compare=COMPARE, as_of=as_of)
    gate = coverage_gate(_align_for_gate(s, f), as_of=as_of)
    assert gate.status == "ok"
    verdict = divergence_verdict(metrics, history, min_history=6)
    assert verdict.status == "ok"


def _align_for_gate(state: pl.DataFrame, federal: pl.DataFrame) -> pl.DataFrame:
    from fiftystate.semval.align import align_pair

    return align_pair(state, federal, lag_weeks=0)


FAULTS_METRIC_PATH = {
    "unit_change": faults.unit_change,
    "sign_flip": faults.sign_flip,
    "cumulative": faults.cumulative,
    "column_swap": faults.column_swap,
}

FAULTS_GATE_PATH = {
    "truncate_tail": faults.truncate_tail,
    "staleness": faults.staleness,
}


@pytest.mark.parametrize("fault_name", sorted(FAULTS_METRIC_PATH))
def test_metric_faults_are_caught(clean_setup, fault_name):
    state, federal, history = clean_setup
    s, f, as_of = _final_window(state, federal)
    fault_fn = FAULTS_METRIC_PATH[fault_name]
    corrupted_state = fault_fn(s)

    metrics = compute_pair_metrics(corrupted_state, f, compare=COMPARE, as_of=as_of)
    verdict = divergence_verdict(metrics, history, min_history=6)
    assert verdict.status == "diverged", f"{fault_name} not caught: {verdict}"


@pytest.mark.parametrize("fault_name", sorted(FAULTS_GATE_PATH))
def test_truncation_and_staleness_caught_by_gate_or_metrics(clean_setup, fault_name):
    state, federal, history = clean_setup
    s, f, as_of = _final_window(state, federal)
    fault_fn = FAULTS_GATE_PATH[fault_name]
    corrupted_state = fault_fn(s, n_weeks=8)

    gate = coverage_gate(_align_for_gate(corrupted_state, f), as_of=as_of)
    if gate.status in ("stale", "insufficient_overlap"):
        return  # caught before metrics even run -- as expected for a stalled scraper

    metrics = compute_pair_metrics(corrupted_state, f, compare=COMPARE, as_of=as_of)
    verdict = divergence_verdict(metrics, history, min_history=6)
    assert verdict.status == "diverged", f"{fault_name} not caught by gate or metrics: gate={gate}, verdict={verdict}"
