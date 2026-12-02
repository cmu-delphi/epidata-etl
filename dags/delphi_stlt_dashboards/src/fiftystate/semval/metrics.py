"""Divergence metrics for signal pairs (see notes/STATE.md).

Correlation alone misses the scariest failures (unit changes, cumulative-vs-incident):
a scale check (log-ratio) runs alongside the shape check (lag-optimized Spearman on
diffs, not levels). Alerting compares the pair's current metrics against its OWN
history, not an absolute threshold -- many pairs only ever correlate at 0.5 and
that's fine, 0.5 -> 0.1 is the signal.

Pure functions only -- no I/O here.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, timedelta

import polars as pl

from fiftystate.semval.align import align_pair
from fiftystate.semval.mapping import CompareConfig


@dataclass(frozen=True)
class GateResult:
    status: str  # "ok" | "insufficient_overlap" | "stale"
    n_overlap: int
    last_common_week: date | None


def coverage_gate(
    aligned: pl.DataFrame,
    *,
    as_of: date,
    min_overlap: int = 8,
    max_staleness_weeks: int = 4,
) -> GateResult:
    """Coverage/availability gate to run before any metric (per the note)."""
    both = aligned.filter(pl.col("value_state").is_not_null() & pl.col("value_federal").is_not_null())
    n_overlap = both.height
    if n_overlap == 0:
        return GateResult(status="insufficient_overlap", n_overlap=0, last_common_week=None)

    last_common_week = both["week_end"].max()

    if n_overlap < min_overlap:
        return GateResult(status="insufficient_overlap", n_overlap=n_overlap, last_common_week=last_common_week)

    if last_common_week < as_of - timedelta(weeks=max_staleness_weeks):
        return GateResult(status="stale", n_overlap=n_overlap, last_common_week=last_common_week)

    return GateResult(status="ok", n_overlap=n_overlap, last_common_week=last_common_week)


def _to_float_list(x: list[float] | pl.Series) -> list[float]:
    return list(x)


def _ranks(values: list[float]) -> list[float]:
    """Average ranks for ties (1-indexed), standard Spearman rank transform."""
    n = len(values)
    order = sorted(range(n), key=lambda i: values[i])
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i
        while j + 1 < n and values[order[j + 1]] == values[order[i]]:
            j += 1
        avg_rank = (i + j) / 2 + 1  # 1-indexed average rank over tied block [i, j]
        for k in range(i, j + 1):
            ranks[order[k]] = avg_rank
        i = j + 1
    return ranks


def pearson(x: list[float] | pl.Series, y: list[float] | pl.Series) -> float | None:
    xs = _to_float_list(x)
    ys = _to_float_list(y)
    n = len(xs)
    if n != len(ys) or n < 3:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    dx = [v - mx for v in xs]
    dy = [v - my for v in ys]
    num = sum(a * b for a, b in zip(dx, dy))
    denx = math.sqrt(sum(a * a for a in dx))
    deny = math.sqrt(sum(b * b for b in dy))
    if denx == 0 or deny == 0:
        return None
    return num / (denx * deny)


def spearman(x: list[float] | pl.Series, y: list[float] | pl.Series) -> float | None:
    xs = _to_float_list(x)
    ys = _to_float_list(y)
    if len(xs) < 3 or len(xs) != len(ys):
        return None
    return pearson(_ranks(xs), _ranks(ys))


@dataclass(frozen=True)
class PairMetrics:
    n_overlap: int
    best_lag_weeks: int
    spearman_corr: float | None
    log_ratio_mean: float | None
    log_ratio_std: float | None
    latest_zscore: float | None
    same_direction_rate: float | None


def _apply_transform(values: list[float], transform: str) -> list[float | None]:
    if transform == "level":
        return list(values)
    if transform == "diff":
        return [None] + [values[i] - values[i - 1] for i in range(1, len(values))]
    if transform == "log":
        return [math.log10(v) if v is not None and v > 0 else None for v in values]
    raise ValueError(f"unknown transform: {transform!r}")


def _drop_none_pairs(xs: list, ys: list) -> tuple[list[float], list[float]]:
    out_x, out_y = [], []
    for a, b in zip(xs, ys):
        if a is not None and b is not None:
            out_x.append(a)
            out_y.append(b)
    return out_x, out_y


def _ols_fit(x: list[float], y: list[float]) -> tuple[float, float] | None:
    """OLS fit y = a + b*x. Returns (a, b) or None if degenerate (zero x variance)."""
    n = len(x)
    mx = sum(x) / n
    my = sum(y) / n
    sxx = sum((v - mx) ** 2 for v in x)
    if sxx == 0:
        return None
    sxy = sum((x[i] - mx) * (y[i] - my) for i in range(n))
    b = sxy / sxx
    a = my - b * mx
    return a, b


def _latest_zscore(aligned: pl.DataFrame) -> float | None:
    """OLS-fit value_state ~ a + b*value_federal on all-but-latest overlapping weeks."""
    both = aligned.filter(pl.col("value_state").is_not_null() & pl.col("value_federal").is_not_null()).sort(
        "week_end"
    )
    if both.height < 7:  # need >=6 for the fit plus 1 latest point
        return None
    fed = both["value_federal"].to_list()
    st = both["value_state"].to_list()
    fit_fed, fit_state = fed[:-1], st[:-1]
    if len(fit_fed) < 6:
        return None
    fit = _ols_fit(fit_fed, fit_state)
    if fit is None:
        return None
    a, b = fit
    residuals = [fit_state[i] - (a + b * fit_fed[i]) for i in range(len(fit_fed))]
    n = len(residuals)
    mean_res = sum(residuals) / n
    std_res = math.sqrt(sum((r - mean_res) ** 2 for r in residuals) / n)
    if std_res == 0:
        return None
    latest_residual = st[-1] - (a + b * fed[-1])
    return latest_residual / std_res


def _same_direction_rate(aligned: pl.DataFrame) -> float | None:
    both = aligned.filter(pl.col("value_state").is_not_null() & pl.col("value_federal").is_not_null()).sort(
        "week_end"
    )
    st = both["value_state"].to_list()
    fed = both["value_federal"].to_list()
    if len(st) < 2:
        return None
    n_agree = 0
    n_usable = 0
    for i in range(1, len(st)):
        d_state = st[i] - st[i - 1]
        d_fed = fed[i] - fed[i - 1]
        if d_state == 0 or d_fed == 0:
            continue
        n_usable += 1
        if (d_state > 0) == (d_fed > 0):
            n_agree += 1
    if n_usable < 3:
        return None
    return n_agree / n_usable


def _log_ratio_stats(aligned: pl.DataFrame) -> tuple[float | None, float | None]:
    both = aligned.filter(
        (pl.col("value_state") > 0) & (pl.col("value_federal") > 0)
    )
    if both.height < 3:
        return None, None
    ratios = (both["value_state"] / both["value_federal"]).log10().to_list()
    n = len(ratios)
    mean = sum(ratios) / n
    std = math.sqrt(sum((r - mean) ** 2 for r in ratios) / n)
    return mean, std


def compute_pair_metrics(
    state_weekly: pl.DataFrame,
    federal_weekly: pl.DataFrame,
    *,
    compare: CompareConfig,
    as_of: date,
) -> PairMetrics:
    lo_days, hi_days = compare.lag_band_days
    lo_weeks = math.floor(lo_days / 7)
    hi_weeks = math.ceil(hi_days / 7)

    best_lag = lo_weeks
    best_corr: float | None = None
    best_abs = -1.0
    best_aligned = None

    for lag in range(lo_weeks, hi_weeks + 1):
        aligned = align_pair(state_weekly, federal_weekly, lag_weeks=lag)
        both = aligned.filter(pl.col("value_state").is_not_null() & pl.col("value_federal").is_not_null())
        if both.height < 3:
            continue
        st_t = _apply_transform(both["value_state"].to_list(), compare.transform)
        fed_t = _apply_transform(both["value_federal"].to_list(), compare.transform)
        xs, ys = _drop_none_pairs(st_t, fed_t)
        corr = spearman(xs, ys)
        if corr is None:
            continue
        if abs(corr) > best_abs:
            best_abs = abs(corr)
            best_corr = corr
            best_lag = lag
            best_aligned = aligned

    if best_aligned is None:
        # No lag produced a usable correlation; fall back to lag=0 alignment for
        # the other (non-correlation) metrics, so overlap/scale info isn't lost.
        best_aligned = align_pair(state_weekly, federal_weekly, lag_weeks=0)
        best_lag = 0
        best_corr = None

    both = best_aligned.filter(pl.col("value_state").is_not_null() & pl.col("value_federal").is_not_null())
    n_overlap = both.height
    log_ratio_mean, log_ratio_std = _log_ratio_stats(best_aligned)
    latest_z = _latest_zscore(best_aligned)
    same_dir = _same_direction_rate(best_aligned)

    return PairMetrics(
        n_overlap=n_overlap,
        best_lag_weeks=best_lag,
        spearman_corr=best_corr,
        log_ratio_mean=log_ratio_mean,
        log_ratio_std=log_ratio_std,
        latest_zscore=latest_z,
        same_direction_rate=same_dir,
    )


@dataclass(frozen=True)
class Verdict:
    status: str  # "ok" | "diverged" | "cold_start" | "insufficient_overlap" | "stale" | "missing_data"
    score: float
    evidence: str


def _hist_mean_std(history: pl.DataFrame, col: str) -> tuple[float, float, int] | None:
    if col not in history.columns:
        return None
    vals = history[col].drop_nulls().to_list()
    n = len(vals)
    if n == 0:
        return None
    mean = sum(vals) / n
    std = math.sqrt(sum((v - mean) ** 2 for v in vals) / n) if n > 1 else 0.0
    return mean, std, n


def divergence_verdict(
    current: PairMetrics,
    history: pl.DataFrame,
    *,
    min_history: int = 6,
    z_threshold: float = 3.0,
) -> Verdict:
    hist_spearman = _hist_mean_std(history, "spearman_corr")
    n_hist = hist_spearman[2] if hist_spearman is not None else 0

    if n_hist < min_history:
        return Verdict(status="cold_start", score=0.0, evidence=f"only {n_hist} historical runs (need {min_history})")

    components: list[tuple[str, float, str]] = []  # (name, score, evidence)

    if current.spearman_corr is not None:
        mean, std, _ = hist_spearman
        sd = max(std, 0.05)
        z = abs(current.spearman_corr - mean) / sd
        components.append(
            (
                "spearman_corr",
                z,
                f"spearman {mean:.2f}→{current.spearman_corr:.2f} (hist mean {mean:.2f}, sd {std:.2f})",
            )
        )

    hist_log_ratio = _hist_mean_std(history, "log_ratio_mean")
    if hist_log_ratio is not None and current.log_ratio_mean is not None:
        mean, std, _ = hist_log_ratio
        sd = max(std, 0.1)
        z = abs(current.log_ratio_mean - mean) / sd
        components.append(
            (
                "log_ratio_mean",
                z,
                f"log_ratio_mean {mean:.2f}→{current.log_ratio_mean:.2f} (hist mean {mean:.2f}, sd {std:.2f})",
            )
        )

    if current.latest_zscore is not None:
        z = abs(current.latest_zscore)
        components.append(("latest_zscore", z, f"latest_zscore {current.latest_zscore:.2f}"))

    if not components:
        return Verdict(status="ok", score=0.0, evidence="no comparable metrics this run")

    name, score, evidence = max(components, key=lambda c: c[1])
    status = "diverged" if score >= z_threshold else "ok"
    return Verdict(status=status, score=score, evidence=evidence)
