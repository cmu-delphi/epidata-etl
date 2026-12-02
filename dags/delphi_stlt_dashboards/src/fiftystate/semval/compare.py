"""Comparison runner: pairs in the signal map -> persisted PairMetrics + verdict.

One row per pair, always -- including ``no_federal_match`` pairs (explicit is
the point, see notes/STATE.md). Persisted as parquet
keyed by ``as_of``, which doubles as the metric history the divergence check
compares itself against (metrics.divergence_verdict).
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, fields
from datetime import date
from pathlib import Path

import polars as pl

from fiftystate.common import paths
from fiftystate.common.io import read_parquet, write_parquet
from fiftystate.semval import align, metrics
from fiftystate.semval.mapping import FederalSignal, SignalMap, SignalPair, StateSignal, load_signal_map

log = logging.getLogger("fiftystate.semval.compare")

# Explicit schema so an all-null column (e.g. every pair missing data this run)
# still round-trips through parquet with the right dtype.
RESULT_SCHEMA: dict[str, pl.PolarsDataType] = {
    "pair_id": pl.Utf8,
    "as_of": pl.Date,
    "status": pl.Utf8,
    "score": pl.Float64,
    "evidence": pl.Utf8,
    "confidence": pl.Utf8,
    "n_overlap": pl.Int64,
    "best_lag_weeks": pl.Int64,
    "spearman_corr": pl.Float64,
    "log_ratio_mean": pl.Float64,
    "log_ratio_std": pl.Float64,
    "latest_zscore": pl.Float64,
    "same_direction_rate": pl.Float64,
}


@dataclass(frozen=True)
class PairResult:
    pair_id: str
    status: str
    score: float
    evidence: str
    confidence: str
    as_of: date
    n_overlap: int | None = None
    best_lag_weeks: int | None = None
    spearman_corr: float | None = None
    log_ratio_mean: float | None = None
    log_ratio_std: float | None = None
    latest_zscore: float | None = None
    same_direction_rate: float | None = None

    def to_row(self) -> dict:
        return {f.name: getattr(self, f.name) for f in fields(self)}


_AS_OF_SUFFIX = re.compile(r"_(\d{4}-\d{2}-\d{2})$")


def _latest_parquet(directory: Path, basename: str) -> Path | None:
    """Most recently as-of dated file matching ``{basename}*.parquet`` in directory.

    Selecting by file mtime alone is wrong here: replaying an old as_of gives
    the replayed (old, dated) file a fresh mtime, which would make semval
    treat that stale season's data as current. So prefer the candidate whose
    filename encodes the max parsed as_of date; only fall back to mtime among
    undated candidates (there's no date to parse), and only as a last resort
    when nothing is dated at all.
    """
    if not directory.is_dir():
        return None
    matches = list(directory.glob(f"{basename}*.parquet"))
    if not matches:
        return None
    dated: list[tuple[date, Path]] = []
    for path in matches:
        match = _AS_OF_SUFFIX.search(path.stem)
        if match:
            dated.append((date.fromisoformat(match.group(1)), path))
    if dated:
        return max(dated, key=lambda t: t[0])[1]
    return max(matches, key=lambda p: p.stat().st_mtime)


def load_state_series(
    sig: StateSignal, *, processed_root: Path, raw_root: Path
) -> pl.DataFrame | None:
    """Latest parquet for ``sig``, preferring processed_root, falling back to raw_root
    (many legacy pipelines still write parquet to the raw layer)."""
    candidates = [
        processed_root / sig.state.lower() / sig.source.lower(),
        raw_root / sig.state.lower() / sig.source.lower(),
    ]
    path = None
    for directory in candidates:
        path = _latest_parquet(directory, sig.output)
        if path is not None:
            break
    if path is None:
        return None

    df = read_parquet(path)
    if sig.date_col not in df.columns or sig.signal not in df.columns:
        return None

    if sig.geo_level == "county":
        assert sig.geo_col is not None
        if sig.geo_col not in df.columns:
            return None
        df = align.sum_to_state(df, date_col=sig.date_col, value_col=sig.signal, geo_col=sig.geo_col)

    return df.select(
        pl.col(sig.date_col).alias("date"),
        pl.col(sig.signal).alias("value"),
    )


def load_federal_series(
    sig: FederalSignal, *, processed_root: Path, state: str
) -> pl.DataFrame | None:
    """Latest federal parquet for ``sig``, filtered to ``state`` (geo_value)."""
    directory = processed_root / "us" / f"epidata_{sig.data_source}"
    path = _latest_parquet(directory, sig.signal)
    if path is None:
        return None

    df = read_parquet(path)
    required = {"geo_value", "week_end", "value"}
    if not required.issubset(df.columns):
        return None

    df = df.filter(pl.col("geo_value") == state.lower())
    return df.select(pl.col("week_end"), pl.col("value"))


def _metrics_dir(processed_root: Path) -> Path:
    """data/{processed_root}/_validation/semantic/ -- where the runner persists metrics.

    Built directly from ``processed_root`` rather than via
    ``paths.pipeline_output_dir`` -- that helper always resolves against the
    global ``paths.PROCESSED_DIR``, which would ignore an injected root (tests
    pass a tmp_path root).
    """
    directory = processed_root / "_validation" / "semantic"
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def _load_history(*, processed_root: Path, as_of: date, pair_id: str) -> pl.DataFrame:
    """Concat of every persisted metrics_*.parquet except the current as_of, for one pair."""
    directory = _metrics_dir(processed_root)
    current_path = directory / f"metrics_{as_of.isoformat()}.parquet"
    frames = []
    for match in sorted(directory.glob("metrics_*.parquet")):
        if match == current_path:
            continue
        frames.append(read_parquet(match))
    if not frames:
        return pl.DataFrame(schema=RESULT_SCHEMA)
    history = pl.concat(frames, how="vertical_relaxed")
    return history.filter(pl.col("pair_id") == pair_id).sort("as_of")


def compare_pair(
    pair: SignalPair,
    *,
    as_of: date,
    processed_root: Path,
    raw_root: Path,
    history: pl.DataFrame,
) -> PairResult:
    base = dict(pair_id=pair.id, as_of=as_of, confidence=pair.confidence)

    if not pair.comparable:
        return PairResult(**base, status="no_federal_match", score=0.0, evidence="no federal match on record")

    assert pair.federal_signal is not None
    state_df = load_state_series(pair.state_signal, processed_root=processed_root, raw_root=raw_root)
    federal_df = load_federal_series(pair.federal_signal, processed_root=processed_root, state=pair.state_signal.state)

    if state_df is None or federal_df is None:
        missing = []
        if state_df is None:
            missing.append("state")
        if federal_df is None:
            missing.append("federal")
        return PairResult(**base, status="missing_data", score=0.0, evidence=f"missing series: {', '.join(missing)}")

    state_weekly = align.to_weekly(
        state_df,
        date_col="date",
        value_col="value",
        convention=pair.state_signal.week_convention,
        agg=pair.compare.agg,
    )
    if pair.compare.per_capita:
        state_weekly = align.per_capita(state_weekly, state=pair.state_signal.state)

    federal_weekly = federal_df.rename({"week_end": "week_end", "value": "value"}).sort("week_end")

    lag0 = align.align_pair(state_weekly, federal_weekly, lag_weeks=0)
    gate = metrics.coverage_gate(lag0, as_of=as_of)
    if gate.status != "ok":
        return PairResult(
            **base,
            status=gate.status,
            score=0.0,
            evidence=f"n_overlap={gate.n_overlap}, last_common_week={gate.last_common_week}",
            n_overlap=gate.n_overlap,
        )

    pair_metrics = metrics.compute_pair_metrics(state_weekly, federal_weekly, compare=pair.compare, as_of=as_of)
    verdict = metrics.divergence_verdict(pair_metrics, history)

    return PairResult(
        **base,
        status=verdict.status,
        score=verdict.score,
        evidence=verdict.evidence,
        n_overlap=pair_metrics.n_overlap,
        best_lag_weeks=pair_metrics.best_lag_weeks,
        spearman_corr=pair_metrics.spearman_corr,
        log_ratio_mean=pair_metrics.log_ratio_mean,
        log_ratio_std=pair_metrics.log_ratio_std,
        latest_zscore=pair_metrics.latest_zscore,
        same_direction_rate=pair_metrics.same_direction_rate,
    )


def run_comparisons(
    *,
    as_of: date,
    map_path: Path | None = None,
    processed_root: Path | None = None,
    raw_root: Path | None = None,
) -> pl.DataFrame:
    processed_root = processed_root or paths.PROCESSED_DIR
    raw_root = raw_root or paths.RAW_DIR
    signal_map: SignalMap = load_signal_map(map_path)

    rows = []
    for pair in signal_map.pairs:
        history = _load_history(processed_root=processed_root, as_of=as_of, pair_id=pair.id)
        result = compare_pair(pair, as_of=as_of, processed_root=processed_root, raw_root=raw_root, history=history)
        log.info("pair %s -> %s (score=%.2f)", pair.id, result.status, result.score)
        rows.append(result.to_row())

    out = pl.DataFrame(rows, schema=RESULT_SCHEMA)

    out_path = _metrics_dir(processed_root) / f"metrics_{as_of.isoformat()}.parquet"
    write_parquet(out, out_path)
    log.info("wrote %d pair results to %s", out.height, out_path)
    return out
