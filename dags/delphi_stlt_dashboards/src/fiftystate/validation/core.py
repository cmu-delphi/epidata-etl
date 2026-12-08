"""Orchestrate one pipeline's validation run.

Called two ways (same code path):
- from Pipeline.run() post-load, with the in-memory RawArtifact and frames;
- from scripts/validate.py, loading the latest raw artifact and processed
  parquet from disk (no re-fetch).

Checks are evaluated against the trailing history *before* this run's metrics
are appended, then the verdict is written as a per-run file under
data/validation/verdicts/structural/ and the metrics appended to the
per-pipeline history parquet.
"""

from __future__ import annotations

import logging
import re
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl

from fiftystate.common.paths import CANONICAL_DIR, RAW_DIR, pipeline_output_dir
from fiftystate.common.raw import RawArtifact
from fiftystate.validation import checks, history, metrics
from fiftystate.validation.model import Verdict, append_verdict

logger = logging.getLogger("fiftystate.validation")

_AS_OF_SUFFIX = re.compile(r"_(\d{4}-\d{2}-\d{2})$")


def load_latest_raw(state: str, source: str) -> RawArtifact | None:
    """Most recently persisted raw artifact, by sidecar mtime (as_of dir names
    may include the literal 'unknown', so lexical order is unreliable)."""
    base = RAW_DIR / state.lower() / source.lower()
    if not base.is_dir():
        return None
    candidates = [d for d in base.iterdir() if d.is_dir()]
    if not candidates:
        return None

    def _mtime(d: Path) -> float:
        sidecar = d / "_artifact.sha256"
        return sidecar.stat().st_mtime if sidecar.exists() else d.stat().st_mtime

    latest = max(candidates, key=_mtime)
    try:
        return RawArtifact.load(state, source, latest.name)
    except FileNotFoundError:
        return None


def load_latest_frames(state: str, source: str) -> dict[str, pl.DataFrame] | None:
    """Latest processed parquet per base output name (as_of-suffixed files
    collapse onto their base name).

    "Latest" is resolved per candidate by a sort key: a dated file's key is
    its parsed as_of date; an undated file's key is its mtime mapped to a
    date -- matching how load_latest_raw() above resolves raw artifacts by
    mtime. A plain string/lexical comparison of "" (undated) vs a date string
    would make ANY dated file always beat an undated one, even a fresh
    undated run that postdates it -- e.g. a stale dated file left over from
    before as_of-stamping was universal would then permanently shadow a
    fresh undated `data.parquet`. Comparing actual dates avoids that. Ties
    (same date) prefer the dated file, since its date is authoritative while
    an undated file's mtime-date is only a proxy.
    """
    directory = pipeline_output_dir(state, source, layer="processed")
    best: dict[str, tuple[tuple[date, int], Path]] = {}
    for path in directory.glob("*.parquet"):
        stem = path.stem
        match = _AS_OF_SUFFIX.search(stem)
        base = stem[: match.start()] if match else stem
        if match:
            sort_key = (date.fromisoformat(match.group(1)), 1)
        else:
            sort_key = (date.fromtimestamp(path.stat().st_mtime), 0)
        if base not in best or sort_key >= best[base][0]:
            best[base] = (sort_key, path)
    if not best:
        return None
    return {name: pl.read_parquet(path) for name, (_, path) in best.items()}


def load_last_two_canonical(state: str, source: str) -> tuple[pl.DataFrame | None, pl.DataFrame | None]:
    """The previous and latest canonical snapshots (by as_of in the file name)."""
    files = sorted((CANONICAL_DIR / state / source).glob("canonical_*.parquet"))
    if len(files) < 2:
        return None, None
    return pl.read_parquet(files[-2]), pl.read_parquet(files[-1])


def validate_pipeline(
    pipeline,
    *,
    raw: RawArtifact | None = None,
    frames: dict[str, pl.DataFrame] | None = None,
    as_of: date | None = None,
    persist: bool = True,
    today: date | None = None,
) -> Verdict:
    """Run every deterministic check for one pipeline and persist the verdict.

    `raw`/`frames` default to the latest artifacts on disk so this works
    standalone without re-fetching. Never raises on check outcomes — a bad
    pull yields a red verdict, not an exception.
    """
    state, source = pipeline.state, pipeline.source
    run_ts = datetime.now(timezone.utc)
    if raw is None:
        raw = load_latest_raw(state, source)
    if frames is None:
        frames = load_latest_frames(state, source)

    past = history.load_history(state, source)
    results = checks.ingest_checks(raw, past)
    results += checks.output_checks(
        frames,
        past,
        cadence_days=getattr(pipeline, "cadence_days", 7),
        staleness_days=getattr(pipeline, "staleness_days", None),
        date_column=getattr(pipeline, "date_column", None),
        today=today,
    )
    if drift := checks.series_drift_check(*load_last_two_canonical(state, source)):
        results.append(drift)
    verdict = Verdict.from_checks(
        pipeline_id=pipeline.pipeline_id,
        state=state,
        source=source,
        as_of=as_of,
        checks=results,
        run_ts=run_ts,
    )
    if persist:
        rows = metrics.collect_metric_rows(
            raw,
            frames,
            raw_digest=raw.checksum() if raw is not None else None,
            run_ts=run_ts,
            as_of=as_of,
            date_column=getattr(pipeline, "date_column", None),
        )
        history.append_history(state, source, rows)
        append_verdict(verdict)
    logger.info(
        "validation %s: %s (%d checks, %d non-green)",
        pipeline.pipeline_id,
        verdict.overall.value,
        len(verdict.checks),
        len(verdict.non_green()),
    )
    return verdict
