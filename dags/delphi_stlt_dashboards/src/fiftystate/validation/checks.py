"""Deterministic checks — pure functions from (current run, trailing history) to CheckResults.

Band policy (AGENTS.md): history-derived, not static
config. A value is in-band when within `BAND_N_MADS` scaled MADs of the
trailing median, with a relative floor so zero-variance history (identical
uploads) doesn't make the band degenerate.

Cold start: with fewer than MIN_HISTORY_RUNS prior runs, band checks return
GREEN with an explicit cold-start note (never yellow-spam a new source), and
per-column drift checks are skipped entirely.
"""

from __future__ import annotations

import json
import statistics
from datetime import date
from pathlib import Path

import polars as pl

from fiftystate.common.raw import RawArtifact
from fiftystate.validation import history as hist
from fiftystate.validation import metrics
from fiftystate.validation.model import CheckResult, Status

MIN_HISTORY_RUNS = 5
TRAILING_WINDOW = 30
BAND_N_MADS = 6.0
BAND_REL_FLOOR = 0.25

_MAINTENANCE_PHRASES = (
    "scheduled maintenance",
    "under maintenance",
    "undergoing maintenance",
    "service unavailable",
    "temporarily unavailable",
    "site is currently down",
    "503 service",
)
_TABULAR_EXTS = {".csv", ".tsv", ".txt"}


def band(values: list[float], n_mads: float = BAND_N_MADS, rel_floor: float = BAND_REL_FLOOR) -> tuple[float, float]:
    """[median - w, median + w], w = max(n_mads * scaled MAD, rel_floor * |median|)."""
    med = statistics.median(values)
    mad = statistics.median(abs(v - med) for v in values)
    width = max(n_mads * 1.4826 * mad, rel_floor * abs(med), 1.0)
    return med - width, med + width


def _cold_start_note(n_runs: int) -> str:
    return f"cold start: {n_runs} prior run(s) < {MIN_HISTORY_RUNS}; band not enforced"


def _band_check(
    check: str, stage: str, name: str, current: float, trailing_values: list[float], n_runs: int, unit: str
) -> CheckResult:
    if n_runs < MIN_HISTORY_RUNS or len(trailing_values) < MIN_HISTORY_RUNS:
        return CheckResult(check, stage, Status.GREEN, name=name, observed=current, note=_cold_start_note(n_runs))
    lo, hi = band(trailing_values)
    if lo <= current <= hi:
        return CheckResult(check, stage, Status.GREEN, name=name, observed=current, expected=[lo, hi])
    return CheckResult(
        check,
        stage,
        Status.YELLOW,
        name=name,
        observed=current,
        expected=[lo, hi],
        note=f"{unit} {current} outside trailing band [{lo:.1f}, {hi:.1f}] (n={len(trailing_values)})",
    )


# ---------------------------------------------------------------- ingest stage


def _text_head(content: bytes) -> str:
    head = content[:4096]
    if head[:2] in (b"\xff\xfe", b"\xfe\xff"):
        return head.decode("utf-16", errors="replace").lower()
    return head.decode("utf-8", errors="replace").lower()


def sniff_part(name: str, content: bytes) -> CheckResult | None:
    """'200 OK but garbage' heuristics for one raw part. None = nothing suspicious.

    Only parts whose extension implies a data format get the hard (red)
    format checks; extensionless parts (Tableau bodies etc.) and .html parts
    get only the soft maintenance-phrase sniff (yellow) to avoid false reds.
    """
    ext = Path(name).suffix.lower()
    if ext == ".pdf" and not content.startswith(b"%PDF"):
        return CheckResult(
            "raw_garbage_sniff", "ingest", Status.RED, name=name, note="missing %PDF magic in .pdf part"
        )
    if ext in {".xlsx", ".zip"} and not content.startswith(b"PK"):
        return CheckResult(
            "raw_garbage_sniff", "ingest", Status.RED, name=name, note=f"missing PK zip magic in {ext} part"
        )
    text = _text_head(content)
    stripped = text.lstrip("﻿ \t\r\n")
    if ext in (_TABULAR_EXTS | {".json"}) and stripped.startswith(("<!doctype", "<html")):
        return CheckResult(
            "raw_garbage_sniff", "ingest", Status.RED, name=name, note=f"HTML page where {ext} data expected"
        )
    if ext == ".json" and stripped[:1] not in ("{", "["):
        return CheckResult(
            "raw_garbage_sniff", "ingest", Status.RED, name=name, note="content of .json part is not JSON"
        )
    for phrase in _MAINTENANCE_PHRASES:
        if phrase in text:
            return CheckResult(
                "raw_garbage_sniff", "ingest", Status.YELLOW, name=name, note=f"maintenance phrase: {phrase!r}"
            )
    return None


def ingest_checks(raw: RawArtifact | None, history: pl.DataFrame) -> list[CheckResult]:
    if raw is None:
        return [
            CheckResult("raw_artifact_present", "ingest", Status.RED, note="no raw artifact found for this pipeline")
        ]
    results: list[CheckResult] = []
    for name, content in sorted(raw.parts.items()):
        if len(content) == 0:
            results.append(CheckResult("raw_empty_part", "ingest", Status.RED, name=name, note="part is 0 bytes"))
            continue
        sniffed = sniff_part(name, content)
        if sniffed is not None:
            results.append(sniffed)

    n_runs = hist.n_history_runs(history)
    raw_trailing = hist.trailing(history, "raw", "", TRAILING_WINDOW)
    total_bytes = sum(len(v) for v in raw.parts.values())
    byte_history = [float(b) for b in raw_trailing["bytes"].drop_nulls().to_list()]
    results.append(_band_check("raw_size_band", "ingest", "", total_bytes, byte_history, n_runs, "bytes"))

    part_history = raw_trailing["n_parts"].drop_nulls().to_list()
    if part_history and part_history[-1] != len(raw.parts):
        results.append(
            CheckResult(
                "raw_part_count",
                "ingest",
                Status.YELLOW,
                observed=len(raw.parts),
                expected=part_history[-1],
                note=f"part count changed: {part_history[-1]} -> {len(raw.parts)}",
            )
        )
    else:
        results.append(CheckResult("raw_part_count", "ingest", Status.GREEN, observed=len(raw.parts)))
    return results


# ---------------------------------------------------------------- output stage


def _staleness_check(
    frame_name: str,
    df: pl.DataFrame,
    *,
    date_column: str | None,
    cadence_days: int,
    staleness_days: int | None,
    today: date,
) -> list[CheckResult]:
    detected = metrics.detect_date_series(df, override=date_column)
    if detected is None:
        return [
            CheckResult(
                "data_staleness",
                "output",
                Status.GREEN,
                name=frame_name,
                note="no date column detected; staleness not checked",
            )
        ]
    col, series = detected
    dates = series.drop_nulls()
    if dates.is_empty():
        return [
            CheckResult(
                "data_staleness", "output", Status.YELLOW, name=frame_name, note=f"date column {col!r} is all null"
            )
        ]
    max_date = dates.max()
    threshold = staleness_days if staleness_days is not None else 2 * cadence_days + 7
    age = (today - max_date).days
    results = [
        CheckResult(
            "data_staleness",
            "output",
            Status.YELLOW if age > threshold else Status.GREEN,
            name=frame_name,
            observed=max_date.isoformat(),
            expected=f"within {threshold}d of {today.isoformat()}",
            note=(f"max data date {max_date.isoformat()} is {age}d old (threshold {threshold}d, col {col!r})"),
        )
    ]
    # Continuity: only the newest interval, so a healed gap ages out instead of
    # yellow-flagging forever.
    distinct = dates.unique().sort()
    if distinct.len() >= 6:
        gaps = distinct.diff().drop_nulls().dt.total_days().to_list()
        modal_gap = statistics.mode(gaps)
        last_gap = gaps[-1]
        if modal_gap > 0 and last_gap > 2 * modal_gap:
            results.append(
                CheckResult(
                    "date_continuity",
                    "output",
                    Status.YELLOW,
                    name=frame_name,
                    observed=last_gap,
                    expected=modal_gap,
                    note=f"latest date interval {last_gap}d vs typical {modal_gap}d (col {col!r})",
                )
            )
        else:
            results.append(
                CheckResult("date_continuity", "output", Status.GREEN, name=frame_name, observed=last_gap)
            )
    return results


def _schema_check(frame_name: str, df: pl.DataFrame, history: pl.DataFrame) -> CheckResult:
    prev_frame = hist.last_run_rows(history, "frame").filter(pl.col("name") == frame_name)
    if prev_frame.is_empty():
        return CheckResult(
            "schema_fingerprint", "output", Status.GREEN, name=frame_name, note="no prior run to compare schema"
        )
    prev_fp = prev_frame["schema_fp"][0]
    current_fp = metrics.schema_fingerprint(df)
    if current_fp == prev_fp:
        return CheckResult("schema_fingerprint", "output", Status.GREEN, name=frame_name, observed=current_fp)
    prev_cols = {
        n.removeprefix(f"{frame_name}/")
        for n in hist.last_run_rows(history, "column")["name"].to_list()
        if n.startswith(f"{frame_name}/")
    }
    added = sorted(set(df.columns) - prev_cols)
    removed = sorted(prev_cols - set(df.columns))
    return CheckResult(
        "schema_fingerprint",
        "output",
        Status.YELLOW,
        name=frame_name,
        observed=current_fp,
        expected=prev_fp,
        note=f"schema changed; added={added} removed={removed}" if (added or removed) else "column dtype(s) changed",
    )


def _all_null_column_checks(frame_name: str, df: pl.DataFrame) -> list[CheckResult]:
    """Flag wholly-null columns. Runs at COLD START — no history required.

    `_column_checks`'s null-jump catch needs a trailing window, so a column
    that is already dead on a pipeline's first run passes green and stays
    green: there is no "jump" to detect, because it was never alive. That is
    exactly how in/flu_virologic shipped a measure column of pathogen names
    and then (after the decoder stopped passing those through) a column of
    pure nulls, both times rated green.

    A column present in the schema but empty of data is a broken parse, not a
    quiet week — an empty *frame* is already RED via `row_count`, and a column
    is the same failure at finer granularity. Yellow rather than red because a
    genuinely optional upstream column can legitimately be empty, and this
    check cannot tell those apart without history.
    """
    results: list[CheckResult] = []
    if df.height == 0:  # already reported by the row_count check
        return results
    dead = [col for col in df.columns if df[col].null_count() == df.height]
    for col in dead:
        results.append(
            CheckResult(
                "column_all_null",
                "output",
                Status.YELLOW,
                name=f"{frame_name}/{col}",
                observed=0,
                expected=df.height,
                note="column is entirely null — likely a parse/decode failure for this column",
            )
        )
    return results


def _column_checks(frame_name: str, df: pl.DataFrame, history: pl.DataFrame, n_runs: int) -> list[CheckResult]:
    """Null-fraction jumps, numeric range envelope, categorical domain drift.

    Skipped during cold start. Greens are aggregated into one result per frame
    to keep verdicts compact across wide frames.
    """
    if n_runs < MIN_HISTORY_RUNS:
        return []
    results: list[CheckResult] = []
    n_ok = 0
    for col in df.columns:
        name = f"{frame_name}/{col}"
        trail = hist.trailing(history, "column", name, TRAILING_WINDOW)
        if trail.height < MIN_HISTORY_RUNS:
            continue
        series = df[col]
        null_frac = (series.null_count() / series.len()) if series.len() else 0.0
        hist_null = statistics.median(trail["null_frac"].drop_nulls().to_list() or [0.0])
        if null_frac > 0.95 and hist_null < 0.5:
            results.append(
                CheckResult(
                    "column_null_jump",
                    "output",
                    Status.YELLOW,
                    name=name,
                    observed=round(null_frac, 3),
                    expected=round(hist_null, 3),
                    note="column became (almost) all-null",
                )
            )
            continue
        if series.dtype.is_numeric():
            non_null = series.drop_nulls()
            mins = trail["num_min"].drop_nulls().to_list()
            maxs = trail["num_max"].drop_nulls().to_list()
            if not non_null.is_empty() and mins and maxs:
                lo, hi = min(mins), max(maxs)
                pad = 0.1 * (hi - lo) + 1e-9
                cur_min, cur_max = float(non_null.min()), float(non_null.max())
                if cur_min < lo - pad or cur_max > hi + pad:
                    results.append(
                        CheckResult(
                            "column_range",
                            "output",
                            Status.YELLOW,
                            name=name,
                            observed=[cur_min, cur_max],
                            expected=[lo, hi],
                            note="numeric values outside historical envelope (+10% pad)",
                        )
                    )
                    continue
        elif series.dtype == pl.String:
            domains = [set(json.loads(d)) for d in trail["domain"].drop_nulls().to_list()]
            if domains and series.n_unique() <= metrics.MAX_DOMAIN_CARDINALITY:
                hist_union = set().union(*domains)
                current = {v[: metrics._DOMAIN_VALUE_MAXLEN] for v in series.drop_nulls().unique().to_list()}
                disappeared = sorted(hist_union - current)
                new = sorted(current - hist_union)
                if disappeared:
                    results.append(
                        CheckResult(
                            "categorical_domain",
                            "output",
                            Status.YELLOW,
                            name=name,
                            observed=sorted(current)[:20],
                            expected=sorted(hist_union)[:20],
                            note=f"categorical values disappeared: {disappeared[:10]}"
                            + (f"; new values: {new[:10]}" if new else ""),
                        )
                    )
                    continue
                if new:
                    results.append(
                        CheckResult(
                            "categorical_domain",
                            "output",
                            Status.GREEN,
                            name=name,
                            note=f"new categorical values (informational): {new[:10]}",
                        )
                    )
                    continue
        n_ok += 1
    if n_ok:
        results.append(
            CheckResult(
                "column_checks", "output", Status.GREEN, name=frame_name, note=f"{n_ok} column(s) within history"
            )
        )
    return results


def output_checks(
    frames: dict[str, pl.DataFrame] | None,
    history: pl.DataFrame,
    *,
    cadence_days: int,
    staleness_days: int | None,
    date_column: str | None,
    today: date | None = None,
) -> list[CheckResult]:
    today = today or date.today()
    if not frames:
        return [CheckResult("output_present", "output", Status.RED, note="no processed output found")]
    results: list[CheckResult] = []
    n_runs = hist.n_history_runs(history)

    prev_frames = set(hist.last_run_rows(history, "frame")["name"].to_list())
    for missing in sorted(prev_frames - set(frames)):
        results.append(
            CheckResult(
                "output_frame_missing",
                "output",
                Status.RED,
                name=missing,
                note="frame present in previous run is missing",
            )
        )

    for name, df in sorted(frames.items()):
        if df.height == 0:
            results.append(CheckResult("row_count", "output", Status.RED, name=name, note="0 rows"))
            continue
        trail = hist.trailing(history, "frame", name, TRAILING_WINDOW)
        row_history = [float(r) for r in trail["rows"].drop_nulls().to_list()]
        results.append(_band_check("row_count_band", "output", name, df.height, row_history, n_runs, "rows"))
        results.append(_schema_check(name, df, history))
        results.extend(
            _staleness_check(
                name,
                df,
                date_column=date_column,
                cadence_days=cadence_days,
                staleness_days=staleness_days,
                today=today,
            )
        )
        results.extend(_all_null_column_checks(name, df))
        results.extend(_column_checks(name, df, history, n_runs))
    return results


def _series_keys(df: pl.DataFrame) -> set[str]:
    """Per measure: its stratum dimensions (`m [age;sex]`) and each `key=value` (`m [age=0-4]`).

    Cross-tab cells are split into their parts, so a sparse cell like
    `age=40-44;sex=Unknown` coming and going doesn't count while both values
    persist elsewhere in the measure.
    """
    keys: set[str] = set()
    for m, s in df.select("measure", "stratum").unique().iter_rows():
        if s is None:
            keys.add(m)
            continue
        parts = s.split(";")
        keys.add(f"{m} [{';'.join(p.split('=', 1)[0] for p in parts)}]")
        keys.update(f"{m} [{p}]" for p in parts)
    return keys


def series_drift_check(prev: pl.DataFrame | None, curr: pl.DataFrame | None) -> CheckResult | None:
    """Yellow when a measure, its stratum dimensions, or a stratum value ends or starts between pulls.

    Catches upstream splits and renames (an age group split in two, flu split
    into A and B) so the drift gets documented. Policy: notes/series-drift.md.
    """
    if prev is None or curr is None:
        return None
    before, after = _series_keys(prev), _series_keys(curr)
    ended, started = sorted(before - after), sorted(after - before)
    if not ended and not started:
        return CheckResult("series_drift", "output", Status.GREEN, observed=len(after))
    parts = []
    if ended:
        parts.append(f"ended: {', '.join(ended)}")
    if started:
        parts.append(f"started: {', '.join(started)}")
    return CheckResult(
        "series_drift",
        "output",
        Status.YELLOW,
        note="; ".join(parts) + " (document in the source README, see notes/series-drift.md)",
        observed={"ended": ended, "started": started},
    )
