"""Static self-contained weekly HTML report (see notes/STATE.md).

No JS dependencies -- inline CSS, inline SVG. Archived one file per week so
slow drift across weeks is visible by diffing/eyeballing successive reports.
"""

from __future__ import annotations

import html
import logging
from datetime import date
from pathlib import Path

import polars as pl

from fiftystate.common import paths
from fiftystate.semval import align
from fiftystate.semval.compare import load_federal_series, load_state_series
from fiftystate.semval.mapping import SignalPair

log = logging.getLogger("fiftystate.semval.report")

DEFAULT_OUT_DIR = paths.DATA_ROOT / "reports" / "semval"

_STATUS_COLORS = {
    "ok": "#1a7f37",
    "diverged": "#cf222e",
    "cold_start": "#9a6700",
    "insufficient_overlap": "#6e7781",
    "stale": "#9a6700",
    "missing_data": "#6e7781",
    "no_federal_match": "#6e7781",
}


def _status_badge(status: str) -> str:
    color = _STATUS_COLORS.get(status, "#6e7781")
    return f'<span style="color:{color};font-weight:600">{html.escape(status)}</span>'


def _fmt(value: float | None, digits: int = 3) -> str:
    if value is None:
        return "—"
    return f"{value:.{digits}f}"


def collect_series(
    pairs: tuple[SignalPair, ...],
    *,
    as_of: date,
    processed_root: Path,
    raw_root: Path,
) -> dict[str, pl.DataFrame]:
    """Aligned (week_end, value_state, value_federal) frames for plotting, per comparable pair."""
    series: dict[str, pl.DataFrame] = {}
    for pair in pairs:
        if not pair.comparable:
            continue
        assert pair.federal_signal is not None
        state_df = load_state_series(pair.state_signal, processed_root=processed_root, raw_root=raw_root)
        federal_df = load_federal_series(
            pair.federal_signal, processed_root=processed_root, state=pair.state_signal.state
        )
        if state_df is None or federal_df is None:
            continue
        state_weekly = align.to_weekly(
            state_df,
            date_col="date",
            value_col="value",
            convention=pair.state_signal.week_convention,
            agg=pair.compare.agg,
        )
        if pair.compare.per_capita:
            state_weekly = align.per_capita(state_weekly, state=pair.state_signal.state)
        federal_weekly = federal_df.sort("week_end")
        aligned = align.align_pair(state_weekly, federal_weekly, lag_weeks=0)
        if aligned.height > 0:
            series[pair.id] = aligned
    return series


def _normalize(values: list[float]) -> list[float]:
    lo, hi = min(values), max(values)
    if hi == lo:
        return [0.5 for _ in values]
    return [(v - lo) / (hi - lo) for v in values]


def _polyline(xs: list[float], ys: list[float], width: int, height: int, pad: int) -> str:
    n = len(xs)
    if n == 0:
        return ""
    x_norm = _normalize(xs) if n > 1 else [0.5]
    points = []
    for i in range(n):
        x = pad + x_norm[i] * (width - 2 * pad)
        y = height - pad - ys[i] * (height - 2 * pad)
        points.append(f"{x:.1f},{y:.1f}")
    return " ".join(points)


def _pair_svg(frame: pl.DataFrame, *, width: int = 640, height: int = 160) -> str:
    """Two-line SVG: state solid, federal dashed. Min-max normalized per series.

    Handles <2 points by returning a small "not enough data" placeholder --
    a polyline needs at least two points to draw a shape.
    """
    frame = frame.sort("week_end")
    if frame.height < 2:
        return (
            f'<svg width="{width}" height="{height}" viewBox="0 0 {width} {height}">'
            f'<text x="{width / 2}" y="{height / 2}" text-anchor="middle" '
            f'font-size="12" fill="#6e7781">not enough overlapping data</text></svg>'
        )

    pad = 24
    weeks = frame["week_end"].to_list()
    xs = [float(w.toordinal()) for w in weeks]
    state_vals = _normalize(frame["value_state"].to_list())
    fed_vals = _normalize(frame["value_federal"].to_list())

    state_points = _polyline(xs, state_vals, width, height, pad)
    fed_points = _polyline(xs, fed_vals, width, height, pad)

    first_label = weeks[0].isoformat()
    last_label = weeks[-1].isoformat()

    return f"""<svg width="{width}" height="{height}" viewBox="0 0 {width} {height}" xmlns="http://www.w3.org/2000/svg">
  <rect x="0" y="0" width="{width}" height="{height}" fill="none" />
  <polyline points="{state_points}" fill="none" stroke="#1f6feb" stroke-width="2" />
  <polyline points="{fed_points}" fill="none" stroke="#cf222e" stroke-width="2" stroke-dasharray="5,4" />
  <text x="{pad}" y="{height - 4}" font-size="10" fill="#6e7781">{html.escape(first_label)}</text>
  <text x="{width - pad}" y="{height - 4}" font-size="10" fill="#6e7781" text-anchor="end">
    {html.escape(last_label)}</text>
  <text x="{pad}" y="12" font-size="10" fill="#1f6feb">state (solid)</text>
  <text x="{width - pad}" y="12" font-size="10" fill="#cf222e" text-anchor="end">federal (dashed)</text>
</svg>"""


_CSS = """
body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 2rem; color: #1f2328; }
h1 { margin-bottom: 0.25rem; }
.summary { color: #57606a; margin-bottom: 1.5rem; }
table { border-collapse: collapse; width: 100%; margin-bottom: 2rem; font-size: 0.9rem; }
th, td { border-bottom: 1px solid #d0d7de; padding: 0.35rem 0.6rem; text-align: left; }
th { background: #f6f8fa; }
tr:hover { background: #f6f8fa; }
.charts { display: flex; flex-direction: column; gap: 1.5rem; }
.chart-card { border: 1px solid #d0d7de; border-radius: 6px; padding: 0.75rem; }
.chart-card h3 { margin: 0 0 0.5rem 0; font-size: 0.95rem; font-family: monospace; }
code { font-family: monospace; background: #f6f8fa; padding: 0.1rem 0.3rem; border-radius: 3px; }
"""


def render_report(
    results: pl.DataFrame,
    series: dict[str, pl.DataFrame],
    *,
    as_of: date,
    top_n: int = 20,
) -> str:
    counts = results.group_by("status").len().sort("len", descending=True)
    counts_str = ", ".join(f"{row['status']}: {row['len']}" for row in counts.iter_rows(named=True))

    ordered = results.sort("score", descending=True)

    rows_html = []
    for row in ordered.iter_rows(named=True):
        rows_html.append(
            "<tr>"
            f"<td><code>{html.escape(row['pair_id'])}</code></td>"
            f"<td>{_status_badge(row['status'])}</td>"
            f"<td>{_fmt(row['score'], 2)}</td>"
            f"<td>{html.escape(row['evidence'] or '')}</td>"
            f"<td>{html.escape(row['confidence'])}</td>"
            f"<td>{row['n_overlap'] if row['n_overlap'] is not None else '—'}</td>"
            f"<td>{row['best_lag_weeks'] if row['best_lag_weeks'] is not None else '—'}</td>"
            f"<td>{_fmt(row['spearman_corr'])}</td>"
            f"<td>{_fmt(row['log_ratio_mean'])}</td>"
            f"<td>{_fmt(row['latest_zscore'])}</td>"
            "</tr>"
        )

    table_html = f"""
<table>
  <thead>
    <tr>
      <th>pair</th><th>status</th><th>score</th><th>evidence</th><th>confidence</th>
      <th>n_overlap</th><th>lag (wk)</th><th>spearman</th><th>log_ratio</th><th>z</th>
    </tr>
  </thead>
  <tbody>
    {"".join(rows_html)}
  </tbody>
</table>
"""

    comparable_ordered = ordered.filter(pl.col("status").is_in(["ok", "diverged", "cold_start"]))
    chart_cards = []
    for row in comparable_ordered.head(top_n).iter_rows(named=True):
        pair_id = row["pair_id"]
        frame = series.get(pair_id)
        if frame is None:
            continue
        svg = _pair_svg(frame)
        chart_cards.append(
            f'<div class="chart-card"><h3>{html.escape(pair_id)} '
            f'&mdash; {_status_badge(row["status"])} (score {_fmt(row["score"], 2)})</h3>{svg}</div>'
        )

    charts_html = f'<div class="charts">{"".join(chart_cards)}</div>' if chart_cards else "<p>No plottable pairs.</p>"

    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Semantic validation report — {as_of.isoformat()}</title>
<style>{_CSS}</style>
</head>
<body>
<h1>Semantic validation report</h1>
<p class="summary">as_of {as_of.isoformat()} &middot; {results.height} pairs &middot; {counts_str}</p>
{table_html}
<h2>Top {top_n} comparable pairs</h2>
{charts_html}
</body>
</html>
"""


def write_report(
    results: pl.DataFrame,
    series: dict[str, pl.DataFrame],
    *,
    as_of: date,
    out_dir: Path | None = None,
) -> Path:
    out_dir = out_dir or DEFAULT_OUT_DIR
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"semval_{as_of.isoformat()}.html"
    out_path.write_text(render_report(results, series, as_of=as_of))
    log.info("wrote report to %s", out_path)
    return out_path
