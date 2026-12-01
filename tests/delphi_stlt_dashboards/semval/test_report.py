"""Report rendering tests: no network, small synthetic frames."""

from __future__ import annotations

import datetime

import polars as pl

from fiftystate.semval.compare import RESULT_SCHEMA
from fiftystate.semval.report import _pair_svg, render_report, write_report


def _results_frame() -> pl.DataFrame:
    rows = [
        {
            "pair_id": "xx/src:sig--fed:sig",
            "as_of": datetime.date(2023, 8, 1),
            "status": "ok",
            "score": 0.5,
            "evidence": "spearman 0.80->0.78",
            "confidence": "medium",
            "n_overlap": 30,
            "best_lag_weeks": 1,
            "spearman_corr": 0.78,
            "log_ratio_mean": 0.3,
            "log_ratio_std": 0.05,
            "latest_zscore": 0.5,
            "same_direction_rate": 0.8,
        },
        {
            "pair_id": "xx/nomatch:sig--no_federal_match",
            "as_of": datetime.date(2023, 8, 1),
            "status": "no_federal_match",
            "score": 0.0,
            "evidence": "no federal match on record",
            "confidence": "high",
            "n_overlap": None,
            "best_lag_weeks": None,
            "spearman_corr": None,
            "log_ratio_mean": None,
            "log_ratio_std": None,
            "latest_zscore": None,
            "same_direction_rate": None,
        },
    ]
    return pl.DataFrame(rows, schema=RESULT_SCHEMA)


def _series_frame(n: int = 10) -> pl.DataFrame:
    start = datetime.date(2023, 1, 7)
    weeks = [start + datetime.timedelta(weeks=i) for i in range(n)]
    return pl.DataFrame(
        {
            "week_end": weeks,
            "value_state": [float(i) for i in range(n)],
            "value_federal": [float(2 * i) for i in range(n)],
        },
        schema={"week_end": pl.Date, "value_state": pl.Float64, "value_federal": pl.Float64},
    )


def test_pair_svg_handles_short_series():
    empty = pl.DataFrame(
        {"week_end": [datetime.date(2023, 1, 7)], "value_state": [1.0], "value_federal": [2.0]},
        schema={"week_end": pl.Date, "value_state": pl.Float64, "value_federal": pl.Float64},
    )
    svg = _pair_svg(empty)
    assert "<svg" in svg
    assert "not enough" in svg


def test_pair_svg_renders_polylines():
    svg = _pair_svg(_series_frame())
    assert "<svg" in svg
    assert svg.count("<polyline") == 2


def test_render_report_contains_pair_and_svg():
    results = _results_frame()
    series = {"xx/src:sig--fed:sig": _series_frame()}
    as_of = datetime.date(2023, 8, 1)

    html_out = render_report(results, series, as_of=as_of)

    assert "xx/src:sig--fed:sig" in html_out
    assert "xx/nomatch:sig--no_federal_match" in html_out
    assert "<svg" in html_out
    assert as_of.isoformat() in html_out


def test_render_report_skips_pairs_without_series():
    results = _results_frame()
    html_out = render_report(results, series={}, as_of=datetime.date(2023, 8, 1))
    assert "No plottable pairs" in html_out


def test_write_report_writes_file(tmp_path):
    results = _results_frame()
    series = {"xx/src:sig--fed:sig": _series_frame()}
    as_of = datetime.date(2023, 8, 1)

    out_path = write_report(results, series, as_of=as_of, out_dir=tmp_path / "reports")

    assert out_path.exists()
    assert out_path.name == "semval_2023-08-01.html"
    content = out_path.read_text()
    assert "xx/src:sig--fed:sig" in content
