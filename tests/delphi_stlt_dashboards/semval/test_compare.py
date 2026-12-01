"""Runner-level tests: signal map -> persisted comparison metrics.

No network. Builds a tiny synthetic world under tmp_path roots: a fake state
parquet, a fake federal parquet, and a signal_map.toml pairing them (plus a
no_federal_match pair and a pair with no parquet on disk, per the mapping's
worked-example shapes -- see tests/semval/test_mapping.py).
"""

from __future__ import annotations

import datetime
import math
import os
from pathlib import Path

import polars as pl

from fiftystate.semval import faults
from fiftystate.semval.compare import _latest_parquet, run_comparisons

MAP_TOML = """
version = 1

[[pair]]
id = "xx/src:sig--fed:sig"
status = "candidate"
confidence = "medium"

[pair.state]
state = "xx"
source = "src"
signal = "value"
date_col = "report_date"

[pair.federal]
data_source = "fed"
signal = "sig"

[pair.compare]
lag_band_days = [-7, 7]
transform = "diff"
agg = "mean"

[[pair]]
id = "xx/nomatch:sig--no_federal_match"
status = "no_federal_match"
confidence = "high"

[pair.state]
state = "xx"
source = "nomatch"
signal = "value"

[[pair]]
id = "xx/missing:sig--fed:sig"
status = "candidate"
confidence = "low"

[pair.state]
state = "xx"
source = "missing"
signal = "value"

[pair.federal]
data_source = "fed"
signal = "sig"

[[pair]]
id = "xx/short:sig--fed:sig"
status = "candidate"
confidence = "low"

[pair.state]
state = "xx"
source = "short"
signal = "value"

[pair.federal]
data_source = "fed"
signal = "sig"
"""


def _write_map(tmp_path: Path) -> Path:
    path = tmp_path / "signal_map.toml"
    path.write_text(MAP_TOML)
    return path


def _weekly_dates(start: datetime.date, n: int) -> list[datetime.date]:
    return [start + datetime.timedelta(weeks=i) for i in range(n)]


def _write_state_parquet(
    processed_root: Path,
    *,
    state: str,
    source: str,
    dates: list[datetime.date],
    values: list[float],
    as_of_suffix: str | None = None,
) -> None:
    directory = processed_root / state / source
    directory.mkdir(parents=True, exist_ok=True)
    df = pl.DataFrame(
        {"report_date": dates, "value": values},
        schema={"report_date": pl.Date, "value": pl.Float64},
    )
    name = f"data_{as_of_suffix}.parquet" if as_of_suffix else "data.parquet"
    df.write_parquet(directory / name)


def _write_federal_parquet(
    processed_root: Path,
    *,
    data_source: str,
    signal: str,
    geo_value: str,
    dates: list[datetime.date],
    values: list[float],
    as_of_suffix: str | None = None,
) -> None:
    directory = processed_root / "us" / f"epidata_{data_source}"
    directory.mkdir(parents=True, exist_ok=True)
    n = len(dates)
    df = pl.DataFrame(
        {
            "geo_value": [geo_value] * n,
            "week_end": dates,
            "value": values,
            "issue": [0] * n,
            "lag": [0] * n,
        },
        schema={"geo_value": pl.Utf8, "week_end": pl.Date, "value": pl.Float64, "issue": pl.Int64, "lag": pl.Int64},
    )
    name = f"{signal}_{as_of_suffix}.parquet" if as_of_suffix else f"{signal}.parquet"
    df.write_parquet(directory / name)


def _seasonal_values(n: int, scale: float = 1.0) -> list[float]:
    return [scale * (100.0 + 20.0 * math.sin(2 * math.pi * i / 52.0) + 0.5 * math.sin(i * 0.9)) for i in range(n)]


def _seed_world(tmp_path: Path, *, n_weeks: int = 30) -> tuple[Path, Path]:
    processed_root = tmp_path / "processed"
    raw_root = tmp_path / "raw"
    raw_root.mkdir(parents=True, exist_ok=True)

    start = datetime.date(2023, 1, 7)  # a Saturday
    dates = _weekly_dates(start, n_weeks)
    state_vals = _seasonal_values(n_weeks, scale=1.0)
    federal_vals = _seasonal_values(n_weeks, scale=0.5)

    _write_state_parquet(processed_root, state="xx", source="src", dates=dates, values=state_vals)
    _write_federal_parquet(
        processed_root, data_source="fed", signal="sig", geo_value="xx", dates=dates, values=federal_vals
    )

    # no_federal_match pair's state parquet exists but is irrelevant (never compared).
    _write_state_parquet(processed_root, state="xx", source="nomatch", dates=dates, values=state_vals)

    # "missing" pair: no state parquet written at all -> missing_data.

    # "short" pair: only 3 overlapping weeks -> insufficient_overlap.
    short_dates = _weekly_dates(start, 3)
    _write_state_parquet(processed_root, state="xx", source="short", dates=short_dates, values=[1.0, 2.0, 3.0])

    return processed_root, raw_root


def test_latest_parquet_prefers_dated_over_fresher_mtime(tmp_path):
    """A replay of an old as_of gives that old dated file a fresh mtime --
    _latest_parquet must still prefer the file whose filename encodes the
    max as_of date, not the one most recently touched on disk."""
    directory = tmp_path / "src"
    directory.mkdir()
    old_dated = directory / "data_2023-01-01.parquet"
    new_dated = directory / "data_2024-06-01.parquet"
    old_dated.write_bytes(b"x")
    new_dated.write_bytes(b"x")
    # Simulate a replay: touch the OLD dated file last, giving it the newest mtime.
    os.utime(new_dated, (1, 1))
    os.utime(old_dated, (1_000_000_000, 1_000_000_000))

    assert _latest_parquet(directory, "data") == new_dated


def test_latest_parquet_falls_back_to_mtime_when_undated(tmp_path):
    directory = tmp_path / "src"
    directory.mkdir()
    older = directory / "data.parquet"
    older.write_bytes(b"x")
    os.utime(older, (1, 1))

    assert _latest_parquet(directory, "data") == older


def test_run_comparisons_statuses(tmp_path):
    map_path = _write_map(tmp_path)
    processed_root, raw_root = _seed_world(tmp_path)

    results = run_comparisons(
        as_of=datetime.date(2023, 8, 1),
        map_path=map_path,
        processed_root=processed_root,
        raw_root=raw_root,
    )

    assert results.height == 4
    by_id = {row["pair_id"]: row for row in results.iter_rows(named=True)}

    assert by_id["xx/src:sig--fed:sig"]["status"] == "cold_start"
    assert by_id["xx/nomatch:sig--no_federal_match"]["status"] == "no_federal_match"
    assert by_id["xx/nomatch:sig--no_federal_match"]["score"] == 0.0
    assert by_id["xx/missing:sig--fed:sig"]["status"] == "missing_data"
    assert by_id["xx/short:sig--fed:sig"]["status"] == "insufficient_overlap"

    out_path = processed_root / "_validation" / "semantic" / "metrics_2023-08-01.parquet"
    assert out_path.exists()


def test_run_comparisons_idempotent(tmp_path):
    map_path = _write_map(tmp_path)
    processed_root, raw_root = _seed_world(tmp_path)
    as_of = datetime.date(2023, 8, 1)

    first = run_comparisons(as_of=as_of, map_path=map_path, processed_root=processed_root, raw_root=raw_root)
    second = run_comparisons(as_of=as_of, map_path=map_path, processed_root=processed_root, raw_root=raw_root)

    assert first.equals(second)


def test_run_comparisons_flags_divergence_after_history(tmp_path):
    """Simulate ~7 successive weekly runs on a clean, correlated pair (building
    metric history), then corrupt the state side with a unit change and confirm
    the final run flags it diverged."""
    map_path = _write_map(tmp_path)
    processed_root = tmp_path / "processed"
    raw_root = tmp_path / "raw"
    raw_root.mkdir(parents=True, exist_ok=True)

    start = datetime.date(2023, 1, 7)
    base_weeks = 60
    n_runs = 7

    last_as_of = None
    for run_idx in range(n_runs):
        n_weeks = base_weeks + run_idx * 4
        dates = _weekly_dates(start, n_weeks)
        state_vals = _seasonal_values(n_weeks, scale=1.0)
        federal_vals = _seasonal_values(n_weeks, scale=0.5)

        _write_state_parquet(processed_root, state="xx", source="src", dates=dates, values=state_vals)
        _write_federal_parquet(
            processed_root, data_source="fed", signal="sig", geo_value="xx", dates=dates, values=federal_vals
        )
        # Also keep the other pairs' fixtures alive so the map still resolves.
        _write_state_parquet(processed_root, state="xx", source="nomatch", dates=dates, values=state_vals)
        short_dates = _weekly_dates(start, 3)
        _write_state_parquet(processed_root, state="xx", source="short", dates=short_dates, values=[1.0, 2.0, 3.0])

        last_as_of = dates[-1]
        run_comparisons(as_of=last_as_of, map_path=map_path, processed_root=processed_root, raw_root=raw_root)

    # Final week: corrupt the state side with a unit-change fault (a scale/unit mixup).
    final_n_weeks = base_weeks + n_runs * 4
    final_dates = _weekly_dates(start, final_n_weeks)
    clean_state = pl.DataFrame(
        {"week_end": final_dates, "value": _seasonal_values(final_n_weeks, scale=1.0)},
        schema={"week_end": pl.Date, "value": pl.Float64},
    )
    corrupted = faults.unit_change(clean_state, factor=1000.0)

    _write_state_parquet(
        processed_root,
        state="xx",
        source="src",
        dates=corrupted["week_end"].to_list(),
        values=corrupted["value"].to_list(),
    )
    _write_federal_parquet(
        processed_root,
        data_source="fed",
        signal="sig",
        geo_value="xx",
        dates=final_dates,
        values=_seasonal_values(final_n_weeks, scale=0.5),
    )
    _write_state_parquet(processed_root, state="xx", source="nomatch", dates=final_dates, values=[0.0] * final_n_weeks)
    short_dates = _weekly_dates(start, 3)
    _write_state_parquet(processed_root, state="xx", source="short", dates=short_dates, values=[1.0, 2.0, 3.0])

    final_as_of = final_dates[-1] + datetime.timedelta(weeks=1)
    final_results = run_comparisons(
        as_of=final_as_of, map_path=map_path, processed_root=processed_root, raw_root=raw_root
    )
    by_id = {row["pair_id"]: row for row in final_results.iter_rows(named=True)}
    assert by_id["xx/src:sig--fed:sig"]["status"] == "diverged"
