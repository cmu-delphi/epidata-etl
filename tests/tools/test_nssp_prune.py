"""Tests for the stale/corrupted file planner behind `tools/raw_fixes/2026-06-18_nssp_archive.py prune`."""

import importlib
from pathlib import Path

import polars as pl
import pytest

pytest.importorskip("matplotlib")
# The date-prefixed filename isn't a valid identifier, so a plain import can't name it.
_prune_plan = importlib.import_module("tools.raw_fixes.2026-06-18_nssp_archive")._prune_plan


def _row(week_end: str, county: str = "All", value: float = 1.0) -> dict:
    return {
        "week_end": week_end,
        "geography": "Iowa",
        "county": county,
        "fips": "19000",
        "hsa_nci_id": "All",
        "trend_source": "State",
        "percent_visits_covid": value,
    }


def _write(path: Path, rows: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pl.DataFrame(rows)
    if path.suffix == ".parquet":
        frame.with_columns(pl.col("week_end").str.to_date()).write_parquet(path)
    else:
        frame.write_csv(path)
    return path


def test_older_file_on_the_same_date_is_stale(tmp_path):
    stale = _write(tmp_path / "20260819/socrata_20260819T161352.csv", [_row("2026-08-08T00:00:00.000")])
    _write(tmp_path / "20260819/socrata_20260819T171955.csv", [_row("2026-08-08"), _row("2026-08-15")])
    _write(tmp_path / "20260819/github_20260819T183530.parquet", [_row("2026-08-08"), _row("2026-08-15")])

    plan = _prune_plan(tmp_path)

    assert [f for f, _ in plan] == [stale]
    assert plan[0][1] == "stale: latest week 2026-08-08, another file has 2026-08-15"


def test_file_with_repeated_row_keys_is_corrupted(tmp_path):
    corrupted = _write(
        tmp_path / "20251205/socrata_20251205T000000.csv",
        [_row("2025-11-29", value=1.0), _row("2025-11-29", value=2.0)],
    )
    _write(tmp_path / "20251205/socrata_20251205T090000.csv", [_row("2025-11-29")])

    plan = _prune_plan(tmp_path)

    assert plan == [(corrupted, "corrupted: 1 rows repeat a row key")]


def test_files_with_the_same_latest_week_are_kept(tmp_path):
    _write(tmp_path / "20260930/socrata_20260930T162734.csv", [_row("2026-09-26T00:00:00.000")])
    _write(tmp_path / "20260930/github_20260930T184526.parquet", [_row("2026-09-26")])

    assert _prune_plan(tmp_path) == []


def test_single_file_directories_are_never_pruned(tmp_path):
    _write(tmp_path / "20260805/github_20260805T162047.csv", [_row("2026-08-01"), _row("2026-08-01")])

    assert _prune_plan(tmp_path) == []
