"""Tests for `etl archive merge` in tools/etlkit/archive.py.

The merge tree is <source>/<bucket>/<date>/file; merging drops the <bucket>
component to produce <source>/<date>/file.
"""

from pathlib import Path

import pytest
from tools.etlkit.archive import _merge_plan


def _write(path: Path, content: bytes = b"data\n") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


def test_single_file_moves(tmp_path):
    f = _write(tmp_path / "nssp/forecast_prod/20240101/a.csv")
    moves, redundant, conflicts = _merge_plan(tmp_path)
    assert moves == [(f, tmp_path / "nssp/20240101/a.csv")]
    assert redundant == []
    assert conflicts == []


def test_distinct_files_each_move(tmp_path):
    a = _write(tmp_path / "nssp/forecast_prod/20240101/a.csv", b"x")
    b = _write(tmp_path / "nssp/legacy_prod/20240202/b.csv", b"y")
    moves, redundant, conflicts = _merge_plan(tmp_path)
    assert set(moves) == {
        (a, tmp_path / "nssp/20240101/a.csv"),
        (b, tmp_path / "nssp/20240202/b.csv"),
    }
    assert redundant == []
    assert conflicts == []


def test_identical_collision_keeps_one(tmp_path):
    """Same source/date/name in both buckets, identical bytes -> keep one, delete rest."""
    _write(tmp_path / "nssp/forecast_prod/20240101/a.csv", b"same")
    _write(tmp_path / "nssp/legacy_prod/20240101/a.csv", b"same")
    moves, redundant, conflicts = _merge_plan(tmp_path)
    assert len(moves) == 1
    assert moves[0][1] == tmp_path / "nssp/20240101/a.csv"
    assert len(redundant) == 1
    assert conflicts == []


def test_differing_collision_is_conflict(tmp_path):
    """Same target but differing bytes -> conflict, nothing moved or deleted."""
    _write(tmp_path / "nssp/forecast_prod/20240101/a.csv", b"one")
    _write(tmp_path / "nssp/legacy_prod/20240101/a.csv", b"two")
    moves, redundant, conflicts = _merge_plan(tmp_path)
    assert moves == []
    assert redundant == []
    assert len(conflicts) == 1
    target, srcs = conflicts[0]
    assert target == tmp_path / "nssp/20240101/a.csv"
    assert len(srcs) == 2


def test_shallow_path_rejected(tmp_path):
    _write(tmp_path / "nssp/a.csv")  # only <source>/file — no bucket level to drop
    with pytest.raises(ValueError):
        _merge_plan(tmp_path)
