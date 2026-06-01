"""Tests for the dedup logic in tools/nhsn_cli.py."""

import csv
import gzip
from pathlib import Path

import polars as pl
import pytest
from tools.nhsn_cli import _find_column_sets, _find_duplicate_components, _resolve_components

# Prod files have 4 columns; bucket files have those 4 plus extras.
PROD_ROW = {
    "weekendingdate": "2024-11-15",
    "jurisdiction": "CA",
    "totalconfc19newadm": "100",
    "totalconfflunewadm": "50",
}
BUCKET_ROW = {**PROD_ROW, "totalpedconfc19newadm": "10", "totalconfrsv": "5"}
BUCKET_ROW_WITH_NA = {**PROD_ROW, "totalpedconfc19newadm": "NA", "totalconfrsv": "5"}
OTHER_ROW = {**PROD_ROW, "jurisdiction": "TX", "totalconfc19newadm": "200"}


def _write_csv_gz(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def _write_parquet(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(path)


# --- helpers ---


def _components(files: list[Path], col_sets, distinct):
    return _find_duplicate_components(files, col_sets, distinct)


def _run(tmp_path: Path, file_specs: list[tuple[str, dict]]):
    """Create files under tmp_path/<date>/<name> and return dedup results."""
    files = []
    for rel, row in file_specs:
        path = tmp_path / rel
        if path.suffix == ".gz":
            _write_csv_gz(path, [row])
        else:
            _write_parquet(path, [row])
        files.append(path)
    files = sorted(files)
    col_sets, distinct = _find_column_sets(files)
    components = _find_duplicate_components(files, col_sets, distinct)
    to_delete, to_move, cross_kept, _ = _resolve_components(components, col_sets, {}, tmp_path)
    return files, col_sets, components, to_delete, to_move, cross_kept


# --- tests ---


def test_no_duplicates(tmp_path):
    _, _, components, to_delete, to_move, cross_kept = _run(
        tmp_path,
        [
            ("20241115/main_20241115T000000.csv.gz", PROD_ROW),
            ("20241122/main_20241122T000000.csv.gz", OTHER_ROW),
        ],
    )
    assert to_delete == []
    assert to_move == []
    assert sum(cross_kept.values()) == 0


def test_within_source_dedup_keeps_earliest(tmp_path):
    early = "20241115/main_20241115T000000.csv.gz"
    late = "20241122/main_20241122T000000.csv.gz"
    files, _, _, to_delete, to_move, _ = _run(
        tmp_path,
        [(early, PROD_ROW), (late, PROD_ROW)],
    )
    assert tmp_path / late in to_delete
    assert tmp_path / early not in to_delete
    assert to_move == []


def test_cross_source_keeps_bucket_file(tmp_path):
    prod = "20241115/main_20241115T000000.csv.gz"
    bucket = "20241122/main_20241122T110111.parquet"
    files, col_sets, components, to_delete, to_move, cross_kept = _run(
        tmp_path,
        [(prod, PROD_ROW), (bucket, BUCKET_ROW)],
    )
    assert tmp_path / prod in to_delete
    assert tmp_path / bucket not in to_delete
    assert sum(cross_kept.values()) == 1


def test_cross_source_moves_bucket_to_earlier_date(tmp_path):
    prod = "20241115/main_20241115T000000.csv.gz"
    bucket = "20241122/main_20241122T110111.parquet"
    files, _, _, _, to_move, _ = _run(
        tmp_path,
        [(prod, PROD_ROW), (bucket, BUCKET_ROW)],
    )
    assert len(to_move) == 1
    src, dst = to_move[0]
    assert src == tmp_path / bucket
    assert dst.parent == (tmp_path / "20241115")


def test_cross_source_with_na_value(tmp_path):
    """NA in a numeric column should not blow up hashing."""
    prod = "20241115/main_20241115T000000.csv.gz"
    bucket = "20241122/main_20241122T110111.parquet"
    files, _, _, to_delete, to_move, cross_kept = _run(
        tmp_path,
        [(prod, PROD_ROW), (bucket, BUCKET_ROW_WITH_NA)],
    )
    assert tmp_path / prod in to_delete
    assert tmp_path / bucket not in to_delete
    assert sum(cross_kept.values()) == 1


def test_three_way_merge(tmp_path):
    """Two identical bucket files + one matching prod file → single component."""
    prod = "20241115/main_20241115T000000.csv.gz"
    bucket_a = "20241120/main_20241120T100000.parquet"
    bucket_b = "20241122/main_20241122T110111.parquet"
    files, col_sets, components, to_delete, to_move, cross_kept = _run(
        tmp_path,
        [(prod, PROD_ROW), (bucket_a, BUCKET_ROW), (bucket_b, BUCKET_ROW)],
    )
    # All three should be in one component
    assert any(len(v) == 3 for v in components.values())
    # Two files deleted, one kept
    assert len(to_delete) == 2
    # The kept bucket file should be moved to the prod date dir
    assert len(to_move) == 1
    assert to_move[0][1].parent == (tmp_path / "20241115")
    assert sum(cross_kept.values()) == 1
