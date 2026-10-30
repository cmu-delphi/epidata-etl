"""Tests for the raw-archive dedup primitives in tools/raw_fixes/archive_dedup.py.

Files are laid out as <source>/<date>/<file> under tmp_path; ties between equally
rich files break on the date dir, as the 2026-06-18 dedup run did.
"""

import csv
import gzip
from pathlib import Path

import polars as pl
from tools.raw_fixes.archive_dedup import STRING_COLUMNS, file_columns, find_duplicate_components, plan_keeps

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


def _plan(
    files: list[Path],
    *,
    superset: bool = True,
    normalize_numeric: bool = True,
    string_columns: frozenset[str] = STRING_COLUMNS,
    ignore: frozenset[str] = frozenset(),
):
    """Return (components, to_delete) for FILES."""
    files = sorted(files)
    col_sets = {f: file_columns(f, ignore=ignore) for f in files}
    components, hashes = find_duplicate_components(
        files, col_sets, superset=superset, normalize_numeric=normalize_numeric, string_columns=string_columns
    )
    dup_sets = plan_keeps(components, col_sets, hashes, tiebreak=lambda f: f.parent.name)
    return components, [d for _, deletes in dup_sets for d in deletes]


def _run(tmp_path: Path, file_specs: list[tuple[str, dict]], **kwargs):
    """Create files under tmp_path/<rel> and return (components, to_delete)."""
    files = []
    for rel, row in file_specs:
        path = tmp_path / rel
        if path.suffix == ".gz":
            _write_csv_gz(path, [row])
        else:
            _write_parquet(path, [row])
        files.append(path)
    return _plan(files, **kwargs)


# --- tests ---


def test_no_duplicates(tmp_path):
    _, to_delete = _run(
        tmp_path,
        [
            ("prod/20241115/main_20241115T000000.csv.gz", PROD_ROW),
            ("prod/20241122/main_20241122T000000.csv.gz", OTHER_ROW),
        ],
    )
    assert to_delete == []


def test_within_source_dedup_keeps_earliest(tmp_path):
    early = "prod/20241115/main_20241115T000000.csv.gz"
    late = "prod/20241122/main_20241122T000000.csv.gz"
    _, to_delete = _run(tmp_path, [(early, PROD_ROW), (late, PROD_ROW)])
    assert to_delete == [tmp_path / late]


def test_superset_keeps_richest_file(tmp_path):
    """A 4-col file and a 6-col superset of it collapse to one set; the richer wins."""
    prod = "prod/20241115/main_20241115T000000.csv.gz"
    bucket = "bucket/20241122/main_20241122T110111.parquet"
    _, to_delete = _run(tmp_path, [(prod, PROD_ROW), (bucket, BUCKET_ROW)])
    assert to_delete == [tmp_path / prod]


def test_no_superset_means_no_cross_schema_match(tmp_path):
    """With superset matching off, a 4-col and 6-col file never join."""
    prod = "prod/20241115/main_20241115T000000.csv.gz"
    bucket = "bucket/20241122/main_20241122T110111.parquet"
    _, to_delete = _run(tmp_path, [(prod, PROD_ROW), (bucket, BUCKET_ROW)], superset=False)
    assert to_delete == []


def test_na_value_does_not_break_hashing(tmp_path):
    prod = "prod/20241115/main_20241115T000000.csv.gz"
    bucket = "bucket/20241122/main_20241122T110111.parquet"
    _, to_delete = _run(tmp_path, [(prod, PROD_ROW), (bucket, BUCKET_ROW_WITH_NA)])
    assert to_delete == [tmp_path / prod]


def test_numeric_normalization_matches_string_vs_float(tmp_path):
    """A csv storing "100" as text and a parquet storing 100.0 are duplicates."""
    str_row = {"weekendingdate": "2024-11-15", "jurisdiction": "CA", "value": "100"}
    float_row = {"weekendingdate": "2024-11-15", "jurisdiction": "CA", "value": 100.0}
    csv_file = "a/20241115/main_20241115T000000.csv.gz"
    pq_file = "b/20241122/main_20241122T000000.parquet"

    _, to_delete = _run(tmp_path, [(csv_file, str_row), (pq_file, float_row)])
    assert len(to_delete) == 1  # normalized -> duplicate

    _, to_delete_off = _run(tmp_path, [(csv_file, str_row), (pq_file, float_row)], normalize_numeric=False)
    assert to_delete_off == []  # "100" vs "100.0" differ as text


def test_ignore_column_collapses_spurious_metadata(tmp_path):
    """Two nssp snapshots identical but for 'buildnumber' dedup once it's ignored."""
    a = tmp_path / "nssp/20241115/github_20241115T010101.csv.gz"
    b = tmp_path / "nssp/20241122/github_20241122T020202.csv.gz"
    _write_csv_gz(a, [{**PROD_ROW, "buildnumber": "1001"}])
    _write_csv_gz(b, [{**PROD_ROW, "buildnumber": "2002"}])  # only buildnumber differs

    _, to_delete = _plan([a, b])
    assert to_delete == []

    _, to_delete = _plan([a, b], ignore=frozenset({"buildnumber"}))
    assert to_delete == [b]  # later date dropped, earliest kept


def test_parquet_date_matches_csv_string_date(tmp_path):
    """A parquet with a native Date column dedups against a csv storing the date as text.

    Regression: normalize_numeric used to cast the parquet Date to an epoch float
    (e.g. 19581.0), diverging from the csv's ISO string and breaking the match.
    """
    csv_file = tmp_path / "a/20241115/main_20241115T000000.csv.gz"
    pq_file = tmp_path / "b/20241122/main_20241122T000000.parquet"
    _write_csv_gz(csv_file, [{"weekendingdate": "2024-11-15", "jurisdiction": "CA", "value": "100"}])
    pq_file.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {"weekendingdate": ["2024-11-15"], "jurisdiction": ["CA"], "value": [100.0]}
    ).with_columns(pl.col("weekendingdate").str.to_date()).write_parquet(pq_file)
    assert pl.read_parquet(pq_file)["weekendingdate"].dtype == pl.Date  # guard the setup

    _, to_delete = _plan([csv_file, pq_file])
    assert len(to_delete) == 1  # the two are recognized as duplicates


def test_string_columns_are_not_normalized(tmp_path):
    """fips kept as text: '06075' and '6075' must not be treated as equal."""
    row_a = {"weekendingdate": "2024-11-15", "fips": "06075", "value": "1"}
    row_b = {"weekendingdate": "2024-11-15", "fips": "6075", "value": "1"}
    fa = "a/20241115/main_20241115T000000.csv.gz"
    fb = "b/20241115/main_20241115T000000.csv.gz"

    # default keeps fips as string -> distinct
    _, to_delete = _run(tmp_path, [(fa, row_a), (fb, row_b)])
    assert to_delete == []

    # if fips is allowed to normalize, 06075 -> 6075.0 == 6075 -> duplicate
    _, to_delete2 = _run(tmp_path, [(fa, row_a), (fb, row_b)], string_columns=frozenset())
    assert len(to_delete2) == 1


def test_three_way_merge(tmp_path):
    """Two identical bucket files + one matching prod file -> single component, one survivor."""
    prod = "prod/20241115/main_20241115T000000.csv.gz"
    bucket_a = "bucket/20241120/main_20241120T100000.parquet"
    bucket_b = "bucket/20241122/main_20241122T110111.parquet"
    components, to_delete = _run(tmp_path, [(prod, PROD_ROW), (bucket_a, BUCKET_ROW), (bucket_b, BUCKET_ROW)])
    assert any(len(v) == 3 for v in components.values())
    assert sorted(to_delete) == sorted([tmp_path / prod, tmp_path / bucket_b])


def test_superset_never_merges_conflicting_richer_files(tmp_path):
    """A smaller file matching two richer files that disagree must not make one delete the other."""
    prod = "prod/20241115/main_20241115T000000.csv.gz"
    bucket_a = "bucket/20241120/main_20241120T100000.parquet"
    bucket_b = "bucket/20241122/main_20241122T110111.parquet"
    other_bucket_row = {**BUCKET_ROW, "totalconfrsv": "20"}
    components, to_delete = _run(tmp_path, [(prod, PROD_ROW), (bucket_a, BUCKET_ROW), (bucket_b, other_bucket_row)])
    assert any(len(v) == 3 for v in components.values())  # union-find still links all three
    assert to_delete == [tmp_path / prod]


def test_pipe_in_values_does_not_collide(tmp_path):
    """Rows that only match if the field delimiter is ambiguous are not duplicates."""
    a = {**PROD_ROW, "jurisdiction": "CA|1", "totalconfc19newadm": "00"}
    b = {**PROD_ROW, "jurisdiction": "CA", "totalconfc19newadm": "1|00"}
    _, to_delete = _run(
        tmp_path,
        [("prod/20241115/main_20241115T000000.csv.gz", a), ("prod/20241122/main_20241122T000000.csv.gz", b)],
        normalize_numeric=False,
    )
    assert to_delete == []


def test_ints_past_float_precision_are_not_duplicates(tmp_path):
    """2**53 and 2**53 + 1 become the same float, so they must not be normalized."""
    a = {**PROD_ROW, "totalconfc19newadm": "9007199254740992"}
    b = {**PROD_ROW, "totalconfc19newadm": "9007199254740993"}
    _, to_delete = _run(
        tmp_path, [("prod/20241115/main_20241115T000000.csv.gz", a), ("prod/20241122/main_20241122T000000.csv.gz", b)]
    )
    assert to_delete == []
