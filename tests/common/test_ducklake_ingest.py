"""Snapshot and archive ingest, against a real local DuckLake (file catalog, no mocks)."""

from datetime import date, datetime

import polars as pl
import pytest
from dags.common.pipeline.ducklake.connection import LakeConfig, connect_lake
from dags.common.pipeline.ducklake.ingest import (
    SnapshotError,
    archive_as_of_sql,
    ingest_run,
    verify_version,
)
from dags.common.pipeline.ducklake.tables import ARCHIVE, CANONICAL_COLUMNS, SNAPSHOT, ensure_tables

D1, D2, D3 = date(2026, 1, 1), date(2026, 1, 8), date(2026, 1, 15)
NAN = float("nan")


@pytest.fixture
def con(tmp_path):
    cfg = LakeConfig(catalog=str(tmp_path / "cat.ducklake"), data_path=str(tmp_path / "data") + "/")
    con = connect_lake(cfg, memory_limit="512MB", threads=1, temp_directory=tmp_path / "spill")
    ensure_tables(con)
    yield con
    con.close()


def snapshot_file(tmp_path, report_time, rows, state="aa", source="s1"):
    """rows: (measure, geo, stratum, value) or (..., value, value_text) tuples; reference_time is fixed."""
    data = [
        {
            "state": state,
            "source": source,
            "measure": r[0],
            "geo_level": "state",
            "geo": r[1],
            "stratum": r[2],
            "time_type": "week",
            "reference_time": date(2025, 12, 27),
            "report_time": report_time,
            "value": r[3],
            "value_text": r[4] if len(r) > 4 else None,
        }
        for r in rows
    ]
    schema = {c: pl.String for c in CANONICAL_COLUMNS} | {
        "reference_time": pl.Date,
        "report_time": pl.Datetime("us") if isinstance(report_time, datetime) else pl.Date,
        "value": pl.Float64,
    }
    path = tmp_path / f"{state}_{source}_{report_time}_{len(list(tmp_path.glob('*.parquet')))}.parquet"
    pl.DataFrame(data, schema=schema).write_parquet(path)
    return path


def load(con, tmp_path, report_time, rows, **kw):
    return ingest_run(con, snapshot_file(tmp_path, report_time, rows, **kw), kw.get("state", "aa"), kw.get("source", "s1"), report_time)


def asof(con, as_of, state="aa", source="s1"):
    rows = con.execute(archive_as_of_sql() + " ORDER BY measure, geo, stratum", [state, source, as_of]).fetchall()
    # (measure, geo, stratum, value, value_text) with NaN made comparable
    return [(r[1], r[4], r[5], None if r[8] is None else ("nan" if r[8] != r[8] else r[8]), r[9]) for r in rows]


def archive_rows(con, report_time):
    return con.execute(
        f"SELECT count(*), count(*) FILTER (WHERE is_deleted) FROM {ARCHIVE} WHERE report_time = ?", [report_time]
    ).fetchone()


def test_first_version_is_all_new_and_unchanged_version_adds_nothing(con, tmp_path):
    rows = [("cases", "x", None, 1.0), ("cases", "y", None, 2.0)]
    load(con, tmp_path, D1, rows)
    load(con, tmp_path, D2, rows)
    assert archive_rows(con, D1) == (2, 0)
    assert archive_rows(con, D2) == (0, 0)
    assert asof(con, D2) == asof(con, D1)


def test_changed_value_adds_one_row_and_history_is_kept(con, tmp_path):
    load(con, tmp_path, D1, [("cases", "x", None, 1.0), ("cases", "y", None, 2.0)])
    load(con, tmp_path, D2, [("cases", "x", None, 1.0), ("cases", "y", None, 5.0)])
    assert archive_rows(con, D2) == (1, 0)
    assert [r[3] for r in asof(con, D1)] == [1.0, 2.0]
    assert [r[3] for r in asof(con, D2)] == [1.0, 5.0]


def test_vanished_series_gets_a_tombstone_and_can_come_back(con, tmp_path):
    load(con, tmp_path, D1, [("cases", "x", None, 1.0), ("cases", "y", None, 2.0)])
    load(con, tmp_path, D2, [("cases", "x", None, 1.0)])
    assert archive_rows(con, D2) == (1, 1)
    assert [r[1] for r in asof(con, D2)] == ["x"]
    assert [r[1] for r in asof(con, D1)] == ["x", "y"]
    load(con, tmp_path, D3, [("cases", "x", None, 1.0), ("cases", "y", None, 2.0)])
    assert archive_rows(con, D3) == (1, 0)
    assert [r[1] for r in asof(con, D3)] == ["x", "y"]


def test_null_and_nan_comparisons_make_no_phantom_changes(con, tmp_path):
    # NULL stratum matches NULL stratum; NaN matches NaN; NULL, 1.0 and text all count as different.
    v1 = [("cases", "x", None, None), ("cases", "n", None, NAN), ("cases", "t", None, None, "High"), ("cases", "s", "age=0-17", 1.0)]
    load(con, tmp_path, D1, v1)
    load(con, tmp_path, D2, v1)
    assert archive_rows(con, D2) == (0, 0)
    v3 = [("cases", "x", None, 1.0), ("cases", "n", None, 1.0), ("cases", "t", None, None, "Low"), ("cases", "s", "age=0-17", None)]
    load(con, tmp_path, D3, v3)
    assert archive_rows(con, D3) == (4, 0)


def test_rerun_of_a_version_is_idempotent(con, tmp_path):
    rows = [("cases", "x", None, 1.0)]
    load(con, tmp_path, D1, rows)
    load(con, tmp_path, D1, rows)
    assert con.execute(f"SELECT count(*) FROM {SNAPSHOT}").fetchone()[0] == 1
    assert con.execute(f"SELECT count(*) FROM {ARCHIVE}").fetchone()[0] == 1


def test_patching_mid_history_replays_later_versions(con, tmp_path):
    load(con, tmp_path, D1, [("cases", "x", None, 1.0)])
    load(con, tmp_path, D3, [("cases", "x", None, 9.0), ("cases", "y", None, 3.0)])
    assert archive_rows(con, D3) == (2, 0)
    # A version that arrives late, between the two: x already had its final value, y did not exist yet.
    replayed = load(con, tmp_path, D2, [("cases", "x", None, 9.0)])
    assert [v.date() for v in replayed] == [D2, D3]
    assert archive_rows(con, D2) == (1, 0)
    assert archive_rows(con, D3) == (1, 0)  # only y is new at D3 now
    for d in (D1, D2, D3):
        verify_version(con, "aa", "s1", d)
    # Correcting D2 itself changes what D3 needs to record.
    load(con, tmp_path, D2, [("cases", "x", None, 7.0)])
    assert archive_rows(con, D3) == (2, 0)
    assert [r[3] for r in asof(con, D2)] == [7.0]


def test_pipelines_do_not_affect_each_other(con, tmp_path):
    load(con, tmp_path, D1, [("cases", "x", None, 1.0)], source="s1")
    load(con, tmp_path, D2, [("cases", "x", None, 5.0)], source="s2")
    assert archive_rows(con, D2) == (1, 0)
    assert [r[3] for r in asof(con, D2, source="s1")] == [1.0]


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda: [], id="empty"),
        pytest.param(lambda: [("cases", "x", None, 1.0), ("cases", "x", None, 2.0)], id="duplicate-key"),
    ],
)
def test_invalid_snapshots_are_rejected_and_write_nothing(con, tmp_path, build):
    with pytest.raises(SnapshotError):
        load(con, tmp_path, D1, build())
    assert con.execute(f"SELECT count(*) FROM {SNAPSHOT}").fetchone()[0] == 0


def test_snapshot_for_the_wrong_pipeline_or_date_is_rejected(con, tmp_path):
    path = snapshot_file(tmp_path, D1, [("cases", "x", None, 1.0)])
    with pytest.raises(SnapshotError):
        ingest_run(con, path, "bb", "s1", D1)
    with pytest.raises(SnapshotError):
        ingest_run(con, path, "aa", "s1", D2)


def test_versions_keep_their_time_of_day_in_the_snapshot_and_the_archive(con, tmp_path):
    """Two pulls on one day are two versions, and the archive stores the same timestamp as the snapshot."""
    morning, afternoon = datetime(2026, 2, 3, 9, 0, 0), datetime(2026, 2, 3, 16, 30, 0)
    load(con, tmp_path, morning, [("m", "x", None, 1.0)])
    load(con, tmp_path, afternoon, [("m", "x", None, 2.0)])
    for table in (SNAPSHOT, ARCHIVE):
        times = [r[0] for r in con.execute(f"SELECT report_time FROM {table} ORDER BY 1").fetchall()]
        assert times == [morning, afternoon]
    verify_version(con, "aa", "s1", afternoon)
