"""load_canonical against a real local DuckLake: new data loads, identical data and reruns do not."""

from datetime import date

import polars as pl
from dags.common.pipeline.ducklake.connection import LakeConfig, connect_lake
from dags.common.pipeline.ducklake.tables import SNAPSHOT, ensure_tables
from dags.delphi_stlt_dashboards.utils.lake_load import load_canonical, load_one


def _stage(data_dir, as_of: date, values: list[float | None]):
    out = data_dir / "canonical" / "aa" / "s1"
    out.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {
            "state": "aa", "source": "s1", "measure": "m", "geo_level": "state", "geo": "aa",
            "stratum": [None] * len(values), "time_type": "week",
            "reference_time": [date(2026, 1, i + 1) for i in range(len(values))],
            "report_time": as_of, "value": values, "value_text": None,
        },
        schema_overrides={"stratum": pl.String, "value": pl.Float64, "value_text": pl.String},
    ).write_parquet(out / f"canonical_{as_of}.parquet")


def test_load_canonical_skips_unchanged_data(tmp_path):
    con = connect_lake(LakeConfig(catalog=str(tmp_path / "cat.ducklake"), data_path=str(tmp_path / "d") + "/"))
    ensure_tables(con)
    d1, d2, d3 = date(2026, 2, 1), date(2026, 2, 2), date(2026, 2, 3)

    # NaN and NULL values must compare equal to themselves, or every day would look changed.
    _stage(tmp_path, d1, [1.0, float("nan"), None])
    assert load_canonical(con, tmp_path, d1) == ["stlt_dash_aa_s1"]
    _stage(tmp_path, d2, [1.0, float("nan"), None])
    assert load_canonical(con, tmp_path, d2) == []
    _stage(tmp_path, d3, [1.0, 2.0, None])
    assert load_canonical(con, tmp_path, d3) == ["stlt_dash_aa_s1"]

    versions = con.execute(f"SELECT DISTINCT report_time FROM {SNAPSHOT} ORDER BY 1").fetchall()
    assert [v[0].date() for v in versions] == [d1, d3]
    # Rows are stored under the lake name, not the pipeline name inside the file.
    assert con.execute(f"SELECT DISTINCT source FROM {SNAPSHOT}").fetchall() == [("stlt_dash_aa_s1",)]


def test_load_canonical_ingests_backfills_and_reruns(tmp_path):
    con = connect_lake(LakeConfig(catalog=str(tmp_path / "cat.ducklake"), data_path=str(tmp_path / "d") + "/"))
    ensure_tables(con)
    d1, d2, d3 = date(2026, 2, 1), date(2026, 2, 2), date(2026, 2, 3)
    _stage(tmp_path, d1, [1.0])
    load_canonical(con, tmp_path, d1)
    _stage(tmp_path, d3, [2.0])
    load_canonical(con, tmp_path, d3)

    # D2 holds the same data as the newest version (D3) but is older, so it is a backfill, not a repeat.
    _stage(tmp_path, d2, [2.0])
    assert load_canonical(con, tmp_path, d2) == ["stlt_dash_aa_s1"]
    # A rerun of an already stored date is loaded again.
    assert load_canonical(con, tmp_path, d3) == ["stlt_dash_aa_s1"]

    versions = con.execute(f"SELECT DISTINCT report_time FROM {SNAPSHOT} ORDER BY 1").fetchall()
    assert [v[0].date() for v in versions] == [d1, d2, d3]


def test_load_one_loads_only_what_the_lake_lacks(tmp_path):
    con = connect_lake(LakeConfig(catalog=str(tmp_path / "cat.ducklake"), data_path=str(tmp_path / "d") + "/"))
    ensure_tables(con)
    d1, d2, d3 = date(2026, 2, 1), date(2026, 2, 2), date(2026, 2, 3)

    assert load_one(con, tmp_path, d1, "aa", "s1") == ("missing", None)
    _stage(tmp_path, d1, [1.0])
    assert load_one(con, tmp_path, d1, "aa", "s1")[0] == "new_data"
    # The same file again (a pull the pipeline skipped): already in the lake, not reloaded.
    assert load_one(con, tmp_path, d1, "aa", "s1")[0] == "unchanged"
    # A later pull with the same rows adds no version; one with different rows does.
    _stage(tmp_path, d2, [1.0])
    assert load_one(con, tmp_path, d2, "aa", "s1")[0] == "unchanged"
    _stage(tmp_path, d3, [2.0])
    assert load_one(con, tmp_path, d3, "aa", "s1")[0] == "new_data"

    versions = con.execute(f"SELECT DISTINCT report_time FROM {SNAPSHOT} ORDER BY 1").fetchall()
    assert [v[0].date() for v in versions] == [d1, d3]
