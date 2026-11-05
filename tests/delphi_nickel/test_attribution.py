"""Tests for the per-drop attribution check.

The window and drift arithmetic run without a database. The fingerprint SQL
runs through PostgresHookDelphi.write_parquet_file_to_postgres as the DAG does,
and needs Postgres.
"""

from datetime import date

import jinja2
import polars as pl
import pytest

import dags.delphi_nickel.utils.constants as CONST
from dags.delphi_nickel.utils.attribution import (
    AttributionDrift,
    attribution_drift,
    drift_message,
    fingerprint_windows,
    nearest_accepted_baseline,
)
from tests.conftest import CONSTS, get_table_data_query

SQL = CONSTS.SQL_ROOT / "nickel" / "fingerprint_nickel_parquet.sql"
TABLE = f"test_schema.nickel_drop_fingerprints__{CONSTS.DEFAULT_DS_NODASH}"
SIGNAL_COLUMNS = list(CONST.VALUE_COLUMNS)


def test_windows_are_the_latest_mature_quarters_newest_first():
    assert fingerprint_windows("20261016", 91, 2) == [("2026-04-01", "2026-06-30"), ("2026-01-01", "2026-03-31")]


def test_windows_skip_a_quarter_that_ended_inside_the_maturity_period():
    # Jun 30 is 92 days before Sep 30 and 91 before Sep 29: the last day Q2 counts as mature.
    assert fingerprint_windows("20260929", 91, 1) == [("2026-04-01", "2026-06-30")]
    assert fingerprint_windows("20260928", 91, 1) == [("2026-01-01", "2026-03-31")]


def test_windows_cross_the_year_boundary():
    assert fingerprint_windows("20260115", 91, 2) == [("2025-07-01", "2025-09-30"), ("2025-04-01", "2025-06-30")]


def test_consecutive_drops_share_a_window_across_a_quarter_rollover():
    before = fingerprint_windows("20260925", 91, 2)
    after = fingerprint_windows("20261002", 91, 2)
    assert before != after
    assert set(before) & set(after)


def test_identical_fingerprints_have_no_drift():
    fingerprint = {("15213", "delphi_ED"): 100.0, ("15213", "delphi_OP"): 50.0}
    drift = attribution_drift(fingerprint, dict(fingerprint))
    assert drift.mass_moved == 0
    assert drift.total_ratio == 1
    assert (drift.zips_before, drift.zips_after) == (1, 1)


def test_encounters_moving_between_zips_count_twice_and_leave_the_total_alone():
    previous = {("15213", "delphi_ED"): 100.0}
    current = {("15232", "delphi_ED"): 100.0}
    drift = attribution_drift(previous, current)
    assert drift.mass_moved == pytest.approx(2.0)
    assert drift.total_ratio == 1
    assert (drift.zips_before, drift.zips_after) == (1, 1)


def test_panel_growth_shows_in_the_total_and_in_the_mass():
    previous = {("15213", "delphi_ED"): 100.0}
    current = {("15213", "delphi_ED"): 110.0}
    drift = attribution_drift(previous, current)
    assert drift.mass_moved == pytest.approx(10 / 105)
    assert drift.total_ratio == pytest.approx(1.1)


def test_empty_fingerprints_do_not_divide_by_zero():
    assert attribution_drift({}, {}).mass_moved == 0


def test_message_names_both_drops_and_the_override():
    drift = AttributionDrift(mass_moved=0.38, total_before=100, total_after=101, zips_before=13216, zips_after=12561)
    message = drift_message(drift, "nickel/20261016/b.parquet", "nickel/20261009/a.parquet", ("2026-04-01", "2026-06-30"), 0.02)
    assert "38.0%" in message
    assert "nickel/20261016/b.parquet" in message and "nickel/20261009/a.parquet" in message
    assert "13216 -> 12561" in message
    assert CONST.ACCEPT_DRIFT_VARIABLE in message


def _raw_row(zip_code="15213", encountertype="delphi_ED", day=date(2026, 5, 1), count=1):
    return {
        "state": "PA",
        "zip": zip_code,
        "age_group": "18-49",
        "encountertype": encountertype,
        "reference_date": day,
        **{col: count for col in SIGNAL_COLUMNS},
    }


@pytest.fixture
def fingerprint(pg_hook_delphi, tmp_path):
    """Write raw rows to a parquet, fingerprint it into Postgres, return the table as polars."""

    def _fingerprint(rows: list[dict], source_date: str = "20261016") -> pl.DataFrame:
        parquet_path = tmp_path / "raw.parquet"
        pl.DataFrame(
            rows,
            schema={
                "state": pl.String,
                "zip": pl.String,
                "age_group": pl.String,
                "encountertype": pl.String,
                "reference_date": pl.Date,
                **{col: pl.Int64 for col in SIGNAL_COLUMNS},
            },
        ).write_parquet(parquet_path)
        select_sql = jinja2.Template(SQL.read_text()).render(
            params={
                "source_date": f"{source_date[:4]}-{source_date[4:6]}-{source_date[6:8]}",
                "raw_file_name": "raw.parquet",
                "windows": fingerprint_windows(source_date, CONST.FINGERPRINT_MATURITY_DAYS, CONST.FINGERPRINT_WINDOWS),
                "reference_col": CONST.REFERENCE_COL,
                "encountertypes_to_keep": tuple(CONST.ENCOUNTERTYPES_MAP),
            }
        )
        pg_hook_delphi.write_parquet_file_to_postgres(
            parquet_filepath=str(parquet_path),
            postgres_table_name=TABLE,
            schema_types=CONST.FINGERPRINT_COLUMNS,
            mode="drop-create",
            select_sql=select_sql,
        )
        return get_table_data_query(
            pg_hook_delphi, f"SELECT * FROM {TABLE} ORDER BY window_start, zip, encountertype", "polars"
        )

    return _fingerprint


def test_sql_sums_encounters_per_window_zip_and_encountertype(fingerprint):
    result = fingerprint(
        [
            _raw_row(count=2),
            _raw_row(count=3, day=date(2026, 6, 30)),
            _raw_row(count=5, encountertype="delphi_OP"),
            _raw_row(count=7, day=date(2026, 2, 1)),
            _raw_row(count=100, day=date(2026, 8, 1)),  # not mature by Oct 16
            _raw_row(count=100, encountertype="ED"),  # raw code, not a delphi_* bucket
        ]
    )
    assert result.columns == list(CONST.FINGERPRINT_COLUMNS)
    assert result["source_date"].unique().to_list() == [date(2026, 10, 16)]
    assert result["accepted"].unique().to_list() == [False]
    by_key = {(row["window_start"], row["encountertype"]): row["encounters"] for row in result.iter_rows(named=True)}
    assert by_key == {
        (date(2026, 4, 1), "delphi_ED"): 5,
        (date(2026, 4, 1), "delphi_OP"): 5,
        (date(2026, 1, 1), "delphi_ED"): 7,
    }


def test_sql_pads_short_zips_and_keeps_missing_zips_as_empty(fingerprint):
    result = fingerprint([_raw_row(zip_code="2155", count=1), _raw_row(zip_code=None, count=4)])
    assert dict(zip(result["zip"], result["encounters"])) == {"": 4, "02155": 1}


Q4, Q1, Q2 = ("2025-10-01", "2025-12-31"), ("2026-01-01", "2026-03-31"), ("2026-04-01", "2026-06-30")


@pytest.fixture
def stored_fingerprints(pg_hook_delphi):
    """A fingerprint table with drops Sep 25 (Q1+Q4), Oct 2, Oct 9, Oct 16 and Oct 23 (Q2+Q1); Oct 16 was rejected."""
    column_defs = ", ".join(f"{column} {sql_type}" for column, sql_type in CONST.FINGERPRINT_COLUMNS.items())
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {TABLE}; CREATE TABLE {TABLE} ({column_defs});")
    drops = {
        "2026-09-25": ([Q1, Q4], True),
        "2026-10-02": ([Q2, Q1], True),
        "2026-10-09": ([Q2, Q1], True),
        "2026-10-16": ([Q2, Q1], False),
        "2026-10-23": ([Q2, Q1], True),
    }
    for source_date, (windows, accepted) in drops.items():
        for window_start, window_end in windows:
            pg_hook_delphi.run(
                f"INSERT INTO {TABLE} VALUES (%s, %s, %s, %s, '15213', 'delphi_ED', 1, %s)",
                parameters=(source_date, f"nickel/{source_date}.parquet", window_start, window_end, accepted),
            )
    return TABLE


def test_baseline_is_the_nearest_accepted_drop_on_the_latest_shared_window(pg_hook_delphi, stored_fingerprints):
    baseline = nearest_accepted_baseline(pg_hook_delphi, stored_fingerprints, "2026-10-09")
    assert baseline[0] == date(2026, 10, 2)
    assert baseline[1] == "nickel/2026-10-02.parquet"
    assert (baseline[2], baseline[3]) == (date(2026, 4, 1), date(2026, 6, 30))


def test_baseline_skips_a_rejected_drop(pg_hook_delphi, stored_fingerprints):
    # Oct 16 failed its check, so Oct 23 is held against Oct 9, not against the rejected attribution.
    assert nearest_accepted_baseline(pg_hook_delphi, stored_fingerprints, "2026-10-23")[0] == date(2026, 10, 9)


def test_baseline_may_be_later_when_runs_arrive_out_of_order(pg_hook_delphi, stored_fingerprints):
    # Oct 16 ran before Oct 9 and Oct 2 ever did: its nearest accepted neighbour is Oct 23.
    pg_hook_delphi.run(f"DELETE FROM {TABLE} WHERE source_date IN ('2026-10-09', '2026-10-02')")
    assert nearest_accepted_baseline(pg_hook_delphi, stored_fingerprints, "2026-10-16")[0] == date(2026, 10, 23)


def test_baseline_prefers_the_earlier_drop_on_a_tie(pg_hook_delphi, stored_fingerprints):
    assert nearest_accepted_baseline(pg_hook_delphi, stored_fingerprints, "2026-10-16")[0] == date(2026, 10, 9)


def test_baseline_survives_the_quarter_rollover(pg_hook_delphi, stored_fingerprints):
    # Oct 2 moved on to Q2, Sep 25 did not; they still share Q1.
    baseline = nearest_accepted_baseline(pg_hook_delphi, stored_fingerprints, "2026-10-02")
    assert baseline[0] == date(2026, 9, 25)
    assert baseline[2] == date(2026, 1, 1)


def test_baseline_is_none_for_the_first_drop(pg_hook_delphi, stored_fingerprints):
    pg_hook_delphi.run(f"DELETE FROM {TABLE} WHERE source_date <> '2026-09-25'")
    assert nearest_accepted_baseline(pg_hook_delphi, stored_fingerprints, "2026-09-25") is None
