"""Tests for the keys that the nowcast evaluation leaves out (scoring_exclusions)."""

from datetime import date
from pathlib import Path

import pytest

from dags.common.pipeline.nowcast.scoring_exclusions import (
    check_data_latency,
    compared_rows_clause,
    stale_keys_sql,
)

_SCHEMA = "test_scoring_exclusions"
_DOW = 3  # Wednesday

SHUTDOWN = {"reason": "shutdown", "start": "2025-09-27", "end": "2025-11-13", "geo_type": None, "geo_values": None}


def test_no_limit_and_no_exclusions_gives_an_empty_clause():
    assert compared_rows_clause("rows", _SCHEMA, _DOW, None, None) == ""


@pytest.fixture
def latency_db(pg_hook_delphi):
    """Score rows of three geos at report time 2026-01-07 (a Wednesday).

    Latest reference week with a value, at that report time:
        ca: 2025-12-31 (1 week old)
        tx: 2025-12-10 (4 weeks old, the limit)
        wy: none
    The keys rows table also has a ca row in the shutdown window.
    """
    hook = pg_hook_delphi
    hook.run(f"CREATE SCHEMA IF NOT EXISTS {_SCHEMA}")
    hook.run(Path("include/sql/nowcasting/null_score_ddl.sql").read_text().format(schema=_SCHEMA))
    hook.run(f"""
        INSERT INTO {_SCHEMA}.data_latency VALUES
            ({_DOW}, 'flu', '2026-01-07', 'state', 'ca', '2025-12-31'),
            ({_DOW}, 'flu', '2026-01-07', 'state', 'tx', '2025-12-10'),
            ({_DOW}, 'flu', '2026-01-07', 'state', 'wy', NULL),
            (6,      'flu', '2026-01-07', 'state', 'ca', NULL)
    """)
    hook.run(f"""
        CREATE TABLE {_SCHEMA}.keys (
            signal TEXT, report_time DATE, reference_time DATE, geo_type TEXT, geo_value TEXT
        )
    """)
    hook.run(f"""
        INSERT INTO {_SCHEMA}.keys VALUES
            ('flu', '2026-01-07', '2025-12-31', 'state', 'ca'),
            ('flu', '2026-01-07', '2025-12-31', 'state', 'tx'),
            ('flu', '2026-01-07', '2025-12-31', 'state', 'wy'),
            ('flu', '2025-10-15', '2025-10-08', 'state', 'ca'),
            ('flu', '2025-11-19', '2025-11-12', 'state', 'ca'),
            ('flu', '2025-11-19', '2025-11-19', 'state', 'ca')
    """)
    yield hook
    hook.run(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")


def _kept(hook, max_latency_weeks, exclusions):
    clause = compared_rows_clause("keys", _SCHEMA, _DOW, max_latency_weeks, exclusions)
    return hook.get_records(
        f"SELECT report_time, reference_time, geo_value FROM {_SCHEMA}.keys WHERE TRUE {clause} ORDER BY 1, 2, 3"
    )


def test_latency_limit_drops_stale_keys(latency_db):
    kept = {(report_time, geo_value) for report_time, _, geo_value in _kept(latency_db, 4, None)}
    assert (date(2026, 1, 7), "ca") in kept
    assert (date(2026, 1, 7), "tx") in kept
    assert (date(2026, 1, 7), "wy") not in kept
    # Keys without a data_latency row are kept.
    assert (date(2025, 10, 15), "ca") in kept


def test_tighter_latency_limit_drops_more(latency_db):
    kept = {(report_time, geo_value) for report_time, _, geo_value in _kept(latency_db, 3, None)}
    assert (date(2026, 1, 7), "tx") not in kept
    assert (date(2026, 1, 7), "ca") in kept


def test_exclusion_window_drops_report_and_reference_times(latency_db):
    kept = _kept(latency_db, None, [SHUTDOWN])
    # Report time 2025-10-15 is in the window. Reference week 2025-11-12 has
    # time values up to 2025-11-18, so it overlaps a window that ends 2025-11-13.
    assert kept == [
        (date(2025, 11, 19), date(2025, 11, 19), "ca"),
        (date(2026, 1, 7), date(2025, 12, 31), "ca"),
        (date(2026, 1, 7), date(2025, 12, 31), "tx"),
        (date(2026, 1, 7), date(2025, 12, 31), "wy"),
    ]


def test_exclusion_with_geos_drops_only_those_geos(latency_db):
    rule = {**SHUTDOWN, "geo_type": "state", "geo_values": ["tx"]}
    kept = _kept(latency_db, None, [rule])
    assert (date(2025, 10, 15), date(2025, 10, 8), "ca") in kept


def test_stale_keys_summary(latency_db):
    rows = latency_db.get_records(
        stale_keys_sql(_SCHEMA, _DOW, 4), parameters=("2026-01-01", "2026-01-31", ["flu"])
    )
    assert rows == [("flu", "state", "wy", date(2026, 1, 7), date(2026, 1, 7), 1, None)]


def test_check_data_latency(latency_db):
    check_data_latency(latency_db, _SCHEMA, _DOW, "2026-01-01", "2026-01-31")
    with pytest.raises(ValueError, match="force_null_score"):
        check_data_latency(latency_db, _SCHEMA, _DOW, "2024-01-01", "2024-01-31")
    with pytest.raises(ValueError, match="force_null_score"):
        check_data_latency(latency_db, "no_such_schema", _DOW, "2026-01-01", "2026-01-31")
