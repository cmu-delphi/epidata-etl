"""Tests for the incremental metadata tables made by metadata.sql.

The incremental mode reads the ingest delta from `_enriched`. The rebuild mode
does a full scan of the versioned table. After any sequence of ingests, both
modes must give the same contents.
"""

import math
import sys
from unittest.mock import MagicMock

import pytest

from ..conftest import CONSTS, run_sql_file
from dags.common.pipeline.task_groups.versioning_ingest import run_versioning_ingest

SQL_DIR = CONSTS.SQL_ROOT / "common" / "versioning"
DAG_SCHEMA = "test_schema_metadata"
PIPELINE_RUN_SCHEMA = "test_metadata_pipeline_runs"
VERSIONED = f"{DAG_SCHEMA}_versioned"
PARAMS = {
    "pipeline_run_schema": PIPELINE_RUN_SCHEMA,
    "dag_schema": DAG_SCHEMA,
    "version_table_name": "main",
    "source_table_name": "raw",
    "column_types": {"signal": "TEXT", "geo_value": "TEXT", "time_value": "DATE", "value": "INT"},
    "primary_keys": ["signal", "geo_value", "time_value"],
    "all_columns": {"signal": "text", "geo_value": "text", "time_value": "date", "value": "int"},
    "value_columns": ["value"],
    "value_tolerance": math.sqrt(sys.float_info.epsilon),
    "metadata_keys": ["signal", "geo_value"],
    "time_window_column": "time_value",
    "time_window_days": -1,
    "add_versioning_debug_comments": False,
    "userid": "pytest_user",
    "version_history_comment": "pytest_metadata",
}

# The third ingest is an out-of-order patch between the first two. It splits the
# open version of (a, ny, 2025-01-01), which restores the old value in a version
# that starts at 2025-01-15. No other signal "a" row starts at 2025-01-15, so
# only the t2p branch of the incremental mode can find it.
INGESTS = [
    ("2025-01-08", [("a", "ca", "2025-01-01", 1), ("a", "ny", "2025-01-01", 2), ("b", "ca", "2025-01-01", 3)]),
    (
        "2025-01-15",
        [
            ("a", "ca", "2025-01-01", 1),
            ("a", "ny", "2025-01-01", 2),
            ("b", "ca", "2025-01-01", 4),
            ("b", "ca", "2025-01-08", 5),
            ("c", "tx", "2025-01-08", 6),
        ],
    ),
    ("2025-01-10", [("a", "ca", "2025-01-01", 1), ("a", "ny", "2025-01-01", 7), ("b", "ca", "2025-01-01", 3)]),
]

EXPECTED_FROM_MAIN = {
    "time_value": "SELECT DISTINCT signal, time_value FROM {table}",
    "all_versions": "SELECT DISTINCT report_ts_nominal_start, signal FROM {table}",
    "other_keys": "SELECT DISTINCT signal, geo_value FROM {table}",
    "coverage_crossref": f"""
        SELECT '{DAG_SCHEMA}', signal, geo_value, MIN(time_value), MAX(time_value)
        FROM {{table}} GROUP BY signal, geo_value
    """,
}


def _drop_schemas(pg_hook):
    for schema in (DAG_SCHEMA, VERSIONED, PIPELINE_RUN_SCHEMA):
        pg_hook.run(f"DROP SCHEMA IF EXISTS {schema} CASCADE;")


@pytest.fixture
def metadata_schema(pg_hook_delphi):
    _drop_schemas(pg_hook_delphi)
    for schema in (DAG_SCHEMA, VERSIONED, PIPELINE_RUN_SCHEMA):
        pg_hook_delphi.run(f"CREATE SCHEMA {schema};")
    run_sql_file(pg_hook_delphi, SQL_DIR / "initialize.sql", {"params": PARAMS})
    run_sql_file(pg_hook_delphi, SQL_DIR / "triggers.sql", {"params": PARAMS})
    run_sql_file(pg_hook_delphi, SQL_DIR / "initialize-latest.sql", {"params": PARAMS})
    yield
    _drop_schemas(pg_hook_delphi)


def _ingest(pg_hook, report_ts_nominal: str, rows: list[tuple]):
    source_table = f"{DAG_SCHEMA}.{PARAMS['source_table_name']}"
    pg_hook.run(f"DROP TABLE IF EXISTS {source_table};")
    pg_hook.run(f"CREATE TABLE {source_table} (signal TEXT, geo_value TEXT, time_value DATE, value INT);")
    pg_hook.insert_rows(source_table, rows)
    mock_ti = MagicMock()
    mock_ti.task.render_template.side_effect = lambda value, ctx: value
    params = PARAMS | {"report_ts_nominal": report_ts_nominal, "report_ts_actual": report_ts_nominal}
    run_versioning_ingest(pg_hook, params, {"ti": mock_ti})


def _metadata_contents(pg_hook) -> dict[str, set[tuple]]:
    return {
        name: set(pg_hook.get_records(f"SELECT * FROM {VERSIONED}.metadata_main_{name}"))
        for name in EXPECTED_FROM_MAIN
    }


def _expected_contents(pg_hook) -> dict[str, set[tuple]]:
    return {
        name: set(pg_hook.get_records(query.format(table=f"{VERSIONED}.main")))
        for name, query in EXPECTED_FROM_MAIN.items()
    }


def test_incremental_metadata_matches_full_scan(pg_hook_delphi, metadata_schema):
    for report_ts_nominal, rows in INGESTS:
        _ingest(pg_hook_delphi, report_ts_nominal, rows)

    actual = _metadata_contents(pg_hook_delphi)
    assert actual == _expected_contents(pg_hook_delphi)
    restored_starts = {start.date().isoformat() for start, signal in actual["all_versions"] if signal == "a"}
    assert "2025-01-15" in restored_starts


def test_rebuild_removes_stale_rows(pg_hook_delphi, metadata_schema):
    for report_ts_nominal, rows in INGESTS:
        _ingest(pg_hook_delphi, report_ts_nominal, rows)
    pg_hook_delphi.run(f"DELETE FROM {VERSIONED}.main WHERE signal = 'c';")

    run_sql_file(pg_hook_delphi, SQL_DIR / "metadata.sql", {"params": PARAMS | {"metadata_rebuild": True}})

    actual = _metadata_contents(pg_hook_delphi)
    assert actual == _expected_contents(pg_hook_delphi)
    assert all(row[0] != "c" for row in actual["time_value"])
