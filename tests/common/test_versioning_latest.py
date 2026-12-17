"""Tests for the latest table made by latest.sql and the update times made by update-time.sql.

After any sequence of ingests, the latest table must equal the open rows of the
versioned table, without the interval columns.
"""

import math
import sys
from unittest.mock import MagicMock

import pytest

from ..conftest import CONSTS, run_sql_file
from dags.common.pipeline.task_groups.versioning_ingest import run_versioning_ingest

SQL_DIR = CONSTS.SQL_ROOT / "common" / "versioning"
DAG_SCHEMA = "test_schema_latest"
PIPELINE_RUN_SCHEMA = "test_latest_pipeline_runs"
VERSIONED = f"{DAG_SCHEMA}_versioned"
LATEST_COLUMNS = "report_ts_nominal_start, signal, geo_value, time_value, value, pipeline_run_id, report_ts_actual"
PARAMS = {
    "pipeline_run_schema": PIPELINE_RUN_SCHEMA,
    "dag_schema": DAG_SCHEMA,
    "version_table_name": "main",
    "source_table_name": "raw",
    "column_types": {"signal": "TEXT", "geo_value": "TEXT", "time_value": "DATE", "value": "DOUBLE PRECISION"},
    "primary_keys": ["signal", "geo_value", "time_value"],
    "all_columns": {"signal": "text", "geo_value": "text", "time_value": "date", "value": "double precision"},
    "value_columns": ["value"],
    "value_tolerance": math.sqrt(sys.float_info.epsilon),
    "metadata_keys": ["signal", "geo_value"],
    "time_window_column": "time_value",
    "time_window_days": -1,
    "add_versioning_debug_comments": False,
    "userid": "pytest_user",
    "version_history_comment": "pytest_latest",
}


def _drop_schemas(pg_hook):
    for schema in (DAG_SCHEMA, VERSIONED, PIPELINE_RUN_SCHEMA):
        pg_hook.run(f"DROP SCHEMA IF EXISTS {schema} CASCADE;")


@pytest.fixture
def latest_schema(pg_hook_delphi):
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
    pg_hook.run(
        f"CREATE TABLE {source_table} (signal TEXT, geo_value TEXT, time_value DATE, value DOUBLE PRECISION);"
    )
    pg_hook.insert_rows(source_table, rows)
    mock_ti = MagicMock()
    mock_ti.task.render_template.side_effect = lambda value, ctx: value
    params = PARAMS | {"report_ts_nominal": report_ts_nominal, "report_ts_actual": report_ts_nominal}
    run_versioning_ingest(pg_hook, params, {"ti": mock_ti})


def _latest_rows(pg_hook) -> set[tuple]:
    return set(pg_hook.get_records(f"SELECT {LATEST_COLUMNS} FROM {VERSIONED}.latest_main"))


def _open_rows(pg_hook) -> set[tuple]:
    return set(
        pg_hook.get_records(
            f"SELECT {LATEST_COLUMNS} FROM {VERSIONED}.main WHERE report_ts_nominal_end IS NULL AND NOT is_deleted"
        )
    )


def _latest_start(pg_hook, signal: str, geo_value: str, time_value: str) -> str:
    row = pg_hook.get_first(
        f"SELECT report_ts_nominal_start FROM {VERSIONED}.latest_main"
        " WHERE signal = %s AND geo_value = %s AND time_value = %s",
        parameters=(signal, geo_value, time_value),
    )
    return row[0].date().isoformat()


def _update_times(pg_hook):
    return pg_hook.get_first(
        f"SELECT archive_update_time, latest_update_time, metadata_update_time"
        f" FROM {PIPELINE_RUN_SCHEMA}.update_times WHERE dag_name = %s AND version_table_name = %s",
        parameters=(DAG_SCHEMA, "main"),
    )


def test_latest_matches_open_rows_after_out_of_order_patch(pg_hook_delphi, latest_schema):
    _ingest(pg_hook_delphi, "2025-01-08", [("a", "ca", "2025-01-01", 1.0), ("a", "ny", "2025-01-01", 2.0)])
    _ingest(pg_hook_delphi, "2025-01-15", [("a", "ca", "2025-01-01", 3.0), ("a", "ny", "2025-01-01", 2.0)])
    # Out of order: splits the open row of (a, ny), which then starts at 2025-01-15.
    _ingest(pg_hook_delphi, "2025-01-10", [("a", "ny", "2025-01-01", 7.0), ("b", "tx", "2025-01-01", 8.0)])

    assert _latest_rows(pg_hook_delphi) == _open_rows(pg_hook_delphi)
    assert _latest_start(pg_hook_delphi, "a", "ny", "2025-01-01") == "2025-01-15"
    # A new key in an out-of-order run is closed, so it is not current.
    assert all(row[1] != "b" for row in _latest_rows(pg_hook_delphi))


def test_latest_keeps_keys_missing_from_source(pg_hook_delphi, latest_schema):
    _ingest(pg_hook_delphi, "2025-01-08", [("a", "ca", "2025-01-01", 1.0), ("a", "ny", "2025-01-01", 2.0)])
    _ingest(pg_hook_delphi, "2025-01-15", [("a", "ca", "2025-01-01", 3.0)])

    assert _latest_rows(pg_hook_delphi) == _open_rows(pg_hook_delphi)
    assert _latest_start(pg_hook_delphi, "a", "ny", "2025-01-01") == "2025-01-08"
    assert _latest_start(pg_hook_delphi, "a", "ca", "2025-01-01") == "2025-01-15"


def test_latest_ignores_changes_within_tolerance(pg_hook_delphi, latest_schema):
    _ingest(pg_hook_delphi, "2025-01-08", [("a", "ca", "2025-01-01", 1.0), ("a", "ny", "2025-01-01", None)])
    _ingest(
        pg_hook_delphi,
        "2025-01-15",
        [("a", "ca", "2025-01-01", 1.0 + 1e-12), ("a", "ny", "2025-01-01", float("nan"))],
    )

    assert _latest_rows(pg_hook_delphi) == _open_rows(pg_hook_delphi)
    assert _latest_start(pg_hook_delphi, "a", "ca", "2025-01-01") == "2025-01-08"
    assert _latest_start(pg_hook_delphi, "a", "ny", "2025-01-01") == "2025-01-08"


def test_latest_rebuild_matches_incremental(pg_hook_delphi, latest_schema):
    _ingest(pg_hook_delphi, "2025-01-08", [("a", "ca", "2025-01-01", 1.0), ("a", "ny", "2025-01-01", 2.0)])
    _ingest(pg_hook_delphi, "2025-01-15", [("a", "ca", "2025-01-01", 3.0), ("b", "tx", "2025-01-08", 4.0)])
    _ingest(pg_hook_delphi, "2025-01-10", [("a", "ny", "2025-01-01", 7.0)])
    incremental = _latest_rows(pg_hook_delphi)

    run_sql_file(pg_hook_delphi, SQL_DIR / "latest.sql", {"params": PARAMS | {"latest_mode": "rebuild"}})

    assert _latest_rows(pg_hook_delphi) == incremental


def test_update_times_are_recorded(pg_hook_delphi, latest_schema):
    _ingest(pg_hook_delphi, "2025-01-08", [("a", "ca", "2025-01-01", 1.0)])
    archive_time, latest_time, metadata_time = _update_times(pg_hook_delphi)
    assert None not in (archive_time, latest_time, metadata_time)
    # The latest table commits before the versioned table.
    assert latest_time < archive_time

    _ingest(pg_hook_delphi, "2025-01-15", [("a", "ca", "2025-01-01", 2.0)])
    later_archive_time, later_latest_time, later_metadata_time = _update_times(pg_hook_delphi)
    assert later_archive_time > archive_time
    assert later_latest_time > latest_time
    assert later_metadata_time > metadata_time
