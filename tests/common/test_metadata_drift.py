"""The incrementally maintained metadata tables must match a full rebuild.

metadata.sql upserts the ingest delta from the `_enriched` and `_inserted` temp
tables. This runs a sequence of ingests that hits every interval-split case,
including out-of-order patches, and after each one checks that the four
metadata tables equal what `metadata_rebuild: true` computes from a full scan.
"""

import copy
import math
import sys
from unittest.mock import MagicMock

import pytest

from ..conftest import CONSTS, template_sql_file
from dags.common.pipeline.task_groups.versioning import run_versioning_ingest

SQL_DIR = CONSTS.SQL_ROOT / "common" / "versioning"
PARAMS = {
    "params": {
        "pipeline_run_schema": "test_md_pipeline_runs",
        "dag_schema": "test_md_versioning",
        "version_table_name": "main",
        "column_types": {
            "signal": "TEXT",
            "geo_value": "TEXT",
            "time_value": "DATE",
            "value": "DOUBLE PRECISION",
        },
        "primary_keys": ["signal", "geo_value", "time_value"],
        "all_columns": {"signal": "text", "geo_value": "text", "time_value": "date", "value": "double precision"},
        "value_columns": ["value"],
        "metadata_keys": ["signal", "geo_value"],
        "value_tolerance": math.sqrt(sys.float_info.epsilon),
        "time_window_column": "time_value",
        "time_window_days": -1,
        "add_versioning_debug_comments": True,
    }
}
META_SUFFIXES = ["time_value", "all_versions", "other_keys", "coverage_crossref"]

# (report_ts_nominal, rows). Ingest order is list order; nominal order is not.
INGESTS = [
    ("2024-01-01", [("a", "g1", "2023-12-01", 1), ("a", "g1", "2023-12-02", 2)]),
    # split_left on 12-01, unchanged 12-02, new_key b.
    ("2024-01-05", [("a", "g1", "2023-12-01", 10), ("a", "g1", "2023-12-02", 2), ("b", "g2", "2023-12-03", 5)]),
    # Patch: split_middle on the open 12-02 row, new_key c with an earlier time_value.
    ("2024-01-03", [("a", "g1", "2023-12-02", 3), ("c", "g3", "2023-11-01", 9)]),
    ("2024-01-04", [("b", "g2", "2023-12-03", 6)]),
    # Patch again: the 12-02 row now starts at 01-03 and ends at 01-05, with a
    # run at 01-04 in between -> split_right. Same value for c -> no change.
    ("2024-01-03", [("a", "g1", "2023-12-02", 4), ("c", "g3", "2023-11-01", 9)]),
    # Re-state the latest version with a new value -> update_exact_match.
    ("2024-01-05", [("b", "g2", "2023-12-03", 7)]),
]


@pytest.fixture(scope="module")
def schema(pg_hook_delphi):
    p = PARAMS["params"]
    _drop_all(pg_hook_delphi, p)
    for s in (p["dag_schema"], f"{p['dag_schema']}_versioned", p["pipeline_run_schema"]):
        pg_hook_delphi.run(f"CREATE SCHEMA {s};")
    pg_hook_delphi.run(template_sql_file(SQL_DIR / "initialize.sql", PARAMS))
    pg_hook_delphi.run(template_sql_file(SQL_DIR / "triggers.sql", PARAMS))
    pg_hook_delphi.run(template_sql_file(SQL_DIR / "initialize-latest.sql", PARAMS))
    yield
    _drop_all(pg_hook_delphi, p)


def _drop_all(pg_hook, p):
    for s in (p["dag_schema"], f"{p['dag_schema']}_versioned", p["pipeline_run_schema"]):
        pg_hook.run(f"DROP SCHEMA IF EXISTS {s} CASCADE;")


def _ingest(pg_hook, report_ts_nominal, rows):
    p = PARAMS["params"]
    staging = f"{p['dag_schema']}.staging"
    values = ", ".join(f"('{s}', '{g}', '{t}'::date, {v})" for s, g, t, v in rows)
    pg_hook.run(f"DROP TABLE IF EXISTS {staging};")
    pg_hook.run(f"CREATE TABLE {staging} (signal TEXT, geo_value TEXT, time_value DATE, value DOUBLE PRECISION);")
    pg_hook.run(f"INSERT INTO {staging} VALUES {values};")
    flat = p | {
        "report_ts_nominal": report_ts_nominal,
        "report_ts_actual": "2024-02-01 00:00:00",
        "userid": "pytest",
        "version_history_comment": "pytest",
        "source_table_name": "staging",
        "dag_run_id": "pytest",
        "raw_file_name": f"file_{report_ts_nominal}",
    }
    ti = MagicMock()
    ti.task.render_template.side_effect = lambda v, _ctx: v
    run_versioning_ingest(pg_hook, flat, {"ti": ti})


def _snapshot(pg_hook):
    meta = f"{PARAMS['params']['dag_schema']}_versioned.metadata_{PARAMS['params']['version_table_name']}"
    return {s: sorted(pg_hook.get_records(f"SELECT * FROM {meta}_{s}")) for s in META_SUFFIXES}


def test_incremental_metadata_matches_rebuild(pg_hook_delphi, schema):
    rebuild_params = copy.deepcopy(PARAMS)
    rebuild_params["params"]["metadata_rebuild"] = True
    rebuild_sql = template_sql_file(SQL_DIR / "metadata.sql", rebuild_params)

    for report_ts_nominal, rows in INGESTS:
        _ingest(pg_hook_delphi, report_ts_nominal, rows)
        incremental = _snapshot(pg_hook_delphi)
        pg_hook_delphi.run(rebuild_sql)
        rebuilt = _snapshot(pg_hook_delphi)
        for suffix in META_SUFFIXES:
            assert incremental[suffix] == rebuilt[suffix], f"{suffix} drifted after ingest {report_ts_nominal}"
        assert incremental["all_versions"], "all_versions is empty"

    # The sequence above must have exercised every interval-split case; the
    # debug comments record which case produced each row.
    table = f"{PARAMS['params']['dag_schema']}_versioned.{PARAMS['params']['version_table_name']}"
    comments = " ".join(c for (c,) in pg_hook_delphi.get_records(f"SELECT comments FROM {table}"))
    for case in ("new_key", "split_left", "split_middle", "split_right", "update_exact_match"):
        assert case in comments, f"test sequence never produced {case}"
