"""Parametrized tests for the versioning system using generated test scenarios.

This test module writes every scenario defined in versioning_scenarios.py to
tests/data/full/versioning/ at collection time, then runs them through the versioning system, comparing the actual results against
the expected timeline defined in each scenario's expected_timeline.csv file.

Each test scenario is a directory containing:
- IPTest_*.csv files: Input data files with naming pattern IPTest_{report_ts_nominal}v{report_ts_actual}.csv
- metadata.txt: Description of the scenario and generated files
- expected_timeline.csv: Expected version ranges after all insertions

Scenarios are defined in `tests/common/versioning_scenarios.py`; plot them with
`tools/visualize_versioning_tests.py` after a test run.

The test will:
1. Initialize the versioning schema
2. Run all insertions in the order specified by the CSV filenames
3. Compare the resulting version ranges against the expected timeline (the
   report_ts_nominal_start, report_ts_nominal_end, key, value, and
   report_ts_actual are all checked for equality; case_type is ignored).
4. Optionally visualize the results using the visualization tool
"""

import math
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import cast
from unittest.mock import MagicMock, patch

import polars as pl
import pytest

from ..conftest import CONSTS, get_table_data, load_csv_to_postgres, run_sql_file
from .versioning_scenarios import write_all
from dags.common.pipeline.task_groups.versioning_ingest import run_versioning_ingest

SQL_DIR = CONSTS.SQL_ROOT / "common" / "versioning"
TEST_SCENARIOS_DIR = CONSTS.DATA_PATH_FULL / "versioning"
SHARED_PARAMS = {
    "params": {
        "pipeline_run_schema": "test_pipeline_runs",
        "dag_schema": "test_schema_versioning",
        "version_table_name": "pytest_version_table_name",
        "column_types": {
            "key": "TEXT",
            "value": "INT",
        },
        "primary_keys": ["key"],
        "all_columns": {"key": "text", "value": "float"},
        "value_columns": ["value"],
        "value_tolerance": math.sqrt(sys.float_info.epsilon),
        "debug_versioning": True,
        "time_window_column": "time_value",
        "time_window_days": -1,
    }
}

@pytest.fixture(scope="session")
def versioning_schema(pg_hook_delphi):
    """Create schema, tables, and triggers once for all tests."""
    clear_everything(pg_hook_delphi, SHARED_PARAMS)
    # In production these schemas are created upstream by the create_schemas task;
    # initialize.sql assumes they already exist.
    dag_schema = SHARED_PARAMS["params"]["dag_schema"]
    pipeline_run_schema = SHARED_PARAMS["params"]["pipeline_run_schema"]
    pg_hook_delphi.run(f"CREATE SCHEMA IF NOT EXISTS {dag_schema};")
    pg_hook_delphi.run(f"CREATE SCHEMA IF NOT EXISTS {dag_schema}_versioned;")
    pg_hook_delphi.run(f"CREATE SCHEMA IF NOT EXISTS {pipeline_run_schema};")
    run_sql_file(pg_hook_delphi, SQL_DIR / "initialize.sql", SHARED_PARAMS)
    run_sql_file(pg_hook_delphi, SQL_DIR / "triggers.sql", SHARED_PARAMS)
    run_sql_file(pg_hook_delphi, SQL_DIR / "initialize-latest.sql", SHARED_PARAMS)
    yield
    clear_everything(pg_hook_delphi, SHARED_PARAMS)


@pytest.fixture(autouse=True)
def clean_data(pg_hook_delphi, versioning_schema):
    """Truncate data tables after each test, preserving schema/triggers."""
    yield
    dag = SHARED_PARAMS["params"]["dag_schema"]
    sub = SHARED_PARAMS["params"]["version_table_name"]
    prs = SHARED_PARAMS["params"]["pipeline_run_schema"]
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {dag}.pytest_raw")
    pg_hook_delphi.run(f"TRUNCATE {dag}_versioned.{sub} CASCADE")
    pg_hook_delphi.run(f"TRUNCATE {dag}_versioned.{sub}_audit CASCADE")
    pg_hook_delphi.run(f"TRUNCATE {dag}_versioned.latest_{sub}")
    pg_hook_delphi.run(f"TRUNCATE {prs}.update_times")
    pg_hook_delphi.run(f"TRUNCATE {prs}.pipeline_runs CASCADE")


def clear_everything(pg_hook, params: dict):
    """Clear all test tables and related objects."""
    dag_schema = params["params"]["dag_schema"]
    pipeline_run_schema = params["params"]["pipeline_run_schema"]
    pg_hook.run(f"""DROP SCHEMA IF EXISTS {dag_schema} CASCADE;""")
    pg_hook.run(f"""DROP SCHEMA IF EXISTS {dag_schema}_versioned CASCADE;""")
    pg_hook.run(f"""DROP SCHEMA IF EXISTS {pipeline_run_schema} CASCADE;""")
    trigger_list = [
        f"after_insert_{dag_schema}",
        f"after_update_{dag_schema}",
    ]
    for trigger in trigger_list:
        pg_hook.run(f"""DROP TRIGGER IF EXISTS {trigger} ON {dag_schema}_versioned.main;""")
    function_list = [
        f"after_insert_function_{dag_schema}",
        f"after_update_function_{dag_schema}",
    ]
    for function in function_list:
        pg_hook.run(f"""DROP FUNCTION IF EXISTS {function};""")


@dataclass
class FileInfo:
    path: Path
    filename: str
    report_ts_nominal: str
    report_ts_actual: str
    is_patch: bool


@dataclass
class Scenario:
    name: str
    path: Path
    files: list[FileInfo]
    expected_timeline: pl.DataFrame
    description: str
    category: str


def parse_filename_timestamps(filename: str) -> tuple[str, str]:
    """Extract nominal and actual timestamps from IPTest filename.

    IPTest_{report_ts_nominal:YYYYMMDD}v{report_ts_actual:YYYYMMDD}.csv -> (report_ts_nominal:YYYY-MM-DD, report_ts_actual:YYYY-MM-DD).
    """
    name = filename.replace(".csv", "").replace("IPTest_", "")
    nominal_part, actual_part = name.split("v")
    nominal_ts = f"{nominal_part[:4]}-{nominal_part[4:6]}-{nominal_part[6:8]}"
    actual_ts = f"{actual_part[:4]}-{actual_part[4:6]}-{actual_part[6:8]}"
    return nominal_ts, actual_ts


def parse_metadata(metadata_path: Path) -> tuple[str, str]:
    """Parse metadata.txt to extract scenario description and category."""
    content = metadata_path.read_text()
    description = ""
    category = ""

    for line in content.split("\n"):
        line = line.strip()
        if line.startswith("# Description:"):
            description = line.replace("# Description:", "").strip()
        elif line.startswith("# Category:"):
            category = line.replace("# Category:", "").strip()

    return description, category


def discover_scenarios() -> list[Scenario]:
    """Write all scenarios to the test data directory, then parse them back."""
    scenarios = []
    write_all(TEST_SCENARIOS_DIR)

    for scenario_dir in sorted(TEST_SCENARIOS_DIR.iterdir()):
        if not scenario_dir.is_dir():
            continue

        expected_timeline_path = scenario_dir / "expected_timeline.csv"
        metadata_path = scenario_dir / "metadata.txt"

        if not expected_timeline_path.exists():
            print(f"Warning: Skipping {scenario_dir.name} - missing expected_timeline.csv")
            continue

        description = ""
        category = ""
        if metadata_path.exists():
            description, category = parse_metadata(metadata_path)

        expected_timeline = pl.read_csv(expected_timeline_path, try_parse_dates=True).sort("report_ts_actual")

        if "case_type" in expected_timeline.columns:
            expected_timeline = expected_timeline.drop("case_type")

        iptest_files = sorted(scenario_dir.glob("IPTest_*.csv"))
        files = []
        for file_path in iptest_files:
            filename = file_path.name
            nominal_ts, actual_ts = parse_filename_timestamps(filename)
            is_patch = nominal_ts != actual_ts

            files.append(
                FileInfo(
                    path=file_path,
                    filename=filename,
                    report_ts_nominal=nominal_ts,
                    report_ts_actual=actual_ts,
                    is_patch=is_patch,
                )
            )

        # Sort for insertion order. Insertion order follows report timestamp actual
        # (report timestamp nominal breaks ties, but should never happen).
        files.sort(key=lambda f: (f.report_ts_actual, f.report_ts_nominal))

        scenarios.append(
            Scenario(
                name=scenario_dir.name,
                path=scenario_dir,
                files=files,
                expected_timeline=expected_timeline,
                description=description,
                category=category,
            )
        )

    return scenarios


_ti = MagicMock()
_ti.task.render_template.side_effect = lambda v, _ctx: v
_TEST_CONTEXT = {"ti": _ti}


def run_insert_procedure(
        pg_hook,
        file_path: Path,
        params: dict,
        report_ts_nominal: str,
        report_ts_actual: str,
        source_table_name: str = "pytest_raw",
        userid: str = "pytest_user",
        version_history_comment: str = "pytest_comment",
):
    """Run the versioning insert and update procedure for a single file."""
    dag_schema = params["params"]["dag_schema"]
    load_csv_to_postgres(pg_hook, file_path, f"{dag_schema}.{source_table_name}")
    pg_hook.run(f"ALTER TABLE {dag_schema}.{source_table_name} ALTER COLUMN value TYPE INT USING value::INT;")
    flat_params = params["params"] | {
        "report_ts_nominal": report_ts_nominal,
        "report_ts_actual": report_ts_actual,
        "userid": userid,
        "version_history_comment": version_history_comment,
        "source_table_name": source_table_name,
        "add_versioning_debug_comments": params["params"].get("add_versioning_debug_comments", False),
    }
    mock_ti = MagicMock()
    mock_ti.task.render_template.side_effect = lambda value, ctx: value
    mock_context = {"ti": mock_ti}
    run_versioning_ingest(pg_hook, flat_params, mock_context)
    pg_hook.run(f"DROP TABLE IF EXISTS {dag_schema}.{source_table_name};")



def normalize_dataframe_for_comparison(df: pl.DataFrame) -> pl.DataFrame:
    """Normalize a DataFrame for comparison: convert None/NULLs, sort."""
    df = df.with_columns(pl.col("report_ts_nominal_start").dt.date().cast(pl.Utf8))
    if not df.filter(pl.col("report_ts_nominal_end").is_not_null()).is_empty():
        df = df.with_columns(pl.col("report_ts_nominal_end").dt.date().cast(pl.Utf8))
    df = df.with_columns(pl.col("report_ts_actual").dt.date().cast(pl.Utf8))
    df = df.sort(["key", "report_ts_nominal_start", "report_ts_actual"])
    return df

SCENARIOS = discover_scenarios()
SCENARIO_IDS = [s.name for s in SCENARIOS]


@pytest.mark.parametrize("scenario", SCENARIOS, ids=SCENARIO_IDS)
def test_versioning_scenario(pg_hook_delphi, scenario: Scenario):
    """Test a versioning scenario."""
    pg_hook_delphi.log_sql = False

    import copy
    params = copy.deepcopy(SHARED_PARAMS)
    params["params"]["version_history_comment"] = f"pytest_{scenario.name}"

    for file_info in scenario.files:
        run_insert_procedure(
            pg_hook_delphi,
            file_info.path,
            params,
            file_info.report_ts_nominal,
            file_info.report_ts_actual,
        )

    dag_schema = params["params"]["dag_schema"]
    result_timeline = get_table_data(
        pg_hook_delphi, f"{dag_schema}_versioned.{params['params']['version_table_name']}", "polars"
    )
    result_timeline = cast("pl.DataFrame", result_timeline)
    result_timeline = result_timeline.select(
        [
            pl.col("report_ts_nominal_start"),
            pl.col("report_ts_nominal_end"),
            pl.col("key"),
            pl.col("value"),
            pl.col("report_ts_actual"),
        ]
    )
    result_timeline = normalize_dataframe_for_comparison(result_timeline)
    expected_timeline = normalize_dataframe_for_comparison(scenario.expected_timeline)

    versioned_table = f"{dag_schema}_versioned.{params['params']['version_table_name']}"
    latest_table = f"{dag_schema}_versioned.latest_{params['params']['version_table_name']}"
    latest_columns = "report_ts_nominal_start, key, value, pipeline_run_id, report_ts_actual"
    open_rows = pg_hook_delphi.get_records(
        f"SELECT {latest_columns} FROM {versioned_table} WHERE report_ts_nominal_end IS NULL AND NOT is_deleted"
    )
    latest_rows = pg_hook_delphi.get_records(f"SELECT {latest_columns} FROM {latest_table}")
    assert sorted(latest_rows) == sorted(open_rows), "Latest table does not match the open rows of the versioned table"

    try:
        assert result_timeline.equals(expected_timeline), "Data mismatch between actual and expected results"
    except AssertionError as e:
        output_path = scenario.path / "actual_result.csv"
        result_timeline.write_csv(output_path)

        print(f"\n{'=' * 80}")
        print(f"SCENARIO: {scenario.name}")
        print(f"Description: {scenario.description}")
        print(f"Category: {scenario.category}")
        print(f"{'=' * 80}\n")
        print("EXPECTED:")
        print(expected_timeline)
        print("\nACTUAL:")
        print(result_timeline)
        print(f"\nActual results written to: {output_path}")
        print(f"{'=' * 80}\n")
        raise AssertionError(f"Scenario '{scenario.name}' failed: {e}") from e


def test_discover_scenarios():
    """Test that we can discover test scenarios."""
    # Reuse SCENARIOS: discovering again would rewrite the fixtures and delete failed runs' actual_result.csv.
    print(f"\nDiscovered {len(SCENARIOS)} scenarios:")
    for scenario in SCENARIOS:
        print(f"  - {scenario.name}: {len(scenario.files)} files, {scenario.description}")


def _clip_cutoffs(files: list[FileInfo]) -> list[str]:
    """Nominal dates that split the insertion order into before/after, as clip.sql requires."""
    cutoffs = []
    for cutoff in sorted({f.report_ts_nominal for f in files}):
        before = [f.report_ts_nominal < cutoff for f in files]
        if any(before) and before == sorted(before, reverse=True):
            cutoffs.append(cutoff)
    return cutoffs


CLIP_CASES = [(s, c) for s in SCENARIOS for c in _clip_cutoffs(s.files)]


def _snapshot(pg_hook, params: dict) -> dict[str, pl.DataFrame]:
    p = params["params"]
    table = f"{p['dag_schema']}_versioned.{p['version_table_name']}"
    tables = {
        "versioned": table,
        "audit": f"{table}_audit",
        "latest": f"{p['dag_schema']}_versioned.latest_{p['version_table_name']}",
        "pipeline_runs": f"{p['pipeline_run_schema']}.pipeline_runs",
    }
    return {
        role: cast("pl.DataFrame", get_table_data(pg_hook, name, "polars")).sort(pl.all())
        for role, name in tables.items()
    }


@pytest.mark.parametrize(("scenario", "cutoff"), CLIP_CASES, ids=[f"{s.name}-{c[:10]}" for s, c in CLIP_CASES])
def test_clip_restores_state_before_cutoff(pg_hook_delphi, scenario: Scenario, cutoff: str):
    """Ingesting every file and clipping at a cutoff matches ingesting only the files before it."""
    params = SHARED_PARAMS

    for f in scenario.files:
        if f.report_ts_nominal >= cutoff:
            break
        run_insert_procedure(pg_hook_delphi, f.path, params, f.report_ts_nominal, f.report_ts_actual)
    expected = _snapshot(pg_hook_delphi, params)

    for f in scenario.files:
        if f.report_ts_nominal >= cutoff:
            run_insert_procedure(pg_hook_delphi, f.path, params, f.report_ts_nominal, f.report_ts_actual)
    clip_params = {"params": params["params"] | {"cutoff": cutoff}}

    full = _snapshot(pg_hook_delphi, params)
    run_sql_file(pg_hook_delphi, SQL_DIR / "clip.sql", {"params": clip_params["params"] | {"dry_run": True}})
    after_dry_run = _snapshot(pg_hook_delphi, params)
    assert all(after_dry_run[t].equals(full[t]) for t in full), "dry run must not change anything"

    run_sql_file(pg_hook_delphi, SQL_DIR / "clip.sql", {"params": clip_params["params"] | {"dry_run": False}})
    actual = _snapshot(pg_hook_delphi, params)

    # After a pre-cutoff patch or same-date re-pull, a reopened row can be credited to a neighbouring run.
    pre = [f.report_ts_nominal for f in scenario.files if f.report_ts_nominal < cutoff]
    if not all(a < b for a, b in zip(pre, pre[1:])):
        for t in ("versioned", "latest"):
            expected[t], actual[t] = (
                df.drop("pipeline_run_id", "report_ts_actual").sort(pl.all()) for df in (expected[t], actual[t])
            )
    for t in expected:
        assert actual[t].equals(expected[t]), f"{t} differs after clipping at {cutoff}"

    versioned_table = f"{params['params']['dag_schema']}_versioned.{params['params']['version_table_name']}"
    latest_columns = "report_ts_nominal_start, key, value, pipeline_run_id, report_ts_actual"
    open_rows = pg_hook_delphi.get_records(
        f"SELECT {latest_columns} FROM {versioned_table} WHERE report_ts_nominal_end IS NULL AND NOT is_deleted"
    )
    latest_rows = pg_hook_delphi.get_records(
        f"SELECT {latest_columns} FROM {params['params']['dag_schema']}_versioned.latest_{params['params']['version_table_name']}"
    )
    assert sorted(latest_rows) == sorted(open_rows), f"latest table does not match the open rows after clip at {cutoff}"
    stamps = pg_hook_delphi.get_first(
        f"SELECT archive_update_time, latest_update_time FROM {params['params']['pipeline_run_schema']}.update_times"
        f" WHERE dag_name = '{params['params']['dag_schema']}'"
        f" AND version_table_name = '{params['params']['version_table_name']}'"
    )
    assert stamps is not None
    assert all(t is not None for t in stamps), "clip must stamp archive_update_time and latest_update_time"


def _ingest_that_fails_in_the_versioned_load(pg_hook, f: FileInfo, params: dict):
    """Ingest a file, but fail after the latest table is updated and before the versioned load commits."""
    from dags.common.pipeline.task_groups import versioning_ingest

    real = versioning_ingest._run_transaction

    def fail_versioned_load(hook, steps, *args, **kwargs):
        if any(name == "define_previous_version" for name, _ in steps):
            raise RuntimeError("simulated failure")
        return real(hook, steps, *args, **kwargs)

    with (
        patch.object(versioning_ingest, "_run_transaction", fail_versioned_load),
        pytest.raises(RuntimeError, match="simulated failure"),
    ):
        run_insert_procedure(pg_hook, f.path, params, f.report_ts_nominal, f.report_ts_actual)
    pg_hook.run(f"DROP TABLE IF EXISTS {params['params']['dag_schema']}.pytest_raw")


def _in_order_prefix(files: list[FileInfo]) -> list[FileInfo]:
    """The leading files whose nominal dates strictly increase, i.e. the ingests that take the upsert path."""
    prefix = []
    for f in files:
        if prefix and f.report_ts_nominal <= prefix[-1].report_ts_nominal:
            break
        prefix.append(f)
    return prefix


IN_ORDER_SCENARIOS = [s for s in SCENARIOS if len(_in_order_prefix(s.files)) >= 2]


@pytest.mark.parametrize("retry", [True, False], ids=["retry", "next_file"])
@pytest.mark.parametrize("scenario", IN_ORDER_SCENARIOS, ids=[s.name for s in IN_ORDER_SCENARIOS])
def test_failed_ingest_is_reconciled_by_the_next_ingest(pg_hook_delphi, scenario: Scenario, retry: bool):
    """An ingest that dies after updating latest leaves no trace once the next ingest starts."""
    params = SHARED_PARAMS
    first, failing, *rest = _in_order_prefix(scenario.files)
    run_insert_procedure(pg_hook_delphi, first.path, params, first.report_ts_nominal, first.report_ts_actual)
    _ingest_that_fails_in_the_versioned_load(pg_hook_delphi, failing, params)
    if not retry and not rest:
        pytest.skip("no later file to ingest")

    for f in [failing, *rest] if retry else rest:
        run_insert_procedure(pg_hook_delphi, f.path, params, f.report_ts_nominal, f.report_ts_actual)

    p = params["params"]
    versioned_table = f"{p['dag_schema']}_versioned.{p['version_table_name']}"
    latest_columns = "report_ts_nominal_start, key, value, pipeline_run_id, report_ts_actual"
    open_rows = pg_hook_delphi.get_records(
        f"SELECT {latest_columns} FROM {versioned_table} WHERE report_ts_nominal_end IS NULL AND NOT is_deleted"
    )
    latest_rows = pg_hook_delphi.get_records(
        f"SELECT {latest_columns} FROM {p['dag_schema']}_versioned.latest_{p['version_table_name']}"
    )
    assert sorted(latest_rows) == sorted(open_rows)
    unfinished = pg_hook_delphi.get_first(
        f"SELECT count(*) FROM {p['pipeline_run_schema']}.pipeline_runs WHERE finished_at IS NULL"
    )[0]
    assert unfinished == 0
