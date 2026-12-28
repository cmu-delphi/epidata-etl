"""Restate of quartz test dates after an out-of-order drop.

The integration test runs the quartz aggregate and signal SQL and the versioning
ingest against Postgres. It skips the geomap step: the per-zip counts table
has the same columns as a geomapped table, so the signal SQL reads it directly.
"""

import math
import sys
from unittest.mock import MagicMock

import pytest

import dags.delphi_quartz.utils.constants as CONST
from dags.common.pipeline.task_groups.versioning import run_versioning_ingest
from dags.delphi_quartz.quartz_restate import latest_report_ts, restate_dates

from tests.conftest import CONSTS, create_postgres_table, run_sql_file

QUARTZ_SQL = CONSTS.SQL_ROOT / "quartz"
VERSIONING_SQL = CONSTS.SQL_ROOT / "common" / "versioning"

SCHEMA = "test_quartz_restate"
LEDGER_SCHEMA = "test_quartz_restate_runs"
ZIP = "15213"
TESTS_SIGNAL = "covid_ag_num_tests"
POSITIVE_SIGNAL = "covid_ag_num_positive"
RAW_PCT_SIGNAL = "covid_ag_raw_pct_positive"
SMOOTHED_SIGNAL = "covid_ag_smoothed_pct_positive"

VERSIONING_PARAMS = {
    "pipeline_run_schema": LEDGER_SCHEMA,
    "dag_schema": SCHEMA,
    "version_table_name": "main",
    "column_types": CONST.LONG_TABLE_COLUMNS,
    "primary_keys": CONST.VERSIONING_SCHEMA["primary_keys"],
    "all_columns": list(CONST.LONG_TABLE_COLUMNS),
    "value_columns": CONST.VERSIONING_SCHEMA["value_columns"],
    "value_tolerance": math.sqrt(sys.float_info.epsilon),
    "metadata_keys": None,
    "partition_values": [],
    "init_versioning_with_indices": True,
    "time_window_column": "time_value",
    "time_window_days": -1,
    "userid": "pytest_user",
    "version_history_comment": "",
    "add_versioning_debug_comments": False,
}


def test_restate_dates_extends_the_range_by_the_pool_window():
    assert restate_dates("2026-01-30", "2026-02-01") == [
        "2026-01-30",
        "2026-01-31",
        "2026-02-01",
        "2026-02-02",
        "2026-02-03",
        "2026-02-04",
        "2026-02-05",
        "2026-02-06",
        "2026-02-07",
    ]


def test_restate_dates_single_day():
    dates = restate_dates("2026-01-01", "2026-01-01")
    assert dates[0] == "2026-01-01"
    assert dates[-1] == "2026-01-07"
    assert len(dates) == CONST.POOL_DAYS


@pytest.fixture
def quartz_schema(pg_hook_delphi):
    def drop_schemas():
        for schema in (SCHEMA, f"{SCHEMA}_versioned", LEDGER_SCHEMA):
            pg_hook_delphi.run(f"DROP SCHEMA IF EXISTS {schema} CASCADE")

    drop_schemas()
    for schema in (SCHEMA, f"{SCHEMA}_versioned", LEDGER_SCHEMA):
        pg_hook_delphi.run(f"CREATE SCHEMA {schema}")
    run_sql_file(pg_hook_delphi, VERSIONING_SQL / "initialize.sql", {"params": VERSIONING_PARAMS})
    run_sql_file(pg_hook_delphi, VERSIONING_SQL / "initialize-latest.sql", {"params": VERSIONING_PARAMS})
    run_sql_file(pg_hook_delphi, VERSIONING_SQL / "triggers.sql", {"params": VERSIONING_PARAMS})
    create_postgres_table(pg_hook_delphi, CONST.RAW_RECORDS_COLUMNS, f"{SCHEMA}.{CONST.RAW_RECORDS_TABLE}")
    yield pg_hook_delphi
    drop_schemas()


def add_records(pg_hook, drop_label: str, time_value: str, num_tests: int, num_positive: int):
    """Accumulate one drop's valid covid tests for one test date."""
    pg_hook.run(
        f"""
        INSERT INTO {SCHEMA}.{CONST.RAW_RECORDS_TABLE}
            (result_id, assay, zip5, age_years, is_positive, is_valid_test, time_value)
        SELECT '{drop_label}-' || test_index, 'covid', '{ZIP}', 30, test_index <= {num_positive}, TRUE, '{time_value}'
        FROM generate_series(1, {num_tests}) AS test_index
        """
    )


def aggregate_and_version(
    pg_hook, affected_dates: list[str], report_ts_nominal: str, run_label: str, smooth_through: str | None = None
):
    """The quartz steps after accumulate: aggregate, signals, versioning ingest."""
    agg_table = f"agg_{run_label}"
    long_table = f"long_{run_label}"
    run_sql_file(
        pg_hook,
        QUARTZ_SQL / "aggregate_by_zip.sql",
        {
            "params": {
                "source": SCHEMA,
                "to_table_name": agg_table,
                "raw_records_table": CONST.RAW_RECORDS_TABLE,
                "assay": "covid",
                "affected_dates": affected_dates,
                "age_groups": CONST.AGE_GROUPS,
            }
        },
    )
    create_postgres_table(pg_hook, CONST.LONG_TABLE_COLUMNS, f"{SCHEMA}.{long_table}")
    signal_params = {
        "pipeline_id": SCHEMA,
        "long_table_name": long_table,
        "from_table_name": agg_table,
        "geo_res": "zip",
        "tests_signal": TESTS_SIGNAL,
        "positive_signal": POSITIVE_SIGNAL,
        "pct_signal": RAW_PCT_SIGNAL,
        "smoothed_signal": SMOOTHED_SIGNAL,
        "min_obs": CONST.MIN_OBS,
        "pool_window_days": CONST.POOL_DAYS - 1,
        "smooth_through": smooth_through,
    }
    run_sql_file(pg_hook, QUARTZ_SQL / "insert_raw_signal.sql", {"params": signal_params})
    run_sql_file(pg_hook, QUARTZ_SQL / "insert_smoothed_signal.sql", {"params": signal_params})

    task_instance = MagicMock()
    task_instance.task.render_template.side_effect = lambda value, _context: value
    run_versioning_ingest(
        pg_hook,
        VERSIONING_PARAMS
        | {
            "source_table_name": long_table,
            "report_ts_nominal": report_ts_nominal,
            "report_ts_actual": report_ts_nominal,
            "raw_file_name": run_label,
            "dag_run_id": run_label,
        },
        {"ti": task_instance},
    )


def open_value(pg_hook, signal: str, time_value: str) -> float | None:
    row = pg_hook.get_first(
        f"""
        SELECT value FROM {SCHEMA}_versioned.main
        WHERE signal = '{signal}' AND age_group = 'total' AND time_value = '{time_value}'
          AND report_ts_nominal_end IS NULL AND is_deleted IS FALSE
        """
    )
    return row[0] if row else None


def restate(pg_hook, start_date: str, end_date: str):
    """The quartz_restate steps: extended dates, newest ledger report time, smoothing bound."""
    affected_dates = restate_dates(start_date, end_date)
    report_ts = latest_report_ts(pg_hook, dag_name=SCHEMA, pipeline_run_schema=LEDGER_SCHEMA)
    aggregate_and_version(
        pg_hook,
        affected_dates,
        report_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "restate",
        smooth_through=affected_dates[-1],
    )


def test_restate_publishes_records_from_an_out_of_order_drop(quartz_schema):
    pg_hook = quartz_schema

    add_records(pg_hook, "drop_0105", "2026-01-01", num_tests=60, num_positive=6)
    aggregate_and_version(pg_hook, ["2026-01-01"], "2026-01-05", "drop_0105")
    add_records(pg_hook, "drop_0108", "2026-01-07", num_tests=60, num_positive=6)
    aggregate_and_version(pg_hook, ["2026-01-07"], "2026-01-08", "drop_0108")

    # The 01-06 drop is replayed after the 01-08 drop, and it holds more tests for 01-01.
    add_records(pg_hook, "drop_0106", "2026-01-01", num_tests=40, num_positive=10)
    aggregate_and_version(pg_hook, ["2026-01-01"], "2026-01-06", "drop_0106")

    # Versioning bounds the replay at 01-08, so the open rows do not have the 40 new tests.
    assert open_value(pg_hook, TESTS_SIGNAL, "2026-01-01") == 60
    assert open_value(pg_hook, SMOOTHED_SIGNAL, "2026-01-07") == pytest.approx(100 * 12.5 / 121)

    assert latest_report_ts(pg_hook, dag_name=SCHEMA, pipeline_run_schema=LEDGER_SCHEMA).day == 8
    restate(pg_hook, "2026-01-01", "2026-01-01")

    assert open_value(pg_hook, TESTS_SIGNAL, "2026-01-01") == 100
    assert open_value(pg_hook, POSITIVE_SIGNAL, "2026-01-01") == 16
    assert open_value(pg_hook, RAW_PCT_SIGNAL, "2026-01-01") == pytest.approx(100 * 16.5 / 101)
    assert open_value(pg_hook, SMOOTHED_SIGNAL, "2026-01-01") == pytest.approx(100 * 16.5 / 101)
    # 01-07 is outside the restated range, but its smoothing window holds 01-01.
    assert open_value(pg_hook, SMOOTHED_SIGNAL, "2026-01-07") == pytest.approx(100 * 22.5 / 161)
    # The 01-07 counts did not change, so the 01-08 drop still owns them.
    assert open_value(pg_hook, TESTS_SIGNAL, "2026-01-07") == 60

    history = pg_hook.get_records(
        f"""
        SELECT report_ts_nominal_start::date::text, report_ts_nominal_end::date::text, value
        FROM {SCHEMA}_versioned.main
        WHERE signal = '{TESTS_SIGNAL}' AND age_group = 'total' AND time_value = '2026-01-01'
        ORDER BY report_ts_nominal_start
        """
    )
    assert history == [
        ("2026-01-05", "2026-01-06", 60),
        ("2026-01-06", "2026-01-08", 100),
        ("2026-01-08", None, 100),
    ]


def test_restate_corrects_smoothed_dates_that_have_no_raw_records(quartz_schema):
    pg_hook = quartz_schema

    # One drop holds 01-01 and 01-09, so it publishes smoothed values for the empty days 01-02 to 01-07.
    add_records(pg_hook, "drop_0110_a", "2026-01-01", num_tests=60, num_positive=6)
    add_records(pg_hook, "drop_0110_b", "2026-01-09", num_tests=60, num_positive=6)
    aggregate_and_version(pg_hook, ["2026-01-01", "2026-01-09"], "2026-01-10", "drop_0110")
    assert open_value(pg_hook, SMOOTHED_SIGNAL, "2026-01-07") == pytest.approx(100 * 6.5 / 61)

    add_records(pg_hook, "drop_0112", "2026-01-11", num_tests=60, num_positive=6)
    aggregate_and_version(pg_hook, ["2026-01-11"], "2026-01-12", "drop_0112")
    add_records(pg_hook, "drop_0111", "2026-01-01", num_tests=40, num_positive=10)
    aggregate_and_version(pg_hook, ["2026-01-01"], "2026-01-11", "drop_0111")
    assert open_value(pg_hook, SMOOTHED_SIGNAL, "2026-01-07") == pytest.approx(100 * 6.5 / 61)

    # 01-01 is the only date of the extended range 01-01 to 01-07 that has raw records.
    restate(pg_hook, "2026-01-01", "2026-01-01")

    for day in range(1, 8):
        assert open_value(pg_hook, SMOOTHED_SIGNAL, f"2026-01-0{day}") == pytest.approx(100 * 16.5 / 101)
    # The 01-09 window starts at 01-03, so the restate does not change it.
    assert open_value(pg_hook, SMOOTHED_SIGNAL, "2026-01-09") == pytest.approx(100 * 6.5 / 61)
