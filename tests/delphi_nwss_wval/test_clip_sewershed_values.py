"""Real-postgres tests for clip_sewershed_values.sql in include/sql/nwss_wval.

The tests use cap_quantile 1.0 (the maximum), so the caps are easy to compute by hand.
The cap logic does not depend on the quantile.
"""

from datetime import date, timedelta

import polars as pl
import pytest

from dags.delphi_nwss_wval.utils import constants as CONST
from tests.conftest import CONSTS, create_postgres_table, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "nwss_wval" / "clip_sewershed_values.sql"
LONG = "wval_long_clip_test"
CAPS = "wval_caps_clip_test"
CLIPPED = "wval_clipped_clip_test"
PARAMS = {
    "params": {
        "pipeline_id": "test_schema",
        "long_table_name": LONG,
        "caps_table_name": CAPS,
        "clipped_table_name": CLIPPED,
        "geo_type": CONST.GEO_TYPE,
        "cap_quantile": 1.0,
        "baseline_resets": [("flu_wval", 8, 1), ("covid_wval", 4, 1), ("covid_wval", 10, 1)],
    }
}
FIRST_WEEK = date(2023, 1, 7)
LAST_WEEK = date(2025, 12, 27)
FLU_SPIKES = {date(2025, 1, 4): 1000.0, date(2025, 10, 4): 500.0}


def _flu_value(week: date) -> float:
    """2 before 2023-08-01, 4 until 2024-08-01, 10 after, plus two spikes."""
    if week in FLU_SPIKES:
        return FLU_SPIKES[week]
    if week < date(2023, 8, 1):
        return 2.0
    if week < date(2024, 8, 1):
        return 4.0
    return 10.0


WEEKS = [FIRST_WEEK + timedelta(weeks=ii) for ii in range((LAST_WEEK - FIRST_WEEK).days // 7 + 1)]


@pytest.fixture(autouse=True)
def _tables(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    create_postgres_table(pg_hook_delphi, CONST.LONG_TABLE_COLUMNS, f"test_schema.{LONG}")
    rows = [("flu_wval", CONST.GEO_TYPE, "a", "source", week, _flu_value(week)) for week in WEEKS]
    # Less than a year of covid: no cap, so even 1e21 is not clipped.
    rows += [
        ("covid_wval", CONST.GEO_TYPE, "a", "source", date(2025, 11, 1), 1.0e21),
        ("covid_wval", CONST.GEO_TYPE, "a", "source", date(2025, 11, 8), 3.0),
        ("flu_wval", "state", "sa", "ave", date(2025, 11, 8), 1.0e9),
    ]
    pg_hook_delphi.insert_rows(f"test_schema.{LONG}", rows, target_fields=list(CONST.LONG_TABLE_COLUMNS))
    run_sql_file(pg_hook_delphi, SQL, PARAMS)
    yield
    for table in [LONG, CAPS, CLIPPED]:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{table}")


def _clipped(pg_hook) -> pl.DataFrame:
    return get_table_data(pg_hook, f"test_schema.{CLIPPED}", "polars")


def test_caps_use_all_data_before_each_reset(pg_hook_delphi):
    caps = get_table_data(pg_hook_delphi, f"test_schema.{CAPS}", "polars").filter(pl.col("signal") == "flu_wval")
    # 2022-08-01 and 2023-08-01 start less than a year after the first value, so they
    # take the next cap. 2024-08-01: max before it is 4. 2025-08-01: max before it is 1000.
    assert dict(caps.select("period_start", "cap").iter_rows()) == {
        date(2022, 8, 1): 4.0,
        date(2023, 8, 1): 4.0,
        date(2024, 8, 1): 4.0,
        date(2025, 8, 1): 1000.0,
    }


def test_values_are_clipped_at_the_cap_of_their_period(pg_hook_delphi):
    flu = dict(_clipped(pg_hook_delphi).filter(pl.col("signal") == "flu_wval").select("time_value", "value").iter_rows())
    assert flu[date(2023, 1, 7)] == 2.0
    assert flu[date(2024, 7, 27)] == 4.0
    # 2024-08-01 period, cap 4.
    assert flu[date(2024, 8, 3)] == 4.0
    assert flu[date(2025, 1, 4)] == 4.0
    # 2025-08-01 period, cap 1000.
    assert flu[date(2025, 8, 2)] == 10.0
    assert flu[date(2025, 10, 4)] == 500.0
    assert len(flu) == len(WEEKS)


def test_signal_with_less_than_a_year_of_data_is_not_clipped(pg_hook_delphi):
    covid = _clipped(pg_hook_delphi).filter(pl.col("signal") == "covid_wval")
    assert sorted(covid["value"].to_list()) == [3.0, 1.0e21]
    caps = get_table_data(pg_hook_delphi, f"test_schema.{CAPS}", "polars").filter(pl.col("signal") == "covid_wval")
    assert caps["cap"].is_null().all()


def test_only_sewershed_rows_are_clipped(pg_hook_delphi):
    assert _clipped(pg_hook_delphi)["geo_type"].unique().to_list() == [CONST.GEO_TYPE]


def test_task_resets_cover_every_signal():
    assert set(CONST.BASELINE_RESETS) == set(CONST.PATHOGEN_SIGNAL_MAP.values())
