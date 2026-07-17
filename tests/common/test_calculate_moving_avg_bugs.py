"""Characterization tests documenting known bugs in calculate_moving_avg.sql.

These assert the macro's *current, broken* behavior on purpose -- they are a
living demonstration for the README's "Known issues" section, not a spec of
desired behavior. If someone fixes the macro (or retires it in favor of
common/smooth_long_table.sql) these should start failing; update or delete them
then. See dags/delphi_sleepcycle/docs/README.md.
"""

from datetime import date

import polars as pl
import pytest

from tests.conftest import CONSTS, get_table_data, run_sql_file

MA = CONSTS.SQL_ROOT / "common" / "calculate_moving_avg.sql"
SRC = f"test_schema.ma_bug_src__{CONSTS.DEFAULT_DS_NODASH}"
OUT = f"test_schema.ma_bug_out__{CONSTS.DEFAULT_DS_NODASH}"


def _write(pg, rows):
    """rows: (geo_value, time_value, value); measure is a constant 'm'."""
    df = pl.DataFrame(
        {
            "time_value": [r[1] for r in rows],
            "geo_value": [r[0] for r in rows],
            "measure": ["m"] * len(rows),
            "value": [r[2] for r in rows],
        },
        strict=False,
    )
    pg.write_polars_df_to_postgres(
        df, SRC,
        schema_types={"time_value": "date", "geo_value": "varchar", "measure": "varchar", "value": "float8"},
        mode="drop-create",
    )
    pg.run(f"DROP TABLE IF EXISTS {OUT};")


def _run_ma(pg, extra_partition_cols):
    params = {
        "source": "test_schema",
        "from_table_name": f"ma_bug_src__{CONSTS.DEFAULT_DS_NODASH}",
        "to_table_name": f"ma_bug_out__{CONSTS.DEFAULT_DS_NODASH}",
        "signal_col": "value",
        "smoothed_col": "value",
        "min_required_values": 4,
        "lookback_interval": "6 days",
        "date_interval": "1 day",
    }
    if extra_partition_cols is not None:
        params["extra_partition_cols"] = extra_partition_cols
    run_sql_file(pg, MA, {"params": params})


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS {SRC}; DROP TABLE IF EXISTS {OUT};")


def test_bug1_syntax_error_without_extra_partition_cols(pg_hook_delphi):
    """BUG 1: the macro won't even render without `extra_partition_cols`.

    The bare-column SELECT line (`{{ partition_cols() | replace(...) }},`)
    collapses to a stray leading comma, so Postgres rejects the statement. The
    macro therefore only runs in its partitioned mode.
    """
    _write(pg_hook_delphi, [("A", date(2025, 1, n), float(n)) for n in range(1, 9)])
    with pytest.raises(Exception) as exc:
        _run_ma(pg_hook_delphi, extra_partition_cols=None)
    assert "syntax error" in str(exc.value).lower()


def test_bug2_gapfill_orphans_absent_series_into_null_partition(pg_hook_delphi):
    """BUG 2: gap-fill ignores the partition cols, orphaning absent rows.

    The scaffold cross-joins only `geo_value` and left-joins on
    `(geo_value, time_value)`, not `measure`. Series SLOW lags (present through
    Jan 8) while FAST reaches Jan 10, so the global date range extends to Jan 10
    and SLOW gets gap-filled Jan 9/10 rows -- but with `measure = NULL`, landing
    in a junk (SLOW, NULL) partition instead of (SLOW, 'm'). The consequence:
    there is NO smoothed (SLOW, 'm') value for the recent gap days at all; they
    surface only as NULL-measure orphan rows.
    """
    fast = [("FAST", date(2025, 1, n), float(n)) for n in range(1, 11)]  # through Jan 10
    slow = [("SLOW", date(2025, 1, n), float(n)) for n in range(1, 9)]   # lags to Jan 8
    _write(pg_hook_delphi, fast + slow)
    _run_ma(pg_hook_delphi, extra_partition_cols=["measure"])

    out = get_table_data(pg_hook_delphi, OUT, "polars").filter(pl.col("geo_value") == "SLOW")

    # The real 'm' series stops at Jan 8 -- Jan 9/10 never get an 'm' row.
    m_dates = out.filter(pl.col("measure") == "m")["time_value"].to_list()
    assert max(m_dates) == date(2025, 1, 8)

    # Jan 9/10 exist only as orphaned NULL-measure rows (with NULL value).
    orphans = out.filter(pl.col("measure").is_null()).sort("time_value")
    assert orphans["time_value"].to_list() == [date(2025, 1, 9), date(2025, 1, 10)]
    assert orphans["value"].to_list() == [None, None]
