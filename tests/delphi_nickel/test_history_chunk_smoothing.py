"""Real-postgres check that a chunked history load smooths like one full run.

Runs the shared smoother with the nickel settings over a whole history and
over the chunk plan, each chunk cut to the span normalize keeps for it, and
compares the published days.
"""

import random
from datetime import date, datetime, timedelta

import polars as pl
import pytest

import dags.delphi_nickel.utils.constants as CONST
from dags.delphi_nickel.utils.history_chunks import normalize_date_bounds, plan_history_chunks
from tests.conftest import CONSTS, get_table_data, run_sql_file

SQL = CONSTS.SQL_ROOT / "common" / "smooth_long_table.sql"
SRC_NAME = f"chunk_smooth_src__{CONSTS.DEFAULT_DS_NODASH}"
OUT_NAME = f"chunk_smooth_out__{CONSTS.DEFAULT_DS_NODASH}"
PULL = {"filename": "f.parquet", "source_date": "20250630"}
HISTORY_START = date(2025, 1, 1)
PARAMS = {
    "params": {
        "source": "test_schema",
        "from_table_name": SRC_NAME,
        "to_table_name": OUT_NAME,
        "partition_cols": ["geo_value"],
        "value_cols": ["value"],
        "agg": "sum",
        "window_periods": CONST.SMOOTHING_WINDOW_DAYS,
        "min_required": 5,
    }
}


@pytest.fixture(autouse=True)
def _cleanup(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{SRC_NAME}; DROP TABLE IF EXISTS test_schema.{OUT_NAME};")


def _smooth(pg_hook, rows: list[tuple[str, date, float]]) -> dict[tuple[str, date], float]:
    pg_hook.write_polars_df_to_postgres(
        pl.DataFrame(
            {"geo_value": [r[0] for r in rows], "time_value": [r[1] for r in rows], "value": [r[2] for r in rows]}
        ),
        f"test_schema.{SRC_NAME}",
        schema_types={"geo_value": "varchar", "time_value": "date", "value": "float8"},
        mode="drop-create",
    )
    run_sql_file(pg_hook, SQL, PARAMS)
    out = get_table_data(pg_hook, f"test_schema.{OUT_NAME}", "polars").drop_nulls("value")
    return {(geo, day): value for geo, day, value in out.select("geo_value", "time_value", "value").iter_rows()}


def _chunked(pg_hook, rows, chunk_days: int) -> dict[tuple[str, date], float]:
    published = {}
    for chunk in plan_history_chunks(PULL, HISTORY_START, chunk_days):
        date_from, date_to = normalize_date_bounds(PULL["source_date"], chunk["time_window_days"], chunk["chunk_end"])
        kept = [r for r in rows if date.fromisoformat(date_from) <= r[1] <= date.fromisoformat(date_to)]
        # The pipeline cuts the pad after smoothing (calculate_7d_sums).
        chunk_start = datetime.strptime(chunk["chunk_start"], "%Y%m%d").date()
        chunk_end = datetime.strptime(chunk["chunk_end"], "%Y%m%d").date()
        chunk_out = {key: value for key, value in _smooth(pg_hook, kept).items() if chunk_start <= key[1] <= chunk_end}
        assert not published.keys() & chunk_out.keys(), "chunks published the same day twice"
        published |= chunk_out
    return published


def _days(start: date, end: date) -> list[date]:
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


def test_dense_series_with_holes_matches_full_run(pg_hook_delphi):
    rng = random.Random(7)
    rows = [("A", day, float(rng.randint(0, 50))) for day in _days(HISTORY_START, date(2025, 6, 30)) if rng.random() > 0.08]
    assert _chunked(pg_hook_delphi, rows, 30) == _smooth(pg_hook_delphi, rows)


def test_series_resuming_after_a_long_gap_near_a_chunk_start(pg_hook_delphi):
    """The one known difference; see README § History load.

    Chunks of 30 days from 2025-06-30 back: one starts on 2025-04-02. B resumes
    on 03-30 after a gap longer than the chunk pad, so that chunk only sees
    data from 03-30 and the smoother trims through 04-04. The full run publishes
    04-03 and 04-04, where 5 of 7 days already have data. The days right after
    B stops (02-01, 02-02) survive: the pad reaches the data after the gap.
    """
    resume = date(2025, 3, 30)
    rows = [("B", day, 1.0) for day in _days(date(2025, 1, 1), date(2025, 1, 31))]
    rows += [("B", day, 1.0) for day in _days(resume, date(2025, 6, 30))]
    full = _smooth(pg_hook_delphi, rows)
    chunked = _chunked(pg_hook_delphi, rows, 30)
    assert chunked.items() <= full.items()
    missing = sorted(day for _, day in full.keys() - chunked.keys())
    assert missing == _days(resume + timedelta(days=4), resume + timedelta(days=5))
