"""Rate-like ave-fill geomap with a crosswalk whose weights change over time.

The _pairs table carries a time_value column, and crosswalk_keys=["time_value"]
makes each day use its own weights. County c1 and c2 swap populations between
the two days, so a static crosswalk would give the same weighting on both days.
"""

from datetime import date

import polars as pl
import pytest

from dags.common.pipeline.operators.geomap_operator import run_geomap
from tests.conftest import get_table_data_query

DAY1, DAY2 = date(2025, 1, 1), date(2025, 1, 2)


@pytest.fixture(autouse=True)
def _tables(pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    pg_hook_delphi.write_polars_df_to_postgres(
        pl.DataFrame(
            {
                "from_type": ["county"] * 4,
                "from_val": ["c1", "c2", "c1", "c2"],
                "to_type": ["state"] * 4,
                "to_val": ["st"] * 4,
                "time_value": [DAY1, DAY1, DAY2, DAY2],
                "pop": [100, 300, 300, 100],
            }
        ),
        "test_schema.time_crosswalk_pairs",
        {"from_type": "text", "from_val": "text", "to_type": "text", "to_val": "text", "time_value": "date", "pop": "int8"},
        mode="drop-create",
    )
    yield
    for table in ["time_crosswalk_pairs", "time_dataset", "time_out"]:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{table}")


def _geomap(pg_hook, context, rows: list[tuple[date, str, float]]) -> dict[date, float]:
    pg_hook.write_polars_df_to_postgres(
        pl.DataFrame(rows, schema=["time_value", "geo_value", "val"], orient="row"),
        "test_schema.time_dataset",
        {"time_value": "date", "geo_value": "text", "val": "float8"},
        mode="drop-create",
    )
    run_geomap(
        pg_hook=pg_hook,
        context=context,
        source="test_schema",
        rate_like=True,
        missing_fill_ave=True,
        from_table_name="time_dataset",
        to_table_name="time_out",
        from_code="county",
        to_code="state",
        data_col="val",
        group_by_cols=["time_value"],
        crosswalk_table_name="test_schema.time_crosswalk",
        crosswalk_keys=["time_value"],
    )
    return dict(get_table_data_query(pg_hook, "SELECT time_value, value FROM test_schema.time_out", "records"))


def test_each_day_uses_its_own_weights(pg_hook_delphi, mock_context):
    result = _geomap(
        pg_hook_delphi,
        mock_context,
        [(DAY1, "c1", 10.0), (DAY1, "c2", 20.0), (DAY2, "c1", 10.0), (DAY2, "c2", 20.0)],
    )

    # Day 1: (10*100 + 20*300) / 400. Day 2: (10*300 + 20*100) / 400.
    assert result == {DAY1: pytest.approx(17.5), DAY2: pytest.approx(12.5)}


def test_missing_source_geo_uses_that_days_present_weights(pg_hook_delphi, mock_context):
    result = _geomap(pg_hook_delphi, mock_context, [(DAY1, "c1", 10.0), (DAY1, "c2", 20.0), (DAY2, "c1", 10.0)])

    assert result == {DAY1: pytest.approx(17.5), DAY2: pytest.approx(10.0)}


def test_crosswalk_keys_need_rate_like_ave_fill(pg_hook_delphi, mock_context):
    with pytest.raises(AssertionError, match="crosswalk_keys"):
        run_geomap(
            pg_hook=pg_hook_delphi,
            context=mock_context,
            source="test_schema",
            rate_like=True,
            missing_fill_ave=False,
            from_table_name="time_dataset",
            to_table_name="time_out",
            from_code="county",
            to_code="state",
            data_col="val",
            group_by_cols=["time_value"],
            crosswalk_table_name="test_schema.time_crosswalk",
            crosswalk_keys=["time_value"],
            return_sql=True,
        )
