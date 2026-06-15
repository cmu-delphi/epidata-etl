"""Validate that `signal` can be treated as just another group_by_col.

The NSSP refactor wants to drop the per-signal Python loop and instead feed a
long `(…, signal, value)` table to the *common* geomap transforms with
`signal` added to `group_by_cols`. This proves that doing so is equivalent to
running each signal separately through the same transform — for all four
transforms, and in particular for the ave-fill variants where the denominator
is per-signal (the two signals here have *different* reporting coverage).
"""

from datetime import date

import numpy as np
import polars as pl
import pytest

from dags.common.pipeline.operators.geomap_operator import run_geomap
from tests.common.geomap.utils import load_reduced_crosswalk_df  # noqa: F401  (pytest fixture)
from tests.conftest import CONSTS, get_table_data

DS = CONSTS.DEFAULT_DS_NODASH

# Two signals with deliberately different county coverage so the ave-fill
# denominator (restricted to reporting source geos) differs per signal.
SIGNAL_COVERAGE = {
    "sig_a": ["04001", "04003", "04005", "04007"],
    "sig_b": ["04005", "04007", "04011", "04012", "04013"],
}


def _long_df() -> pl.DataFrame:
    rows = []
    for signal, fips_list in SIGNAL_COVERAGE.items():
        for i, fips in enumerate(fips_list):
            rows.append({"time_value": date(2025, 1, 3), "geo_value": fips, "signal": signal, "value": float(i + 1)})
    return pl.DataFrame(rows)


@pytest.fixture
def long_dataset(pg_hook_delphi):
    df = _long_df()
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        f"test_schema.long_ds__{DS}",
        schema_types={"time_value": "date", "geo_value": "varchar(5)", "signal": "varchar(16)", "value": "float8"},
        mode="create",
    )
    # Per-signal tables, mimicking the old wide/per-signal flow.
    for signal in SIGNAL_COVERAGE:
        pg_hook_delphi.run(
            f"DROP TABLE IF EXISTS test_schema.long_ds_{signal}__{DS};"
            f"CREATE TABLE test_schema.long_ds_{signal}__{DS} AS "
            f"SELECT * FROM test_schema.long_ds__{DS} WHERE signal = '{signal}';"
        )
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.long_ds__{DS}")
    for signal in SIGNAL_COVERAGE:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.long_ds_{signal}__{DS}")


def _cleanup(pg_hook_delphi):
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.combined_out__{DS}")
    for signal in SIGNAL_COVERAGE:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.persignal_out_{signal}__{DS}")


@pytest.mark.parametrize(
    "rate_like,missing_fill_ave",
    [(True, False), (True, True), (False, False), (False, True)],
    ids=["rate_zero", "rate_ave", "count_zero", "count_ave"],
)
def test_signal_as_group_by_matches_per_signal(
    pg_hook_delphi, long_dataset, load_reduced_crosswalk_df, mock_context, rate_like, missing_fill_ave
):
    """One long call with signal in group_by == per-signal calls concatenated."""
    pg_hook_delphi.log_sql = False
    _cleanup(pg_hook_delphi)

    common = dict(
        pg_hook=pg_hook_delphi,
        context=mock_context,
        source="test_schema",
        rate_like=rate_like,
        missing_fill_ave=missing_fill_ave,
        from_code="county",
        to_code="state",
        data_col="value",
        crosswalk_table_name="test_schema.crosswalk_20200101",
    )

    # 1. Long call: signal carried as an extra grouping column.
    run_geomap(
        from_table_name=f"long_ds__{DS}",
        to_table_name=f"combined_out__{DS}",
        group_by_cols=["time_value", "signal"],
        **common,
    )
    combined = get_table_data(pg_hook_delphi, f"test_schema.combined_out__{DS}", "polars")

    # 2. Per-signal calls, concatenated (the old loop).
    per_signal_frames = []
    for signal in SIGNAL_COVERAGE:
        run_geomap(
            from_table_name=f"long_ds_{signal}__{DS}",
            to_table_name=f"persignal_out_{signal}__{DS}",
            group_by_cols=["time_value"],
            **common,
        )
        frame = get_table_data(pg_hook_delphi, f"test_schema.persignal_out_{signal}__{DS}", "polars")
        per_signal_frames.append(frame.with_columns(pl.lit(signal).alias("signal")))
    per_signal = pl.concat(per_signal_frames)

    # 3. Compare on the shared keys.
    key = ["signal", "geo_value", "time_value"]
    combined_s = combined.select(key + ["value"]).sort(key)
    per_signal_s = per_signal.select(key + ["value"]).sort(key)

    assert len(combined_s) > 0
    assert combined_s.select(key).equals(per_signal_s.select(key)), (
        f"key mismatch:\ncombined={combined_s.select(key)}\nper_signal={per_signal_s.select(key)}"
    )
    assert np.allclose(
        combined_s["value"].to_numpy(), per_signal_s["value"].to_numpy(), rtol=1e-10
    ), f"value mismatch:\ncombined={combined_s}\nper_signal={per_signal_s}"

    _cleanup(pg_hook_delphi)
