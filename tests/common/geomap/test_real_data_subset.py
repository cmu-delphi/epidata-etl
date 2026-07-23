from datetime import date

import numpy as np
import polars as pl
import pytest

from dags.common.pipeline.operators.geomap_operator import run_geomap
from tests.common.geomap.utils import (
    get_crosswalk_data,
    load_reduced_crosswalk_df,
)
from tests.conftest import CONSTS, get_table_data

@pytest.fixture(autouse=True)
def clean_output_tables(pg_hook_delphi):
    yield
    for from_code in ["county"]:
        for to_code in ["state", "zip"]:
            for test_type in ["count_fill_zero", "count_fill_ave", "rate_fill_zero", "rate_fill_ave"]:
                pg_hook_delphi.run(
                    f"DROP TABLE IF EXISTS test_schema.{from_code}_{to_code}_transformed_{test_type}__{CONSTS.DEFAULT_DS_NODASH}"
                )


def get_test_dataset():
    """Get the test dataset."""
    df = pl.DataFrame(
        {
            "time_value": date(2025, 1, 3),
            "geo_value": ["04001", "04003", "04005", "04007", "04011", "04012", "04013"],
            "value": [1, 0, 1, 2, 3, 4, 5],
        },
        strict=False,
    )
    return df


@pytest.fixture
def test_dataset(pg_hook_delphi):
    """Test dataset."""
    # fmt: skip
    df = get_test_dataset()
    # for airflow run this is generated through sqlexecuteoperator which has the context
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        f"test_schema.test_dataset__{CONSTS.DEFAULT_DS_NODASH}",
        schema_types={"time_value": "date", "geo_value": "varchar(5)", "value": "float8"},
        mode="create",
    )
    yield
    pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.test_dataset__{CONSTS.DEFAULT_DS_NODASH}")

def polars_geo_aggregate(
    rate_like: bool,
    missing_fill_ave: bool,
    df: pl.DataFrame,
    data_col: str,
    group_by_cols: list[str],
    from_code: str,
    to_code: str,
    from_code_col: str,
    to_code_col: str,
    crosswalk_df: pl.DataFrame,
) -> pl.DataFrame:
    """A Polars implementation of the geomap operator."""
    if not rate_like and not missing_fill_ave:
        # A port of map_count_like.sql.
        crosswalk = (
            crosswalk_df
            .group_by([from_code, to_code])
            .agg(pl.col("population").sum().alias("crosswalk_pop"))
        )
        source_geo_pop = (
            crosswalk_df
            .group_by([from_code])
            .agg(pl.col("population").sum().alias("source_pop"))
        )
        joined_df = (
            df.join(crosswalk, left_on=from_code_col, right_on=from_code, how="right")
            .join(source_geo_pop, on=from_code, how="left")
            .with_columns((pl.col(data_col) * pl.col("crosswalk_pop") / pl.col("source_pop")).alias(data_col))
            .group_by([to_code] + group_by_cols)
            .agg(pl.col(data_col).sum().alias(data_col))
            .with_columns(pl.col(to_code).alias(to_code_col))
            .filter(pl.col("time_value").is_not_null())
            .sort([to_code_col] + group_by_cols)
        )
        return joined_df
    elif not rate_like and missing_fill_ave:
        # A port of map_count_like_fill_ave.sql.
        crosswalk = (
            crosswalk_df
            .group_by([from_code, to_code])
            .agg(pl.col("population").sum().alias("crosswalk_pop"))
        )
        source_pop = (
            crosswalk_df
            .group_by([from_code])
            .agg(pl.col("population").sum().alias("source_pop"))
        )
        target_pop = (
            crosswalk_df
            .group_by([to_code])
            .agg(pl.col("population").sum().alias("target_pop"))
        )
        data_keys = df.select(group_by_cols + [from_code_col]).unique()
        target_nonmissing_pop = (
            crosswalk_df
            .join(data_keys, left_on=from_code, right_on=from_code_col, how="inner")
            .group_by([to_code] + group_by_cols)
            .agg(pl.col("population").sum().alias("target_nonmissing_pop"))
        )
        joined_df = (
            df.join(crosswalk, left_on=from_code_col, right_on=from_code, how="right")
            .join(source_pop, on=from_code, how="left")
            .join(target_pop, on=to_code, how="left")
            .join(target_nonmissing_pop, on=[to_code] + group_by_cols, how="left")
            .with_columns(
                (pl.col(data_col).fill_null(0) / pl.col("source_pop") *
                 pl.col("crosswalk_pop") / pl.col("target_nonmissing_pop") *
                 pl.col("target_pop")).alias(data_col)
            )
            .group_by([to_code] + group_by_cols)
            .agg(pl.col(data_col).sum().alias(data_col))
            .with_columns(pl.col(to_code).alias(to_code_col))
            .filter(pl.col("time_value").is_not_null())
            .sort([to_code_col] + group_by_cols)
        )
        return joined_df
    elif rate_like and not missing_fill_ave:
        # A port of map_rate_like.sql.
        crosswalk = (
            crosswalk_df
            .group_by([from_code, to_code])
            .agg(pl.col("population").sum().alias("crosswalk_pop"))
        )
        target_code_pop = (
            crosswalk_df
            .group_by([to_code])
            .agg(pl.col("population").sum().alias("target_pop"))
        )
        joined_df = (
            df
            .join(crosswalk, left_on=from_code_col, right_on=from_code, how="right")
            .join(target_code_pop, on=to_code, how="left")
            # Match SQL's NULLIF(x, 'NaN').
            .with_columns(
                pl.when(pl.col(data_col).is_nan())
                .then(pl.lit(None))
                .otherwise(pl.col(data_col))
                .alias("clean_data")
            )
            .with_columns(
                (pl.col("clean_data") * pl.col("crosswalk_pop") / pl.col("target_pop")).alias(data_col)
            )
        )
        joined_df = (
            joined_df
            .group_by([to_code] + group_by_cols)
            .agg(pl.col(data_col).sum().alias(data_col))
            .with_columns(pl.col(to_code).alias(to_code_col))
            .filter(pl.col("time_value").is_not_null())
            .sort([to_code_col] + group_by_cols)
        )
        return joined_df
    elif rate_like and missing_fill_ave:
        # A port of map_rate_like_fill_ave.sql.
        crosswalk = (
            crosswalk_df
            .group_by([from_code, to_code])
            .agg(pl.col("population").sum().alias("crosswalk_pop"))
        )
        data_keys = (
            df.filter(
                pl.col(data_col).is_not_null() &
                (pl.col(data_col).cast(pl.Float64) != float('nan'))
            )
            .select(group_by_cols + [from_code_col])
            .unique()
        )
        target_code_pop = (
            crosswalk_df
            .join(data_keys, left_on=from_code, right_on=from_code_col, how="inner")
            .group_by([to_code] + group_by_cols)
            .agg(pl.col("population").sum().alias("target_pop"))
        )
        joined_df = (
            df.join(crosswalk, left_on=from_code_col, right_on=from_code, how="right")
            .join(target_code_pop, on=[to_code] + group_by_cols, how="left")
            .with_columns((pl.col(data_col).fill_null(0) * pl.col("crosswalk_pop") / pl.col("target_pop")).alias(data_col))
            .group_by([to_code] + group_by_cols)
            .agg(pl.col(data_col).sum().alias(data_col))
            .with_columns(pl.col(to_code).alias(to_code_col))
            .filter(pl.col("time_value").is_not_null())
            .sort([to_code_col] + group_by_cols)
        )
        return joined_df
    else:
        raise ValueError("Invalid combination of rate_like and missing_fill_ave")


@pytest.mark.parametrize("rate_like,missing_fill_ave,from_code,to_code,from_code_col,to_code_col", [
    (False, False, "county", "state", "county", "state"),
    (False, False, "county", "zip", "county", "zip"),
    (False, True, "county", "state", "county", "state"),
    (False, True, "county", "zip", "county", "zip"),
    (True, False, "county", "state", "county", "state"),
    (True, False, "county", "zip", "county", "zip"),
    (True, True, "county", "state", "county", "state"),
    (True, True, "county", "zip", "county", "zip"),
])
def test_geomap_aggregation_real_data(pg_hook_delphi, test_dataset, load_reduced_crosswalk_df, mock_context, rate_like, missing_fill_ave, from_code, to_code, from_code_col, to_code_col):
    """Test that the geomap operator works correctly for all combinations."""
    if rate_like and missing_fill_ave:
        test_type = "rate_fill_ave"
    elif rate_like and not missing_fill_ave:
        test_type = "rate_fill_zero"
    elif not rate_like and missing_fill_ave:
        test_type = "count_fill_ave"
    else:
        test_type = "count_fill_zero"

    # This disables Airflow splatting all SQL to the logs. Re-enable for debugging.
    pg_hook_delphi.log_sql = False

    to_table_prefix = f"{from_code}_{to_code}_transformed_{test_type}"
    run_geomap(
        pg_hook=pg_hook_delphi,
        context=mock_context,
        rate_like=rate_like,
        source="test_schema",
        missing_fill_ave=missing_fill_ave,
        from_table_name=f"test_dataset__{CONSTS.DEFAULT_DS_NODASH}",
        to_table_name=f"{to_table_prefix}__{CONSTS.DEFAULT_DS_NODASH}",
        from_code=from_code,
        to_code=to_code,
        data_col="value",
        group_by_cols=["time_value"],
        crosswalk_table_name="test_schema.crosswalk_20200101",
    )
    sql_aggregated_df = get_table_data(
        pg_hook_delphi, f"test_schema.{to_table_prefix}__{CONSTS.DEFAULT_DS_NODASH}", "polars"
    )
    sql_aggregated_df = sql_aggregated_df.rename({"geo_value": to_code_col})
    crosswalk_df = get_crosswalk_data(pg_hook_delphi, "test_schema.crosswalk_20200101", "polars")
    test_dataset = get_test_dataset()
    test_dataset = test_dataset.rename({"geo_value": from_code_col})
    python_aggregated_df = polars_geo_aggregate(
        rate_like=rate_like,
        missing_fill_ave=missing_fill_ave,
        df=test_dataset,
        data_col="value",
        group_by_cols=["time_value"],
        from_code=from_code,
        to_code=to_code,
        from_code_col=from_code_col,
        to_code_col=to_code_col,
        crosswalk_df=crosswalk_df,
    )

    sql_result = sql_aggregated_df.select([to_code_col, "time_value", "value"])
    python_result = python_aggregated_df.select([to_code_col, "time_value", "value"])
    # Make sure we're getting non-trivial output.
    assert len(sql_result) > 0
    assert len(python_result) > 0

    # # Debug: Print some sample data to understand differences
    # print(f"\nSQL result shape: {sql_result.shape}")
    # print(f"Python result shape: {python_result.shape}")
    # print(f"\nSQL result sample:")
    # print(sql_result.head(10))
    # print(f"\nPython result sample:")
    # print(python_result.head(10))

    # # Check if they have the same columns and data types
    # print(f"\nSQL columns: {sql_result.columns}")
    # print(f"Python columns: {python_result.columns}")
    # print(f"SQL dtypes: {sql_result.dtypes}")
    # print(f"Python dtypes: {python_result.dtypes}")

    # Use close comparison instead of exact equality
    sql_values = sql_result.select("value").to_series().to_numpy()
    python_values = python_result.select("value").to_series().to_numpy()
    assert np.allclose(sql_values, python_values, rtol=1e-10)


def test_count_like_sums_noise_var_alongside_value(pg_hook_delphi, load_reduced_crosswalk_df, mock_context):
    """Sleepcycle's geomap propagates a second column, noise_var, through the same
    count-like SUM path as value: county->state is nested (crosswalk weight 1), so
    SUM(noise_var) is exactly the sum of the county variances (variances add). This
    pins that a second data_col is summed identically to value."""
    pg_hook_delphi.log_sql = False
    fips = ["04001", "04003", "04005", "04007", "04011", "04012", "04013"]
    df = pl.DataFrame(
        {
            "time_value": date(2025, 1, 3),
            "geo_value": fips,
            "value": [1.0, 0.0, 1.0, 2.0, 3.0, 4.0, 5.0],
            # Distinct from value so a bug that reuses value's sum would be caught.
            "noise_var": [0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5],
        },
        strict=False,
    )
    src = f"test_schema.nv_src__{CONSTS.DEFAULT_DS_NODASH}"
    out = f"test_schema.nv_out__{CONSTS.DEFAULT_DS_NODASH}"
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        src,
        schema_types={"time_value": "date", "geo_value": "varchar(5)", "value": "float8", "noise_var": "float8"},
        mode="drop-create",
    )
    try:
        run_geomap(
            pg_hook=pg_hook_delphi,
            context=mock_context,
            source="test_schema",
            rate_like=False,
            missing_fill_ave=False,
            from_table_name=f"nv_src__{CONSTS.DEFAULT_DS_NODASH}",
            to_table_name=f"nv_out__{CONSTS.DEFAULT_DS_NODASH}",
            from_code="county",
            to_code="state",
            data_col=["value", "noise_var"],
            data_col_to=["value", "noise_var"],
            group_by_cols=["time_value"],
            crosswalk_table_name="test_schema.crosswalk_20200101",
        )
        sql_df = get_table_data(pg_hook_delphi, out, "polars").rename({"geo_value": "state"})

        crosswalk_df = get_crosswalk_data(pg_hook_delphi, "test_schema.crosswalk_20200101", "polars")
        src_df = df.rename({"geo_value": "county"})
        common = dict(
            rate_like=False, missing_fill_ave=False, df=src_df, group_by_cols=["time_value"],
            from_code="county", to_code="state", from_code_col="county", to_code_col="state",
            crosswalk_df=crosswalk_df,
        )
        expected_value = polars_geo_aggregate(data_col="value", **common)
        expected_nv = polars_geo_aggregate(data_col="noise_var", **common)

        j = sql_df.sort("state").join(expected_value.select(["state", "value"]).sort("state"), on="state", suffix="_exp")
        j = j.join(expected_nv.select(["state", "noise_var"]).sort("state"), on="state", suffix="_expnv")
        assert len(j) > 0
        assert np.allclose(j["value"].to_numpy(), j["value_exp"].to_numpy(), rtol=1e-10)
        assert np.allclose(j["noise_var"].to_numpy(), j["noise_var_expnv"].to_numpy(), rtol=1e-10)
    finally:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS {src}; DROP TABLE IF EXISTS {out};")
