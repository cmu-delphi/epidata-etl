from datetime import date

import numpy as np
import polars as pl
import pytest
from dags.common.pipeline.operators.geomap_operator import GeomapOperator
from polars.testing import assert_frame_equal
from tests.common.geomap.utils import run_geomap_operator
from tests.conftest import get_table_data_query


@pytest.fixture(autouse=True)
def clean_output_tables(pg_hook_delphi):
    yield
    for table in ["no_fill", "ave_fill", "a_output", "b_output", "c_output"]:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{table}")


@pytest.fixture
def county_state_crosswalk(pg_hook_delphi):
    """A minimal crosswalk with a few states and a few counties per state.

    The geo_values are county/fips-like, with the first two digits giving the
    state, and the next two the specific county.
    """
    crosswalk = pl.DataFrame(
        {
            "version_id": [20231229] * 7,
            "county": ["0101", "0102", "0201", "0202", "0301", "0401", "0402"],
            "state": ["al", "al", "ca", "ca", "nd", "me", "me"],
            "population": [10, 11, 20, 21, 30, 40, 41],
        },
        strict=False,
    )
    crosswalk_schema = {"version_id": "int4", "county": "varchar(4)", "state": "varchar(2)", "population": "int8"}
    pg_hook_delphi.write_polars_df_to_postgres(
        crosswalk,
        "test_schema.county_state_crosswalk",
        crosswalk_schema,
        mode="create",
    )
    yield crosswalk
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.county_state_crosswalk")


@pytest.fixture
def many_to_one_dataset(pg_hook_delphi):
    """Many to one dataset.

    the data is just increasing in
    order, with some negatives thrown in to make sure those are handled
    correctly as well.
    """
    # fmt: off
    df = pl.DataFrame(
        {
            "time_value": date(2025, 1, 3),
            "geo_value": ["0101", "0102", "0201", "0202", "0301", "0401", "0402"],
            "a": [            -1,      0,      1,      2,      3,      4,      5],
            "b": [           6.0,      7,      8,      9,     10,    -11,    -12],
        },
        strict=False
    )
    # fmt: on

    df_schema = {
        "time_value": "date",
        "geo_value": "varchar(4)",
        "a": "int8",
        "b": "float8",
    }
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        f"test_schema.many_to_one_dataset",
        df_schema,
        mode="create",
    )
    yield df
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.many_to_one_dataset")


# fmt: off
# we expect count-like to just add the data, since each county/from_code is
# going to exactly one state/to_code
many_one_count_like_result = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        # note that this *is* alphabetical, even though the original was
        # *not*
        "some_geo_col": [  "al",  "ca",      "me", "nd"],
        "a":            [-1 + 0, 1 + 2,     4 + 5,    3],
        "b":            [6 + 7,  8 + 9, -11 + -12,   10],
    }
)
# fmt: on

# fmt: off
# rate-like averages the values from the sub-locations
many_one_rate_like_result = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        # note that this *is* alphabetical, even though the original was
        # *not*
        "some_geo_col": ["al", "ca", "me", "nd"],
        "a": [
            (-1 * 10 + 0 * 11) / (10+11),
            (1 * 20 + 2 * 21) / (20+21),
            # the next two are swapped because of the ordering
            (4 * 40 + 5 * 41) / (40+41),
            (3 * 30) / (30)
        ],
        "b": [
            (6 * 10 + 7 * 11) / (10+11),
            (8 * 20 + 9 * 21) / (20+21),
            (-11 * 40 + -12 * 41) / (40+41),
            (10 * 30) / (30),
        ],
    }
)
# fmt: on


@pytest.mark.parametrize(
    "rate_like, expected", [(False, many_one_count_like_result), (True, many_one_rate_like_result)]
)
def test_many_one_no_missing(
    pg_hook_delphi,
    many_to_one_dataset,
    county_state_crosswalk,
    mock_context,
    rate_like,
    expected,
):
    expected = expected.with_columns(a=pl.col("a").cast(pl.Float64), b=pl.col("b").cast(pl.Float64))
    for col in ["a", "b"]:
        geo = GeomapOperator(
            task_id="count_like_map",
            conn_id="postgres_default",
            rate_like=rate_like,
            missing_fill_ave=False,
            source="test_schema",
            from_table_name="many_to_one_dataset",
            to_table_name="no_fill",
            from_code="county",
            to_code="state",
            data_col=col,
            group_by_cols=["time_value"],
            from_geo_col="geo_value",
            to_geo_col="some_geo_col",
            crosswalk_table_name="test_schema.county_state_crosswalk",
            crosswalk_version_id=20231229,
        )
        run_geomap_operator(geo, mock_context)
        result = get_table_data_query(pg_hook_delphi,
            f"SELECT * FROM test_schema.no_fill", "polars"
        )
        result = result.rename({"val": col})
        assert_frame_equal(result, expected.select(["time_value", "some_geo_col", col]))


        geo = GeomapOperator(
            task_id="count_like_map",
            conn_id="postgres_default",
            rate_like=rate_like,
            missing_fill_ave=True,
            source="test_schema",
            from_table_name="many_to_one_dataset",
            to_table_name="ave_fill",
            from_code="county",
            to_code="state",
            data_col=col,
            group_by_cols=["time_value"],
            from_geo_col="geo_value",
            to_geo_col="some_geo_col",
            crosswalk_table_name="test_schema.county_state_crosswalk",
            crosswalk_version_id=20231229,
        )
        run_geomap_operator(geo, mock_context)

        result = get_table_data_query(pg_hook_delphi,
            f"SELECT * FROM test_schema.ave_fill", "polars"
        )
        result = result.rename({"val": col})
        assert_frame_equal(result, expected.select(["time_value", "some_geo_col", col]))


#
#
#
#
# Roughly the same, but now with Nones and NaNs
#
#
@pytest.fixture
def many_to_one_nan_dataset(pg_hook_delphi):
    """many to one with missing data.

    Cases this dataset covers:
    - all are None for one to_code
    - all are nan for one to_code
    - one is None for one to_code
    - one is nan for one to_code
    """
    # fmt: off
    df = pl.DataFrame(
        {
            "time_value": date(2025, 1, 3),
            "geo_value": ["0101", "0102", "0201", "0202", "0301", "0401", "0402"],
            "a": [          None,  None,       1,      2,      3,      4,      5],
            "b": [           6.0,     7,       8, np.nan, np.nan, np.nan,    -12],
            "c": [           13,     14,      15,     16,     17,   None,     19],
        },
        strict=False
    )
    # fmt: on
    df_schema = {"time_value": "date", "geo_value": "varchar(4)", "a": "int8", "b": "float8", "c": "int8"}
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        f"test_schema.many_to_one_nan_dataset",
        df_schema,
        mode="create",
    )
    yield df
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.many_to_one_nan_dataset")


# what follows is the expected transformations to the state level for the above
# data. There is a single parametric test that iterates over them, since the
# actual code is quite similar
# fmt: off
# we expect the result to just add the data, since each county/from_code is
# going to exactly one state/to_code
many_one_missing_zero_fill_count_like = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        # note that this *is* alphabetical, even though the original was
        # *not*
        "some_geo_col": [   "al",    "ca",     "me",   "nd"],
        "val":            [   None,   1 + 2,    4 + 5,      3],
        "val_b":            [  6.0 + 7,   8 + 0,  0 + -12, None],
        "val_c":            [13 + 14, 15+16,     0 + 19,     17]
    }
)

many_one_missing_zero_fill_rate_like = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        # note that this *is* alphabetical, even though the original was
        # *not*
        "some_geo_col": ["al", "ca", "me", "nd"],
        "val": [
            None,                          # al
            (1 * 20 + 2 * 21) / (20+21),   # ca
            # the next two are swapped because of the ordering
            (4 * 40 + 5 * 41) / (40+41),   # me
            (3 * 30) / (30)                # nd
        ],
        "val_b": [
            (6 * 10 + 7 * 11) / (10+11),   # al
            (8 * 20 + 0 * 21) / (20+21),   # ca
            (0 * 40 + -12 * 41) / (40+41), # me
            None                           # nd
        ],
        "val_c": [
            (13 * 10 + 14 * 11) / (10+11), # al
            (15 * 20 + 16 * 21) / (20+21), # ca
            ( 0 * 40 + 19 * 41) / (40+41), # me
            (17 * 30 ) / (30),             # nd
        ],
    }
)

# Ave filling rates drops the population of missing locations, and returns None
# if every location is missing
many_one_missing_ave_fill_rate_like = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        # note that this *is* alphabetical, even though the original was
        # *not*
        "some_geo_col": ["al", "ca", "me", "nd"],
        "val": [
            None,                          # al
            (1 * 20 + 2 * 21) / (20+21),   # ca
            # the next two are swapped because of the ordering
            (4 * 40 + 5 * 41) / (40+41),   # me
            (3 * 30) / (30)                # nd
        ],
        "val_b": [
            (6 * 10 + 7 * 11) / (10+11),   # al
            (8 * 20 + 0 * 21) / (20),   # ca
            (0 * 40 + -12 * 41) / (41), # me
            None                           # nd
        ],
        "val_c": [
            (13 * 10 + 14 * 11) / (10+11), # al
            (15 * 20 + 16 * 21) / (20+21), # ca
            ( 0 * 40 + 19 * 41) / (41), # me
            (17 * 30 ) / (30),             # nd
        ],
    }
)

# to get average filling for counts we
# 1. divide by a county's population (to get a rate)
# 2. multiply by the weight (which is the county population divided by the
#    relevant state population)
# 3. multiply by the state's total population (to get back to a count)
# putting 1 and 2 together, we actually just divide by the relevant state
# population, and then multiplying by the total population
# If nothing is missing, this is a very complicated way of adding the
# sub-populations
many_one_missing_ave_fill_count_like = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        # note that this *is* alphabetical, even though the original was
        # *not*
        "some_geo_col": ["al", "ca", "me", "nd"],
        "val": [
            None,                                     # al
            (1 * 20/20 + 2 *21/21) / (20+21) * (20+21),# ca
            # the next two are swapped because of the ordering
            (4 *40/40 + 5 *41/41) / (40+41) * (40+41),# me
            (3 * 30/30) / (30) * 30                   # nd
        ],
        "val_b": [
            (6 * 10/10 + 7 * 11/11) / (10+11) * (10+11), # al
            (8 * 20/20 + 0 * 21/21) / (20) * (20+21),    # ca
            (0 * 40/40 + -12 * 41/41) / (41) * (40+41),  # me
            None                                   # nd
        ],
        "val_c": [
            (13 * 10/10 + 14 * 11/11) / (10+11) * (10+11), # al
            (15 * 20/20 + 16 * 21/21) / (20+21) * (20+21), # ca
            ( 0 * 40/40 + 19 * 41/41) / (41) * (40+41),    # me
            (17 * 30/30 ) / (30) * 30,                     # nd
        ],
    }
)
# fmt: on


@pytest.mark.parametrize(
    "rate_like, missing_fill_ave, expected",
    [
        (False, False, many_one_missing_zero_fill_count_like),
        (True, False, many_one_missing_zero_fill_rate_like),
        (True, True, many_one_missing_ave_fill_rate_like),
        (False, True, many_one_missing_ave_fill_count_like),
    ],
)
def test_many_one_missing_data(
    pg_hook_delphi, many_to_one_nan_dataset, county_state_crosswalk, mock_context, rate_like, missing_fill_ave, expected
):
    # Data columns must be a singleton if either rate_like or ave_filling
    if missing_fill_ave:
        with pytest.raises(AssertionError):
            geo = GeomapOperator(
                task_id="count_like_map",
                conn_id="postgres_default",
                rate_like=rate_like,
                missing_fill_ave=missing_fill_ave,
                source="test_schema",
                from_table_name="many_to_one_nan_dataset",
                to_table_name="all_output",
                from_code="county",
                to_code="state",
                data_col=["a", "b", "c"],
                group_by_cols=["time_value"],
                from_geo_col="geo_value",
                to_geo_col="some_geo_col",
                crosswalk_table_name="test_schema.county_state_crosswalk",
                crosswalk_version_id=20231229,
            )

    results = []
    for col in ["a", "b", "c"]:
        geo = GeomapOperator(
            task_id="count_like_map",
            conn_id="postgres_default",
            rate_like=rate_like,
            missing_fill_ave=missing_fill_ave,
            source="test_schema",
            from_table_name="many_to_one_nan_dataset",
            to_table_name=f"{col}_output",
            from_code="county",
            to_code="state",
            data_col=col,
            group_by_cols=["time_value"],
            from_geo_col="geo_value",
            to_geo_col="some_geo_col",
            crosswalk_table_name="test_schema.county_state_crosswalk",
            crosswalk_version_id=20231229,
        )
        run_geomap_operator(geo, mock_context)
        results.append(
            get_table_data_query(pg_hook_delphi,
                f"SELECT * FROM test_schema.{col}_output", "polars"
            )
        )
    joined_single_results = (
        results[0]
        .join(results[1], on=["time_value", "some_geo_col"], how="full", coalesce=True, suffix="_b")
        .join(results[2], on=["time_value", "some_geo_col"], how="full", coalesce=True, suffix="_c")
        .select("time_value", "some_geo_col", "val", "val_b", "val_c")
    )
    assert_frame_equal(
        expected.with_columns(
            val=pl.col("val").cast(pl.Float64), val_b=pl.col("val_b").cast(pl.Float64), val_c=pl.col("val_c").cast(pl.Float64)
        ),
        joined_single_results,
    )


#
# Simple many to many example


@pytest.fixture
def county_zip_crosswalk(pg_hook_delphi):
    """A minimal crosswalk with a few counties and zip pairs.

    The populations encode the county-zip pairings (e.g. the overlap between
    county 1 and zip 10 has population 11).
    """
    crosswalk = pl.DataFrame(
        {
            "version_id": [20231229] * 7,
            "county": ["1", "2", "2", "2", "3", "3", "4"],
            "zip": ["10", "10", "20", "30", "20", "30", "40"],
            "population": [11, 12, 22, 32, 23, 33, 44],
        },
        strict=False,
    )
    crosswalk_schema = {"version_id": "int4", "county": "varchar(4)", "zip": "varchar(2)", "population": "int8"}
    pg_hook_delphi.write_polars_df_to_postgres(
        crosswalk,
        "test_schema.county_zip_crosswalk",
        crosswalk_schema,
        mode="create",
    )
    yield crosswalk
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.county_zip_crosswalk")


@pytest.fixture
def many_to_many_nan_dataset(pg_hook_delphi):
    """Many to many with missing data."""
    # fmt: off
    df = pl.DataFrame(
        {
            "time_value": date(2025, 1, 3),
            "geo_value": ["1",    "2",  "3",  "4"],
            "a":        [None,      2,    3,    4],
            "b":        [ 1.0, np.nan,    3, None],
            "c":        [   1,      2, None,    4],
        },
        strict=False
    )
    # fmt: on
    df_schema = {"time_value": "date", "geo_value": "varchar(4)", "a": "int8", "b": "float8", "c": "int8"}
    pg_hook_delphi.write_polars_df_to_postgres(
        df,
        f"test_schema.many_to_many_nan_dataset",
        df_schema,
        mode="create",
    )
    yield df
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.many_to_many_nan_dataset")


# fmt: off
# we expect the result to just add the data, since each county/from_code is
# going to exactly one state/to_code
many_many_missing_zero_fill_count_like = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        "some_geo_col": ["10", "20", "30", "40"],
        "val":[
            0 * 11/11 + 2*12/(12+22+32), # 10
            2*22/(12+22+32) + 3 * 23/(23+33), # 20
            2*32/(12+22+32) + 3*33/(23+33),# 30
            4 * 44/44, # 40
        ],
        "val_b":[
            1 * 11/11 + 0*12/(12+22+32), # 10
            0 *22/(12+22+32) + 3 * 23/(23+33), # 20
            0*32/(12+22+32) + 3*33/(23+33),# 30
            None,
        ],
        "val_c":[
            1 * 11/11 + 2*12/(12+22+32), # 10
            2 *22/(12+22+32) + 0 * 23/(23+33), # 20
            2*32/(12+22+32) + 0*33/(23+33),# 30
            4 * 44/44, # 40
        ],
    }
)
# many to many is maybe clearer that we
# 1. divide by a county's population (to get a rate)
# 2. multiply by the weight (which is the population intersection divided by the
#    relevant state population)
# 3. multiply by the state's total population (to get back to a count)
# putting 1 and 2 together, we actually just divide by the relevant state
# population, and then multiplying by the total population
many_many_missing_ave_fill_count_like = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        "some_geo_col": ["10", "20", "30", "40"],
        "val": [
            (0/11 * 11 + 2/(12+22+32) * 12) / (12) * (11 + 12),        # 10
            (2/(12+22+32) * 22 + 3/(23+33) * 23) / (22+23) * (22+23),  # 20
            (2/(12+22+32) * 32 + 3/(23+33) * 33) / (32+33) * (32+33),  # 30
            4 * 44/44,                                                 # 40
        ],
        "val_b":[
            (1/11 * 11 + 0/(12+22+32) * 12) / (11) * (11+12),       # 10
            (0/(12+22+32) * 22 + 3/(23+33) * 23) / (23) * (22+23),  # 20
            (0/(12+22+32) * 32 + 3/(23+33) * 33) / (33) * (32+33),  # 30
            None,                                                   # 40
        ],
        "val_c":[
            (1/11 * 11 + 2/(12+22+32) * 12) / (11+12) * (11 + 12),     # 10
            (2/(12+22+32) * 22 + 0/(23+33) * 23) / (22) * (22+23),     # 20
            (2/(12+22+32) * 32 + 0/(23+33) * 33) / (32) * (32+33),     # 30
            4 * 44/44,                                                 # 40
        ],
    }
)
many_many_missing_ave_fill_rate_like = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        "some_geo_col": ["10", "20", "30", "40"],
        "val":[
            (0 * 11 + 2*12)/12,       # 10
            (2*22 + 3 * 23)/(22+23),  # 20
            (2*32 + 3*33)/(32+33),    # 30
            4 * 44/44,                # 40
        ],
        "val_b":[
            (1 * 11 + 0*12)/(11),  # 10
            (0*22 + 3 * 23)/(23),  # 20
            (0*32 + 3*33)/(33),    # 30
            None,                  # 40
        ],
        "val_c":[
            (1 * 11 + 2*12)/(11+12), # 10
            (2 *22 + 0 * 23) /(22), # 20
            (2*32 + 0*33)/(32),# 30
            4 * 44/44, # 40
        ],
    }
)
many_many_missing_zero_fill_rate_like = pl.DataFrame(
    {
        "time_value": date(2025, 1, 3),
        "some_geo_col": ["10", "20", "30", "40"],
        "val":[
            (0 * 11 + 2*12)/(11+12),  # 10
            (2*22 + 3 * 23)/(22+23),  # 20
            (2*32 + 3*33)/(32+33),    # 30
            4 * 44/44,                # 40
        ],
        "val_b":[
            (1 * 11 + 0*12)/(11+12),  # 10
            (0*22 + 3 * 23)/(22+23),  # 20
            (0*32 + 3*33)/(32+33),    # 30
            None,                     # 40
        ],
        "val_c":[
            (1*11 + 2*12)/(11+12),  # 10
            (2*22 + 0*23) /(22+23), # 20
            (2*32 + 0*33)/(32+33),  # 30
            4 * 44/44,              # 40
        ],
    }
)
# fmt: on


@pytest.mark.parametrize(
    "rate_like, missing_fill_ave, expected",
    [
        (False, False, many_many_missing_zero_fill_count_like),
        (False, True, many_many_missing_ave_fill_count_like),
        (True, False, many_many_missing_zero_fill_rate_like),
        (True, True, many_many_missing_ave_fill_rate_like),
    ],
)
def test_many_many_missing_data(
    pg_hook_delphi, many_to_many_nan_dataset, county_zip_crosswalk, mock_context, rate_like, missing_fill_ave, expected
):
    """Test mapping many to many dataset with missing values.

    Functionally the same as the many to one case as far as the code executed,
    but parameterizing fixtures is a pain. The table names are different, as are
    the columns.
    """
    # if we're average filling, we can't do all at the same time, since the
    # missingness might be different between different data columns.
    if missing_fill_ave:
        with pytest.raises(AssertionError):
            geo = GeomapOperator(
                task_id="count_like_map",
                conn_id="postgres_default",
                rate_like=rate_like,
                missing_fill_ave=missing_fill_ave,
                source="test_schema",
                from_table_name="many_to_many_nan_dataset",
                to_table_name="all_output",
                from_code="county",
                to_code="zip",
                data_col=["a", "b", "c"],
                group_by_cols=["time_value"],
                from_geo_col="geo_value",
                to_geo_col="some_geo_col",
                crosswalk_table_name="test_schema.county_zip_crosswalk",
                crosswalk_version_id=20231229,
            )

    results = []
    for col in ["a", "b", "c"]:
        geo = GeomapOperator(
            task_id="count_like_map",
            conn_id="postgres_default",
            rate_like=rate_like,
            missing_fill_ave=missing_fill_ave,
            source="test_schema",
            from_table_name="many_to_many_nan_dataset",
            to_table_name=f"{col}_output",
            from_code="county",
            to_code="zip",
            data_col=col,
            group_by_cols=["time_value"],
            from_geo_col="geo_value",
            to_geo_col="some_geo_col",
            crosswalk_table_name="test_schema.county_zip_crosswalk",
            crosswalk_version_id=20231229,
        )
        run_geomap_operator(geo, mock_context)
        results.append(
            get_table_data_query(pg_hook_delphi,
                f"SELECT * FROM test_schema.{col}_output", "polars"
            )
        )
    joined_single_results = (
        results[0]
        .join(results[1], on=["time_value", "some_geo_col"], how="full", coalesce=True, suffix="_b")
        .join(results[2], on=["time_value", "some_geo_col"], how="full", coalesce=True, suffix="_c")
        .select("time_value", "some_geo_col", "val", "val_b", "val_c")
    )
    assert_frame_equal(
        expected.with_columns(
            val=pl.col("val").cast(pl.Float64), val_b=pl.col("val_b").cast(pl.Float64), val_c=pl.col("val_c").cast(pl.Float64)
        ),
        joined_single_results,
    )
