"""Worked examples of how the average-fill denominator handles missing geos.

These tests exist to *explain*, not just to guard. They use the smallest crosswalk
that still shows the interesting behaviour (one state, two counties) and assert
hand-computed numbers so you can follow the arithmetic line by line.

The concept
-----------
When we map a fine geo (county) up to a coarse geo (state), a source county can
be *missing* for some (time, geo) — it just isn't reported. We have two policies:

- zero-fill: pretend the missing county reported 0. The denominator is always the
  *full* target population, so a missing county drags the result toward zero.
- average-fill ("ave-fill"): pretend the missing county looked like the average of
  the counties that *did* report. We do this by shrinking the denominator to the
  population of the *present* counties only, so the present counties speak for the
  whole state.

So the ave-fill denominator is "whatever population is available for this group".

Why this used to be awkward, and why it's clean now
---------------------------------------------------
That denominator is per (group cols, target geo): the set of present source geos
can differ at every time step. The old SQL computed it in a separate CTE that
first enumerated the present (time, geo) keys (the "null pattern") and then joined
that aggregate back onto the main query on those same keys. That self-join on
correlated keys is what Postgres mis-estimated into a nested-loop table scan.

The denominator's grouping is *identical* to the main query's GROUP BY, so it is
just a sibling aggregate: ``SUM(crosswalk.pop)`` over the rows that survive the
val-present WHERE filter. "What's available" falls out of the same aggregation
that produces the numerator — no separate null-pattern table, no self-join. The
tests below pin the behaviour that makes that rewrite valid.
"""

from datetime import date

import polars as pl
import pytest
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.delphi_geomap.crosswalk_loading import build_crosswalk_aggregates
from polars.testing import assert_frame_equal
from tests.conftest import get_table_data_query


@pytest.fixture(autouse=True)
def clean_output_tables(pg_hook_delphi):
    yield
    for table in ["ave_out", "zero_out"]:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{table}")


@pytest.fixture
def mini_crosswalk(pg_hook_delphi):
    """One state ``st`` made of two counties with round, distinct populations.

    Each county sits entirely inside the state, so the county->state intersection
    population equals the county's own population, and the state population is the
    sum: 100 + 300 = 400. Keeping these numbers small and distinct makes the
    weighting visible in the asserted results.
    """
    crosswalk = pl.DataFrame(
        {
            "county": ["c1", "c2"],
            "state": ["st", "st"],
            "population": [100, 300],
        },
        strict=False,
    )
    crosswalk_schema = {"county": "text", "state": "text", "population": "int8"}
    pg_hook_delphi.write_polars_df_to_postgres(
        crosswalk, "test_schema.mini_crosswalk", crosswalk_schema, mode="create"
    )
    build_crosswalk_aggregates(pg_hook_delphi, "test_schema.mini_crosswalk", ["county", "state"])
    yield crosswalk
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.mini_crosswalk")
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.mini_crosswalk_pairs")
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.mini_crosswalk_geo_pop")


@pytest.fixture
def mini_dataset(pg_hook_delphi):
    """Two time steps: one with both counties present, one with c2 missing.

    The only difference between the two days is that c2 stops reporting on day 2
    (NULL value), so day 2 is where every fill policy diverges. A NaN would behave
    identically to NULL here -- both are dropped by the val-present filter.
    """
    # fmt: off
    df = pl.DataFrame(
        {
            "time_value": [date(2025, 1, 1), date(2025, 1, 1), date(2025, 1, 2), date(2025, 1, 2)],
            "geo_value":  [          "c1",            "c2",            "c1",            "c2"],
            "val":        [          10.0,            20.0,            10.0,            None],  # c2 missing on day 2
        },
        strict=False,
    )
    # fmt: on
    df_schema = {"time_value": "date", "geo_value": "text", "val": "float8"}
    pg_hook_delphi.write_polars_df_to_postgres(df, "test_schema.mini_dataset", df_schema, mode="create")
    yield df
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.mini_dataset")


@pytest.fixture
def multi_crosswalk(pg_hook_delphi):
    """Two states, each made of two counties, with distinct populations per state.

    State ``sa`` = a1 (100) + a2 (300) = 400; state ``sb`` = b1 (200) + b2 (600) = 800.
    The per-state totals differ so that any denominator that leaked across target
    geos (summing the present population of *both* states into one group) would
    produce a visibly wrong number, not a coincidentally-correct one.
    """
    crosswalk = pl.DataFrame(
        {
            "county": ["a1", "a2", "b1", "b2"],
            "state": ["sa", "sa", "sb", "sb"],
            "population": [100, 300, 200, 600],
        },
        strict=False,
    )
    crosswalk_schema = {"county": "text", "state": "text", "population": "int8"}
    pg_hook_delphi.write_polars_df_to_postgres(
        crosswalk, "test_schema.multi_crosswalk", crosswalk_schema, mode="create"
    )
    build_crosswalk_aggregates(pg_hook_delphi, "test_schema.multi_crosswalk", ["county", "state"])
    yield crosswalk
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.multi_crosswalk")
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.multi_crosswalk_pairs")
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.multi_crosswalk_geo_pop")


@pytest.fixture
def multi_dataset(pg_hook_delphi):
    """One time step covering both states, with one county missing in ``sb`` only.

    On the single day, ``sa`` reports both counties while ``sb`` is missing b2. The
    two states therefore have different "present" patterns at the same time step,
    which is what pins the denominator as per-(group, target geo) rather than global.
    """
    # fmt: off
    df = pl.DataFrame(
        {
            "time_value": [date(2025, 1, 1)] * 4,
            "geo_value":  [          "a1",            "a2",            "b1",            "b2"],
            "val":        [          10.0,            20.0,            30.0,            None],  # b2 missing
        },
        strict=False,
    )
    # fmt: on
    df_schema = {"time_value": "date", "geo_value": "text", "val": "float8"}
    pg_hook_delphi.write_polars_df_to_postgres(df, "test_schema.multi_dataset", df_schema, mode="create")
    yield df
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.multi_dataset")


GEOMAP_KWARGS = {
    "source": "test_schema",
    "from_code": "county",
    "to_code": "state",
    "group_by_cols": ["time_value"],
    "from_geo_col": "geo_value",
    "to_geo_col": "geo_value",
}


def _run_to_df(
    pg_hook,
    context,
    *,
    rate_like,
    missing_fill_ave,
    out_table,
    from_table="mini_dataset",
    crosswalk_table="test_schema.mini_crosswalk",
):
    """Map a county->state dataset and return the result as a DataFrame."""
    run_geomap(
        pg_hook=pg_hook,
        context=context,
        rate_like=rate_like,
        missing_fill_ave=missing_fill_ave,
        from_table_name=from_table,
        to_table_name=out_table,
        data_col="val",
        crosswalk_table_name=crosswalk_table,
        **GEOMAP_KWARGS,
    )
    return get_table_data_query(pg_hook, f"SELECT * FROM test_schema.{out_table}", "polars")


def test_ave_fill_denominator_is_present_population_per_group(pg_hook_delphi, mini_crosswalk, mini_dataset, mock_context):
    """The ave-fill denominator is the population *present in that group*.

    Rate-like ave-fill = SUM(val * county_pop) / SUM(county_pop), summed over the
    counties present in each (time, state) group:

    - Day 1 (both present): denominator is the full state, 100 + 300 = 400.
          (10*100 + 20*300) / 400 = 17.5
    - Day 2 (c2 missing):   denominator shrinks to just c1's 100.
          (10*100) / 100 = 10.0

    The same state has two different denominators on the two days, decided purely
    by what reported -- which is exactly the per-group "null pattern" the old
    self-join had to reconstruct, now just an inline SUM(county_pop).
    """
    result = _run_to_df(pg_hook_delphi, mock_context, rate_like=True, missing_fill_ave=True, out_table="ave_out")

    expected = pl.DataFrame(
        {
            "time_value": [date(2025, 1, 1), date(2025, 1, 2)],
            "geo_value": ["st", "st"],
            "value": [
                (10 * 100 + 20 * 300) / (100 + 300),  # day 1: denominator = 400
                (10 * 100) / (100),                   # day 2: denominator = 100 (c2 dropped)
            ],
        }
    ).with_columns(value=pl.col("value").cast(pl.Float64))
    assert_frame_equal(result.select("time_value", "geo_value", "value"), expected)


def test_ave_vs_zero_fill_diverge_only_when_data_is_missing(pg_hook_delphi, mini_crosswalk, mini_dataset, mock_context):
    """Ave-fill and zero-fill agree when nothing is missing, differ when it is.

    Both policies compute SUM(val * county_pop) / denominator; they only disagree
    on the denominator when a county is missing:

    - Day 1 (both present): identical -- denominator is the full state either way.
          (10*100 + 20*300) / 400 = 17.5
    - Day 2 (c2 missing):
          ave-fill  -> divide by present pop only: (10*100) / 100  = 10.0
          zero-fill -> divide by full state pop:   (10*100) / 400  =  2.5

    Read day 2 as: ave-fill says "c1 represents the whole state, so the state rate
    is c1's rate (10)"; zero-fill says "the rest of the state reported nothing, so
    the state rate is pulled down toward 0 (2.5)".
    """
    ave = _run_to_df(pg_hook_delphi, mock_context, rate_like=True, missing_fill_ave=True, out_table="ave_out")
    zero = _run_to_df(pg_hook_delphi, mock_context, rate_like=True, missing_fill_ave=False, out_table="zero_out")

    expected_ave = pl.DataFrame(
        {
            "time_value": [date(2025, 1, 1), date(2025, 1, 2)],
            "geo_value": ["st", "st"],
            "value": [(10 * 100 + 20 * 300) / 400, (10 * 100) / 100],  # 17.5, 10.0
        }
    ).with_columns(value=pl.col("value").cast(pl.Float64))
    expected_zero = pl.DataFrame(
        {
            "time_value": [date(2025, 1, 1), date(2025, 1, 2)],
            "geo_value": ["st", "st"],
            "value": [(10 * 100 + 20 * 300) / 400, (10 * 100) / 400],  # 17.5, 2.5
        }
    ).with_columns(value=pl.col("value").cast(pl.Float64))

    assert_frame_equal(ave.select("time_value", "geo_value", "value"), expected_ave)
    assert_frame_equal(zero.select("time_value", "geo_value", "value"), expected_zero)


def test_ave_fill_denominator_is_independent_per_target_geo(pg_hook_delphi, multi_crosswalk, multi_dataset, mock_context):
    """Each target geo gets its own denominator; a miss in one state can't touch another.

    This is the invariant that makes the inline ``SUM(crosswalk.pop)`` rewrite safe:
    the denominator is grouped by (group cols, target geo), so two states sharing a
    time step are scored independently. On the single day:

    - ``sa`` (both counties present): full state pop, (10*100 + 20*300) / 400 = 17.5
    - ``sb`` (b2 missing):            present pop only, (30*200) / 200      = 30.0

    A denominator that collapsed across target geos would pool sa's present pop into
    sb's group (or vice versa) and corrupt both numbers, so the single-state tests
    above cannot catch that class of regression -- this one can.
    """
    ave = _run_to_df(
        pg_hook_delphi,
        mock_context,
        rate_like=True,
        missing_fill_ave=True,
        out_table="ave_out",
        from_table="multi_dataset",
        crosswalk_table="test_schema.multi_crosswalk",
    )

    expected = pl.DataFrame(
        {
            "time_value": [date(2025, 1, 1), date(2025, 1, 1)],
            "geo_value": ["sa", "sb"],
            "value": [
                (10 * 100 + 20 * 300) / (100 + 300),  # sa: full pop, both present
                (30 * 200) / (200),                   # sb: present pop only, b2 dropped
            ],
        }
    ).with_columns(value=pl.col("value").cast(pl.Float64))
    assert_frame_equal(
        ave.select("time_value", "geo_value", "value").sort("geo_value"),
        expected,
    )


def test_count_ave_fill_imputes_missing_geo_to_full_population(pg_hook_delphi, mini_crosswalk, mini_dataset, mock_context):
    """Count-like ave-fill rescales the present counts up to the full state pop.

    Count-like ave-fill = SUM(val) / SUM(present county_pop) * state_pop (the
    val/county_pop * county_pop terms collapse to val for a county that sits
    wholly inside the state):

    - Day 1 (both present): (10 + 20) / 400 * 400 = 30  -- just the sum of counts.
    - Day 2 (c2 missing):   (10)      / 100 * 400 = 40  -- c1's per-capita rate
      (10/100 = 0.1) projected onto the whole state (0.1 * 400).

    Compare with count zero-fill on day 2, which simply adds the present counts and
    treats the missing one as 0: 10 + 0 = 10. So for the same missing day the state
    count is 40 (ave-fill, imputed) vs 10 (zero-fill).
    """
    ave = _run_to_df(pg_hook_delphi, mock_context, rate_like=False, missing_fill_ave=True, out_table="ave_out")
    zero = _run_to_df(pg_hook_delphi, mock_context, rate_like=False, missing_fill_ave=False, out_table="zero_out")

    expected_ave = pl.DataFrame(
        {
            "time_value": [date(2025, 1, 1), date(2025, 1, 2)],
            "geo_value": ["st", "st"],
            "value": [
                (10 + 20) / (100 + 300) * 400,  # day 1: 30 (a roundabout sum)
                (10) / (100) * 400,             # day 2: 40 (c1 projected onto the state)
            ],
        }
    ).with_columns(value=pl.col("value").cast(pl.Float64))
    expected_zero = pl.DataFrame(
        {
            "time_value": [date(2025, 1, 1), date(2025, 1, 2)],
            "geo_value": ["st", "st"],
            "value": [10 + 20, 10 + 0],  # day 1: 30, day 2: 10 (missing counts as 0)
        }
    ).with_columns(value=pl.col("value").cast(pl.Float64))

    assert_frame_equal(ave.select("time_value", "geo_value", "value"), expected_ave)
    assert_frame_equal(zero.select("time_value", "geo_value", "value"), expected_zero)


@pytest.fixture
def wide_dataset(pg_hook_delphi):
    """Two value columns whose explicit NULLs fall on different counties.

    On the single day, column ``a`` is NULL for c2 and column ``b`` is NULL for c1.
    With one shared denominator each column would lose the other's row too.
    """
    # fmt: off
    df = pl.DataFrame(
        {
            "time_value": [date(2025, 1, 1)] * 2,
            "geo_value":  [          "c1",  "c2"],
            "a":          [          10.0,  None],
            "b":          [          None,  40.0],
        },
        strict=False,
    )
    # fmt: on
    schema = {"time_value": "date", "geo_value": "text", "a": "float8", "b": "float8"}
    pg_hook_delphi.write_polars_df_to_postgres(df, "test_schema.wide_dataset", schema, mode="create")
    yield df
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.wide_dataset")


def _run_wide(pg_hook, context, *, rate_like, explicit_null):
    run_geomap(
        pg_hook=pg_hook,
        context=context,
        rate_like=rate_like,
        missing_fill_ave=True,
        from_table_name="wide_dataset",
        to_table_name="ave_out",
        data_col=["a", "b"],
        data_col_to=["a", "b"],
        crosswalk_table_name="test_schema.mini_crosswalk",
        explicit_null=explicit_null,
        **GEOMAP_KWARGS,
    )
    return get_table_data_query(pg_hook, "SELECT * FROM test_schema.ave_out", "polars")


def test_each_column_has_its_own_denominator(pg_hook_delphi, mini_crosswalk, wide_dataset, mock_context):
    """With the default explicit_null='ave', each column averages over its own present counties.

    Rate-like: a is present only for c1 (pop 100) so a = 10; b only for c2 (pop 300)
    so b = 40. A shared denominator would have dropped both rows and returned nothing.
    """
    result = _run_wide(pg_hook_delphi, mock_context, rate_like=True, explicit_null="ave")
    assert result["a"].to_list() == [10.0]
    assert result["b"].to_list() == [40.0]


def test_count_like_each_column_scales_its_own_present_population(
    pg_hook_delphi, mini_crosswalk, wide_dataset, mock_context
):
    """Count-like: per column, rate = count/pop over present counties, scaled to the state's 400.

    a: 10 / 100 * 100 / 100 * 400 = 40.   b: 40 / 300 * 300 / 300 * 400 = 53.33.
    """
    result = _run_wide(pg_hook_delphi, mock_context, rate_like=False, explicit_null="ave")
    assert result["a"].to_list() == pytest.approx([40.0])
    assert result["b"].to_list() == pytest.approx([40.0 / 300 * 400])


def test_explicit_null_zero_keeps_the_geo_in_the_denominator(pg_hook_delphi, mini_crosswalk, wide_dataset, mock_context):
    """explicit_null='zero' on one column turns its NULL into a real zero; the other column stays 'ave'.

    a (zero): c2's NULL counts as 0, so a = (10*100 + 0*300) / 400 = 2.5.
    b (ave):  c1's NULL is dropped, so b = 40.
    """
    result = _run_wide(pg_hook_delphi, mock_context, rate_like=True, explicit_null={"a": "zero"})
    assert result["a"].to_list() == [2.5]
    assert result["b"].to_list() == [40.0]
