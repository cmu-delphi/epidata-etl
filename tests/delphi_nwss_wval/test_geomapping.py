"""Real-postgres worked example of the nwss_wval sewershed -> msa -> state -> nation chain.

The crosswalk has four counties in two states and three msas:

    county  msa  hsa_nci  state  pop
    c1      m1   h1       sa     100
    c2      m1   -        sb     300    m1 crosses the sa/sb line; c2 has no hsa_nci
    c3      m2   h1       sa     600
    c4      m3   h2       sb    1000    no sewersheds

The sewersheds, with population_served in the latest week:

    site  counties  state  pop  value
    s1    c1, c2    sa     400  10      pop splits 100 to c1 and 300 to c2
    s2    c3        sa     100   2
    s3    c3        sa     300   6
    g1    -         gu      50   7      territory, not in the crosswalk
    j1    11000     sa     500 100      junk FIPS, so it is unmapped

Hand-computed results:

    msa m1 = 10
    msa m2 = (2*100 + 6*300) / 400 = 5
    hsa_nci h1 = (10*100 + 2*100 + 6*300) / 500 = 6; the c2 share of s1 goes to no hsa_nci
    state sa = (10*100 [m1_sa] + 5*600 [m2_sa]) / 700 = 40/7
    state sb = 10, from m1_sb only; m3_sb has no data and is average-filled
    state gu = 7
    nation = (40/7 * 700 + 10 * 1300) / 2000 = 8.5; gu is not in the state -> nation pairs
"""

from datetime import date

import polars as pl
import pytest

import dags.common.core.constants as GLOBAL_CONST
from dags.delphi_geomap.crosswalk_loading import build_crosswalk_aggregates
from dags.delphi_nwss_wval.utils import constants as CONST
from dags.delphi_nwss_wval.utils import nwss_wval_tasks
from tests.conftest import CONSTS, create_postgres_table, get_table_data, run_sql_file

WEEK = date(2026, 10, 10)
SIGNAL = "covid_wval"
TABLES = {
    "raw": "wval_raw_test",
    "long": "wval_long_test",
    "sewershed_crosswalk": "wval_sewershed_crosswalk_test",
    "piece": "wval_msa_state_test",
    "staging": "wval_geomap_staging_test",
    "population": "sewershed_population_test",
}


@pytest.fixture(autouse=True)
def _schema(monkeypatch, mocker, pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    monkeypatch.setattr(CONST, "PIPELINE_ID", "test_schema")
    monkeypatch.setattr(CONST, "NWSS_SEWERSHED_CROSSWALK", "test_schema.nwss_sewershed_test")
    monkeypatch.setattr(CONST, "STATE_ROLLUP_GEOS", ["nation"])
    monkeypatch.setattr(GLOBAL_CONST, "SEWERSHED_POPULATION_TABLE", f"test_schema.{TABLES['population']}")
    mocker.patch.object(nwss_wval_tasks, "PostgresHookDelphi", return_value=pg_hook_delphi)
    yield
    for table in [
        *TABLES.values(),
        f"{TABLES['sewershed_crosswalk']}_pairs",
        "nwss_sewershed_test",
        "mini_wval_crosswalk",
        "mini_wval_crosswalk_pairs",
        "mini_wval_crosswalk_geo_pop",
    ]:
        pg_hook_delphi.run(f"DROP TABLE IF EXISTS test_schema.{table}")


@pytest.fixture
def mini_crosswalk(pg_hook_delphi):
    crosswalk = pl.DataFrame(
        {
            "county": ["c1", "c2", "c3", "c4"],
            "msa": ["m1", "m1", "m2", "m3"],
            "hsa_nci": ["h1", None, "h1", "h2"],
            "state": ["sa", "sb", "sa", "sb"],
            "nation": ["us"] * 4,
            "population": [100, 300, 600, 1000],
        }
    )
    pg_hook_delphi.write_polars_df_to_postgres(
        crosswalk,
        "test_schema.mini_wval_crosswalk",
        {"county": "text", "msa": "text", "hsa_nci": "text", "state": "text", "nation": "text", "population": "int8"},
        mode="create",
    )
    build_crosswalk_aggregates(pg_hook_delphi, "test_schema.mini_wval_crosswalk", ["county", "msa", "hsa_nci", "state", "nation"])
    return "test_schema.mini_wval_crosswalk"


@pytest.fixture
def wval_data(pg_hook_delphi):
    create_postgres_table(
        pg_hook_delphi,
        {"geo_value": "TEXT", "other_geo_type": "TEXT", "other_val": "TEXT"},
        "test_schema.nwss_sewershed_test",
    )
    pg_hook_delphi.insert_rows(
        "test_schema.nwss_sewershed_test",
        [
            ("s1", "county", "c1"),
            ("s1", "county", "c2"),
            ("s1", "state", "sa"),
            ("s2", "county", "c3"),
            ("s2", "state", "sa"),
            ("s3", "county", "c3"),
            ("s3", "state", "sa"),
            ("g1", "state", "gu"),
            ("j1", "county", "11000"),
            ("j1", "state", "sa"),
        ],
        target_fields=["geo_value", "other_geo_type", "other_val"],
    )

    raw_columns = ["site", "week_end", "population_served"]
    create_postgres_table(pg_hook_delphi, dict.fromkeys(raw_columns, "TEXT"), f"test_schema.{TABLES['raw']}")
    pg_hook_delphi.insert_rows(
        f"test_schema.{TABLES['raw']}",
        [
            # An older week with a different population_served must not be the weight.
            ("ID:s1", "2026-10-03", "999"),
            ("ID:s1", str(WEEK), "400"),
            ("ID:s2", str(WEEK), "100"),
            ("ID:s3", str(WEEK), "300"),
            ("ID:g1", str(WEEK), "50"),
            ("ID:j1", str(WEEK), "500"),
        ],
        target_fields=raw_columns,
    )
    # Same params as the upsert_sewershed_population task in nwss_wval_pipeline.
    run_sql_file(
        pg_hook_delphi,
        CONSTS.SQL_ROOT / "common" / "sewershed" / "upsert_sewershed_population.sql",
        {
            "params": {
                "table_name": GLOBAL_CONST.SEWERSHED_POPULATION_TABLE,
                "from_table": f"test_schema.{TABLES['raw']}",
                "site_expr": f"REGEXP_REPLACE(site, '^{CONST.SITE_ID_PREFIX}', '')",
                "date_expr": "week_end",
                "pop_expr": "population_served",
                "source": "nwss_wval",
            }
        },
    )

    create_postgres_table(pg_hook_delphi, CONST.LONG_TABLE_COLUMNS, f"test_schema.{TABLES['long']}")
    pg_hook_delphi.insert_rows(
        f"test_schema.{TABLES['long']}",
        [
            (SIGNAL, "sewershed", site, "source", WEEK, value, None)
            for site, value in [("s1", 10.0), ("s2", 2.0), ("s3", 6.0), ("g1", 7.0), ("j1", 100.0)]
        ],
        target_fields=list(CONST.LONG_TABLE_COLUMNS),
    )


def _run_geomapping(crosswalk_table_name, context):
    nwss_wval_tasks.nwss_wval_geomapping.function(
        long_table_name=TABLES["long"],
        sewershed_crosswalk_name=TABLES["sewershed_crosswalk"],
        piece_table_name=TABLES["piece"],
        staging_table_name=TABLES["staging"],
        crosswalk_table_name=crosswalk_table_name,
        **context,
    )


def _aggregates(pg_hook):
    out = get_table_data(pg_hook, f"test_schema.{TABLES['long']}", "polars").filter(pl.col("geo_type") != "sewershed")
    return {(row["geo_type"], row["geo_value"]): row["value"] for row in out.iter_rows(named=True)}


def test_chain_matches_hand_computed_values(pg_hook_delphi, mini_crosswalk, wval_data, mock_context):
    _run_geomapping(mini_crosswalk, mock_context)

    assert _aggregates(pg_hook_delphi) == {
        ("msa", "m1"): pytest.approx(10.0),
        ("msa", "m2"): pytest.approx(5.0),
        ("hsa_nci", "h1"): pytest.approx(6.0),
        ("state", "sa"): pytest.approx(40 / 7),
        ("state", "sb"): pytest.approx(10.0),
        ("state", "gu"): pytest.approx(7.0),
        ("nation", "us"): pytest.approx(8.5),
    }


def test_aggregate_rows_are_average_filled(pg_hook_delphi, mini_crosswalk, wval_data, mock_context):
    _run_geomapping(mini_crosswalk, mock_context)

    out = get_table_data(pg_hook_delphi, f"test_schema.{TABLES['long']}", "polars").filter(
        pl.col("geo_type") != "sewershed"
    )
    assert set(out["fill_method"]) == {"ave"}
    assert set(out["signal"]) == {SIGNAL}
    assert out["wval_category"].is_null().all()


def test_coverage_validation_names_unmapped_sewershed(pg_hook_delphi, mini_crosswalk, wval_data, mock_context):
    _run_geomapping(mini_crosswalk, mock_context)

    with pytest.raises(Exception, match=r"\['j1'\]"):
        nwss_wval_tasks.validate_sewershed_coverage.function(
            long_table_name=TABLES["long"],
            sewershed_crosswalk_name=TABLES["sewershed_crosswalk"],
            **mock_context,
        )
