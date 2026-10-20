"""Real-postgres worked example of the nwss_wval aggregates.

Census crosswalk, five counties in two states:

    county  name      msa  hsa_nci  state  pop
    c1      Alpha SA  m1   h1       sa     100
    c2      Beta SB   m1   -        sb     300    m1 crosses the sa/sb line; c2 has no hsa_nci
    c3      Gamma SA  m2   h1       sa     600
    c4      Delta SB  m3   h2       sb    1000    no sewersheds
    c5      Gamma SB  m3   h2       sb      50    same name as c3 in another state

delphi_nwss sewershed crosswalk (FIPS) and WVAL counties_served (names):

    site  nwss counties  home  counties_served  kept counties
    s1    c1, c2         sa    Alpha, Beta      c1, c2 (shares 0.25, 0.75)
    s2    c3             sa    Gamma            c3
    s3    c3, c4         sa    Gamma            c3 (WVAL does not list Delta)
    g1    -              gu    Guam             none: state-only piece (gu has no counties)
    j1    11000          sa    Nowhere          none: state-only piece, and reported
    n1    -              sa    NULL             none: state-only piece, not reported

WVAL rows (population_served, value):

    week  signal      s1       s2      s3      g1     j1      n1
    W1    covid_wval  400, 10  100, 2  300, 6  50, 7  500, 3  200, 4
    W2    covid_wval  400, 10  300, 2  300, 6  50, 7  500, 3  200, 4
    W1    flu_wval    -        100, 4  900, 8  -      -       -

State-only pieces weigh the summed largest population_served of their sites:
state_only_sa = 500 + 200 = 700, state_only_gu = 50. They have no msa or hsa_nci.

Pop-weighted, W1 covid:
    msa m1 = 10, msa m2 = (2*100 + 6*300) / 400 = 5
    hsa_nci h1 = (10*100 + 2*100 + 6*300) / 500 = 6; the c2 share of s1 has no hsa_nci
    state_only_sa piece = (3*500 + 4*200) / 700 = 2300/700
    state sa = (10*100 [m1_sa] + 5*600 [m2_sa] + 2300 [state_only_sa]) / 1400 = 4.5
    state sb = 10, from m1_sb only; m3_sb has no data and is average-filled
    state gu = 7
    nation = (4.5 * 700 + 10 * 1350) / 2050 = 16650/2050; gu is not in the state -> nation pairs
Pop-weighted, W2 covid: s2 now weighs 300.
    msa m2 = (2*300 + 6*300) / 600 = 4, state sa = (10*100 + 4*600 + 2300) / 1400 = 57/14
Pop-weighted, W1 flu: the flu populations apply, not the covid ones.
    msa m2 = (4*100 + 8*900) / 1000 = 7.6 (the covid weights would give 7)

Median, W1 covid. Sites by state: sa = s1, s2, s3, j1, n1 (home state); sb = s1 (c2); gu = g1.
    state sa = median(10, 2, 6, 3, 4) = 4, state sb = 10, state gu = 7
    nation = median(4, 10, 7) = 7
"""

from datetime import date

import polars as pl
import pytest

from dags.delphi_geomap.crosswalk_loading import build_crosswalk_aggregates
from dags.delphi_nwss_wval.utils import constants as CONST
from dags.delphi_nwss_wval.utils import nwss_wval_tasks
from tests.conftest import create_postgres_table, get_table_data

W1, W2 = date(2026, 10, 3), date(2026, 10, 10)
TABLES = {
    "long": "wval_long_test",
    "aux": "wval_aux_test",
    "sewershed_crosswalk": "wval_sewershed_crosswalk_test",
    "caps": "wval_caps_test",
    "clipped": "wval_clipped_test",
    "piece": "wval_msa_state_test",
    "staging": "wval_geomap_staging_test",
}
PW = CONST.POP_WEIGHTED_SUFFIX
MEDIAN = CONST.MEDIAN_SUFFIX

# site: (counties_served, state_territory, {(week, signal): (population_served, value)})
SITES = {
    "s1": ("Alpha, Beta", "Alabama", {(W1, "covid_wval"): (400, 10.0), (W2, "covid_wval"): (400, 10.0)}),
    "s2": (
        "Gamma",
        "Alabama",
        {(W1, "covid_wval"): (100, 2.0), (W2, "covid_wval"): (300, 2.0), (W1, "flu_wval"): (100, 4.0)},
    ),
    "s3": (
        "Gamma",
        "Alabama",
        {(W1, "covid_wval"): (300, 6.0), (W2, "covid_wval"): (300, 6.0), (W1, "flu_wval"): (900, 8.0)},
    ),
    "g1": ("Guam", "Guam", {(W1, "covid_wval"): (50, 7.0), (W2, "covid_wval"): (50, 7.0)}),
    "j1": ("Nowhere", "Alabama", {(W1, "covid_wval"): (500, 3.0), (W2, "covid_wval"): (500, 3.0)}),
    "n1": (None, "Alabama", {(W1, "covid_wval"): (200, 4.0), (W2, "covid_wval"): (200, 4.0)}),
}


@pytest.fixture(autouse=True)
def _schema(monkeypatch, mocker, pg_hook_delphi):
    pg_hook_delphi.log_sql = False
    monkeypatch.setattr(CONST, "PIPELINE_ID", "test_schema")
    monkeypatch.setattr(CONST, "NWSS_SEWERSHED_CROSSWALK", "test_schema.nwss_sewershed_test")
    monkeypatch.setattr(CONST, "STATE_ROLLUP_GEOS", ["nation"])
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
            "county": ["c1", "c2", "c3", "c4", "c5"],
            "county_name": ["Alpha SA", "Beta SB", "Gamma SA", "Delta SB", "Gamma SB"],
            "msa": ["m1", "m1", "m2", "m3", "m3"],
            "hsa_nci": ["h1", None, "h1", "h2", "h2"],
            "state": ["sa", "sb", "sa", "sb", "sb"],
            "nation": ["us"] * 5,
            "population": [100, 300, 600, 1000, 50],
        }
    )
    geo_cols = ["county", "county_name", "msa", "hsa_nci", "state", "nation"]
    pg_hook_delphi.write_polars_df_to_postgres(
        crosswalk,
        "test_schema.mini_wval_crosswalk",
        dict.fromkeys(geo_cols, "text") | {"population": "int8"},
        mode="create",
    )
    build_crosswalk_aggregates(pg_hook_delphi, "test_schema.mini_wval_crosswalk", geo_cols)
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
            ("s3", "county", "c4"),
            ("s3", "state", "sa"),
            ("g1", "state", "gu"),
            ("j1", "county", "11000"),
            ("j1", "state", "sa"),
            ("n1", "state", "sa"),
        ],
        target_fields=["geo_value", "other_geo_type", "other_val"],
    )

    create_postgres_table(pg_hook_delphi, CONST.AUX_DATA_COLUMNS, f"test_schema.{TABLES['aux']}")
    create_postgres_table(pg_hook_delphi, CONST.LONG_TABLE_COLUMNS, f"test_schema.{TABLES['long']}")
    for site, (counties_served, state_territory, rows) in SITES.items():
        pg_hook_delphi.insert_rows(
            f"test_schema.{TABLES['aux']}",
            [
                (signal, site, week, state_territory, counties_served, population, "State_Territory", W1, None)
                for (week, signal), (population, _) in rows.items()
            ],
            target_fields=list(CONST.AUX_DATA_COLUMNS),
        )
        pg_hook_delphi.insert_rows(
            f"test_schema.{TABLES['long']}",
            [
                (signal, "sewershed", site, "source", week, value)
                for (week, signal), (_, value) in rows.items()
            ],
            target_fields=list(CONST.LONG_TABLE_COLUMNS),
        )


@pytest.fixture
def geomapped(pg_hook_delphi, mini_crosswalk, wval_data, mock_context):
    nwss_wval_tasks.nwss_wval_geomapping.function(
        long_table_name=TABLES["long"],
        aux_table_name=TABLES["aux"],
        sewershed_crosswalk_name=TABLES["sewershed_crosswalk"],
        caps_table_name=TABLES["caps"],
        clipped_table_name=TABLES["clipped"],
        piece_table_name=TABLES["piece"],
        staging_table_name=TABLES["staging"],
        crosswalk_table_name=mini_crosswalk,
        **mock_context,
    )


def _aggregates(pg_hook) -> pl.DataFrame:
    return get_table_data(pg_hook, f"test_schema.{TABLES['long']}", "polars").filter(
        pl.col("geo_type") != "sewershed"
    )


def _values(pg_hook, week, signal):
    rows = _aggregates(pg_hook).filter((pl.col("time_value") == week) & (pl.col("signal") == signal))
    return {(row["geo_type"], row["geo_value"]): row["value"] for row in rows.iter_rows(named=True)}


@pytest.mark.usefixtures("geomapped")
def test_pop_weighted_week_one(pg_hook_delphi):
    assert _values(pg_hook_delphi, W1, f"covid_wval{PW}") == {
        ("msa", "m1"): pytest.approx(10.0),
        ("msa", "m2"): pytest.approx(5.0),
        ("hsa_nci", "h1"): pytest.approx(6.0),
        ("state", "sa"): pytest.approx(4.5),
        ("state", "sb"): pytest.approx(10.0),
        ("state", "gu"): pytest.approx(7.0),
        ("nation", "us"): pytest.approx(16650 / 2050),
    }


@pytest.mark.usefixtures("geomapped")
def test_pop_weighted_uses_each_weeks_population(pg_hook_delphi):
    values = _values(pg_hook_delphi, W2, f"covid_wval{PW}")
    assert values[("msa", "m2")] == pytest.approx(4.0)
    assert values[("state", "sa")] == pytest.approx(57 / 14)


@pytest.mark.usefixtures("geomapped")
def test_pop_weighted_uses_each_signals_population(pg_hook_delphi):
    assert _values(pg_hook_delphi, W1, f"flu_wval{PW}")[("msa", "m2")] == pytest.approx(7.6)


@pytest.mark.usefixtures("geomapped")
def test_median_counts_cross_state_sites_in_each_state(pg_hook_delphi):
    assert _values(pg_hook_delphi, W1, f"covid_wval{MEDIAN}") == {
        ("state", "sa"): pytest.approx(4.0),
        ("state", "sb"): pytest.approx(10.0),
        ("state", "gu"): pytest.approx(7.0),
        ("nation", "us"): pytest.approx(7.0),
    }


@pytest.mark.usefixtures("geomapped")
def test_fill_methods(pg_hook_delphi):
    out = _aggregates(pg_hook_delphi)
    fill_by_method = dict(
        out.select(pl.col("signal").str.replace("^[a-z]+_wval", ""), "fill_method").unique().iter_rows()
    )
    assert fill_by_method == {PW: "ave", MEDIAN: CONST.MEDIAN_FILL_METHOD}


@pytest.mark.usefixtures("geomapped")
def test_counties_that_wval_does_not_name_are_dropped(pg_hook_delphi):
    pairs = get_table_data(pg_hook_delphi, f"test_schema.{TABLES['sewershed_crosswalk']}_pairs", "polars")
    s3_targets = set(pairs.filter((pl.col("from_val") == "s3") & (pl.col("to_type") != "state"))["to_val"])
    # c4 (m3, h2, sb) is in the delphi_nwss crosswalk but not in counties_served.
    assert s3_targets == {"m2", "h1", "m2_sa"}


@pytest.mark.usefixtures("geomapped")
def test_coverage_validation_reports_only_unmatched_names_in_counted_states(mock_context):
    with pytest.raises(Exception, match=r"\['j1'\]"):
        nwss_wval_tasks.validate_sewershed_coverage.function(
            aux_table_name=TABLES["aux"],
            sewershed_crosswalk_name=TABLES["sewershed_crosswalk"],
            crosswalk_table_name="test_schema.mini_wval_crosswalk",
            **mock_context,
        )


@pytest.mark.usefixtures("geomapped")
def test_sites_without_counties_skip_msa_and_hsa_nci(pg_hook_delphi):
    pairs = get_table_data(pg_hook_delphi, f"test_schema.{TABLES['sewershed_crosswalk']}_pairs", "polars")
    targets = pairs.filter(pl.col("from_val").is_in(["j1", "n1", "g1"]) & (pl.col("to_type") != "state"))
    assert set(targets["to_val"]) == {f"{CONST.STATE_ONLY_PIECE_PREFIX}sa", f"{CONST.STATE_ONLY_PIECE_PREFIX}gu"}
    piece_weights = dict(
        pairs.filter(pl.col("from_type") == CONST.MSA_STATE_GEO)
        .filter(pl.col("from_val").str.starts_with(CONST.STATE_ONLY_PIECE_PREFIX))
        .select("from_val", "pop")
        .iter_rows()
    )
    assert piece_weights == {f"{CONST.STATE_ONLY_PIECE_PREFIX}sa": 700.0, f"{CONST.STATE_ONLY_PIECE_PREFIX}gu": 50.0}


def test_pop_weighted_uses_clipped_values_and_median_does_not(pg_hook_delphi, mini_crosswalk, wval_data, mock_context):
    # One covid value more than a year before W1 gives the 2026-10-01 period a cap: the
    # p99 of that single value, 8. W1 is in that period, so s1 (10) is clipped to 8.
    early_week = date(2025, 9, 27)
    pg_hook_delphi.insert_rows(
        f"test_schema.{TABLES['aux']}",
        [("covid_wval", "g1", early_week, "Guam", "Guam", 50, "State_Territory", W1, None)],
        target_fields=list(CONST.AUX_DATA_COLUMNS),
    )
    pg_hook_delphi.insert_rows(
        f"test_schema.{TABLES['long']}",
        [("covid_wval", "sewershed", "g1", "source", early_week, 8.0)],
        target_fields=list(CONST.LONG_TABLE_COLUMNS),
    )

    nwss_wval_tasks.nwss_wval_geomapping.function(
        long_table_name=TABLES["long"],
        aux_table_name=TABLES["aux"],
        sewershed_crosswalk_name=TABLES["sewershed_crosswalk"],
        caps_table_name=TABLES["caps"],
        clipped_table_name=TABLES["clipped"],
        piece_table_name=TABLES["piece"],
        staging_table_name=TABLES["staging"],
        crosswalk_table_name=mini_crosswalk,
        **mock_context,
    )

    pop_weighted = _values(pg_hook_delphi, W1, f"covid_wval{PW}")
    assert pop_weighted[("msa", "m1")] == pytest.approx(8.0)
    assert pop_weighted[("state", "sb")] == pytest.approx(8.0)
    assert _values(pg_hook_delphi, W1, f"covid_wval{MEDIAN}")[("state", "sb")] == pytest.approx(10.0)
    site_values = get_table_data(pg_hook_delphi, f"test_schema.{TABLES['long']}", "polars").filter(
        (pl.col("geo_type") == "sewershed") & (pl.col("geo_value") == "s1") & (pl.col("time_value") == W1)
    )
    assert site_values["value"].to_list() == [10.0]
