"""Unit tests for the GeoCorr -> crosswalk build step.

The three external lookups (GitHub state/HHS code tables, the SEER NCI HSA
spreadsheet) are injected as DataFrames so these tests stay hermetic.
"""

from __future__ import annotations

import gzip

import polars as pl

from dags.common.pipeline.utils.crosswalk_build import (
    LEGACY_TABLE_FILES,
    build_geocorr_crosswalk,
    build_legacy_crosswalk,
    build_vha_crosswalk,
    fetch_hhs_codes,
    fetch_state_codes,
    legacy_source_urls,
    load_fips_vha_facility,
)
from dags.common.pipeline.utils.crosswalk_schema import CROSSWALK_PARQUET_SCHEMA

# A two-row GeoCorr export: one metro Maricopa county row and one micro row.
# Both are kept -- Metro and Micro are both valid Core Based Statistical
# Areas. Columns mirror the GeoCorr selection used by the build.
GEOCORR_CSV = (
    "state,stab,county,zcta,cbsa20,cbsatype20,hsa19,hrr19,afact,"
    "CountyName,CBSAName20,ZIPName,HSAName,HRRName,pop20\n"
    "04,AZ,04013,85001,38060,Metro,777,778,1.0,"
    "Maricopa AZ,Phoenix,Phoenix ZIP,Phoenix HSA,Phoenix HRR,1000\n"
    "04,AZ,04012,85300,12345,Micro,779,780,1.0,"
    "La Paz AZ,Parker,Parker ZIP,Parker HSA,Parker HRR,500\n"
)

# A row outside any CBSA, using GeoCorr's own sentinels for that case.
GEOCORR_CSV_RURAL_ROW = (
    "04,AZ,04021,85501,99999, ,781,782,1.0,"
    "Gila AZ,[not in a CBSA],Globe ZIP,Globe HSA,Globe HRR,200\n"
)

CENSUS_CSV = (
    "state,census_region_num,census_region_name,census_division_num,census_division_name\n"
    "az,4,West,8,Mountain\n"
)

# Maricopa gets a region; La Paz is left out, so its state_region must come out NULL.
STATE_REGIONS_CSV = "county,state_region\n04013,Test Region\n"

STATE_CODES_DF = pl.DataFrame({"state_code": ["04"], "state_name": ["Arizona"]})
HHS_CODES_DF = pl.DataFrame({"state_code": ["04"], "hhs": ["9"]})
NCI_HSA_DF = pl.DataFrame({"county": ["04013"], "hsa_nci": ["555"], "hsa_nci_name": ["Maricopa HSA"]})


def _build() -> pl.DataFrame:
    return build_geocorr_crosswalk(
        geocorr_csv=GEOCORR_CSV.encode(),
        census_csv=CENSUS_CSV.encode(),
        state_codes_df=STATE_CODES_DF,
        hhs_codes_df=HHS_CODES_DF,
        nci_hsa_df=NCI_HSA_DF,
    )


def test_output_conforms_to_canonical_schema():
    df = _build()
    assert df.schema == pl.Schema(CROSSWALK_PARQUET_SCHEMA)
    # Census crosswalks carry no VHA facilities (empty "" -> NULL after normalize).
    assert df["vha_catchment"].null_count() == df.height


def test_gzipped_geocorr_builds_identically():
    # The DAG accepts geocorr_*.csv.gz; polars decompresses the bytes on read,
    # so a gzipped export must yield the same frame as the plain one.
    gz = build_geocorr_crosswalk(
        geocorr_csv=gzip.compress(GEOCORR_CSV.encode()),
        census_csv=CENSUS_CSV.encode(),
        state_codes_df=STATE_CODES_DF,
        hhs_codes_df=HHS_CODES_DF,
        nci_hsa_df=NCI_HSA_DF,
    )
    assert gz.equals(_build())


def test_non_utf8_geocorr_bytes_are_read_lossily():
    # GeoCorr exports carry a few non-UTF8 county names (PR/NM/CO). The build
    # reads utf8-lossy so no manual iconv cleanup is needed; the row survives.
    dirty = GEOCORR_CSV.encode().replace(b"Maricopa AZ", b"Do\xf1a Ana NM")
    df = build_geocorr_crosswalk(
        geocorr_csv=dirty,
        census_csv=CENSUS_CSV.encode(),
        state_codes_df=STATE_CODES_DF,
        hhs_codes_df=HHS_CODES_DF,
        nci_hsa_df=NCI_HSA_DF,
    )
    assert df.height == 2
    assert set(df["county"].to_list()) == {"04013", "04012"}


def test_fetch_helpers_accept_injected_csv_source():
    # The fetch_* helpers default to live URLs but must parse cached bytes too
    # (how the DAG serves them from the S3 source cache).
    state = fetch_state_codes("state_code,state_name\n04,Arizona\n".encode())
    assert state.row(0, named=True) == {"state_code": "04", "state_name": "Arizona"}
    # hhs isn't in the string overrides, so it's read natively (int) and only
    # stringified later by normalize_crosswalk — assert the join key + value.
    hhs = fetch_hhs_codes("state_code,hhs\n04,9\n".encode())
    assert hhs["state_code"].to_list() == ["04"]
    assert hhs["hhs"].to_list() == [9]


def test_legacy_source_urls_cover_all_tables():
    # The DAG enumerates these to know what to cache; every table the build
    # consumes must have a URL.
    urls = legacy_source_urls(2020)
    assert set(urls) == set(LEGACY_TABLE_FILES)
    assert all(u.startswith("https://") and "/2020/" in u for u in urls.values())


def test_metro_and_micro_cbsa_rows_are_kept():
    df = _build()
    # Both Metro and Micro rows survive -- neither is filtered out.
    assert df.height == 2
    assert set(df["county"].to_list()) == {"04013", "04012"}


def test_non_cbsa_sentinel_gets_synthetic_per_state_msa():
    # A county outside any CBSA carries GeoCorr's own sentinel (msa='99999',
    # msa_name='[not in a CBSA]') rather than a blank. Rather than NULL (which
    # would drop it from any msa-keyed aggregation), it gets a synthetic
    # per-state non-metro code so a county -> msa -> state rollup still
    # recovers it under the right state.
    geocorr = GEOCORR_CSV + GEOCORR_CSV_RURAL_ROW
    df = build_geocorr_crosswalk(
        geocorr_csv=geocorr.encode(),
        census_csv=CENSUS_CSV.encode(),
        state_codes_df=STATE_CODES_DF,
        hhs_codes_df=HHS_CODES_DF,
        nci_hsa_df=NCI_HSA_DF,
    )
    row = df.filter(pl.col("county") == "04021").row(0, named=True)
    assert row["msa"] == "90004"  # 90000 + state FIPS 04
    assert row["msa_name"] == "Non-metro, AZ"


def test_joined_and_derived_columns():
    row = _build().row(0, named=True)
    assert row["state"] == "az"  # lowercased
    assert row["state_num"] == "04"
    assert row["state_name"] == "Arizona"  # from state codes join
    assert row["hhs"] == "9"  # from hhs join
    assert row["hsa_nci"] == "555"  # from NCI join
    assert row["nation"] == "us"
    assert row["census_region"] == "4"
    assert row["census_division_name"] == "Mountain"
    assert row["population"] == 1000


def test_missing_census_falls_back_to_territory_sentinels():
    # A state with no census row should get the territory sentinels.
    geocorr = GEOCORR_CSV.replace("85300,12345,Micro", "85300,38060,Metro")  # make 2nd row metro
    df = build_geocorr_crosswalk(
        geocorr_csv=geocorr.encode(),
        census_csv="state,census_region_num,census_region_name,census_division_num,census_division_name\n".encode(),
        state_codes_df=STATE_CODES_DF,
        hhs_codes_df=HHS_CODES_DF,
        nci_hsa_df=NCI_HSA_DF,
    )
    assert set(df["census_region"].to_list()) == {"0"}
    assert set(df["census_region_name"].to_list()) == {"US Territory"}


# --- Legacy (2019/2020) build -------------------------------------------------

# Minimal per-year delphi_utils tables: one Maricopa county / Phoenix ZIP cell.
LEGACY_TABLES = {
    "fips_zip": pl.DataFrame({"fips": ["04013"], "zip": ["85001"], "weight": [1.0]}),
    "fips_pop": pl.DataFrame({"fips": ["04013"], "pop": [1000]}),
    "zip_hrr": pl.DataFrame({"zip": ["85001"], "hrr": ["778"]}),
    "fips_hhs": pl.DataFrame({"fips": ["04013"], "hhs": ["9"]}),
    "fips_msa": pl.DataFrame({"fips": ["04013"], "msa": ["38060"]}),
    "zip_hsa": pl.DataFrame({"zip": ["85001"], "hsa": ["777"]}),
    "fips_state": pl.DataFrame(
        {"fips": ["04013"], "state_id": ["az"], "state_code": ["04"], "state_name": ["Arizona"]}
    ),
}


def _build_legacy() -> pl.DataFrame:
    return build_legacy_crosswalk(
        2020,
        census_csv=CENSUS_CSV.encode(),
        tables={k: v.clone() for k, v in LEGACY_TABLES.items()},
        nci_hsa_df=NCI_HSA_DF,
    )


def test_legacy_output_conforms_to_canonical_schema():
    assert _build_legacy().schema == pl.Schema(CROSSWALK_PARQUET_SCHEMA)


def test_legacy_population_is_weight_times_pop():
    row = _build_legacy().row(0, named=True)
    assert row["population"] == 1000  # weight 1.0 * pop 1000
    assert row["state"] == "az"
    assert row["state_num"] == "04"
    assert row["hsa_dha"] == "777"  # 'hsa' renamed to hsa_dha
    assert row["hhs"] == "9"
    # GeoCorr-only name columns are blank in the legacy build (NULL after
    # normalize_crosswalk's sentinel handling).
    assert row["county_name"] is None


# --- VHA-enrollee build --------------------------------------------------------

# A census base with multiple tracts per county so every redistribution branch is
# exercised in one build: 04013 has two tracts (census pop 600 + 400), 04012 one
# (500), and 04021 two zero-census-pop tracts (the equal-split branch).
VHA_BASE_GEOCORR = (
    "state,stab,county,zcta,cbsa20,cbsatype20,hsa19,hrr19,afact,"
    "CountyName,CBSAName20,ZIPName,HSAName,HRRName,pop20\n"
    "04,AZ,04013,85001,38060,Metro,777,778,1.0,Maricopa AZ,Phoenix,Z1,H,HR,600\n"
    "04,AZ,04013,85002,38060,Metro,777,778,1.0,Maricopa AZ,Phoenix,Z2,H,HR,400\n"
    "04,AZ,04012,85300,12345,Micro,779,780,1.0,La Paz AZ,Parker,Z3,H,HR,500\n"
    "04,AZ,04021,85501,38060,Metro,781,782,1.0,Gila AZ,Phoenix,Z4,H,HR,0\n"
    "04,AZ,04021,85502,38060,Metro,781,782,1.0,Gila AZ,Phoenix,Z5,H,HR,0\n"
)
VHA_FACILITY_DF = pl.DataFrame(
    {
        "county": ["04013", "04012", "04021"],
        "vha_catchment": ["phoenix va", "tucson va", "prescott va"],
        "vha_catchment_name": ["phoenix va", "tucson va", "prescott va"],
    }
)
VHA_ENROLLEES_DF = pl.DataFrame({"county": ["04013", "04012", "04021"], "vetpop": [100.0, 50.0, 30.0]})


def test_build_vha_crosswalk():
    base = build_geocorr_crosswalk(
        geocorr_csv=VHA_BASE_GEOCORR.encode(),
        census_csv=CENSUS_CSV.encode(),
        state_codes_df=STATE_CODES_DF,
        hhs_codes_df=HHS_CODES_DF,
        nci_hsa_df=NCI_HSA_DF,
    )
    df = build_vha_crosswalk(base, VHA_FACILITY_DF, VHA_ENROLLEES_DF)

    # vha_catchment populated (the defining VHA property; census versions leave it NULL).
    assert df["vha_catchment"].null_count() == 0
    # Enrollees land on tracts proportionally to census pop, preserving county
    # totals (60+40=100, 50); a zero-census-pop county splits equally (15+15=30).
    by_zip = {r["zip"]: r["population"] for r in df.iter_rows(named=True)}
    assert by_zip == {"85001": 60, "85002": 40, "85300": 50, "85501": 15, "85502": 15}

    # Census parquets already in S3 predate the rename and still carry vha_catchment columns.
    old_base = base.rename({"vha_catchment": "vha_catchment", "vha_catchment_name": "vha_catchment_name"})
    assert build_vha_crosswalk(old_base, VHA_FACILITY_DF, VHA_ENROLLEES_DF).equals(df)


def test_load_fips_vha_facility():
    # fips zero-padded to 5; the facility string fills both the code and name column.
    out = load_fips_vha_facility("fips,facility\n4013,phoenix va\n".encode())
    assert out.row(0, named=True) == {"county": "04013", "vha_catchment": "phoenix va", "vha_catchment_name": "phoenix va"}


def test_state_region_joins_by_county_and_is_null_otherwise():
    df = build_geocorr_crosswalk(
        geocorr_csv=GEOCORR_CSV.encode(),
        census_csv=CENSUS_CSV.encode(),
        state_regions_csv=STATE_REGIONS_CSV.encode(),
        state_codes_df=STATE_CODES_DF,
        hhs_codes_df=HHS_CODES_DF,
        nci_hsa_df=NCI_HSA_DF,
    )
    by_county = dict(zip(df["county"], df["state_region"], strict=True))
    assert by_county == {"04013": "Test Region", "04012": None}
