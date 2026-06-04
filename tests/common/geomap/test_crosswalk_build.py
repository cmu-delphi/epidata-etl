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
    fetch_hhs_codes,
    fetch_state_codes,
    legacy_source_urls,
)
from dags.common.pipeline.utils.crosswalk_schema import CROSSWALK_PARQUET_SCHEMA

# A two-row GeoCorr export: one metro Maricopa county row (kept) and one micro
# row (dropped by the Metro filter). Columns mirror the GeoCorr selection used
# by the build.
GEOCORR_CSV = (
    "state,stab,county,zcta,cbsa20,cbsatype20,hsa19,hrr19,afact,"
    "CountyName,CBSAName20,ZIPName,HSAName,HRRName,pop20\n"
    "04,AZ,04013,85001,38060,Metro,777,778,1.0,"
    "Maricopa AZ,Phoenix,Phoenix ZIP,Phoenix HSA,Phoenix HRR,1000\n"
    "04,AZ,04012,85300,12345,Micro,779,780,1.0,"
    "La Paz AZ,Parker,Parker ZIP,Parker HSA,Parker HRR,500\n"
)

CENSUS_CSV = (
    "state,census_region_num,census_region_name,census_division_num,census_division_name\n"
    "az,4,West,8,Mountain\n"
)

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
    assert df.height == 1
    assert df["county"].to_list() == ["04013"]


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


def test_micro_cbsa_rows_are_dropped():
    df = _build()
    # Only the Metro Maricopa row survives the cbsatype20 filter.
    assert df.height == 1
    assert df["county"].to_list() == ["04013"]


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
