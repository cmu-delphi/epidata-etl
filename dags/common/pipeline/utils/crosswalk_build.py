"""Build a unified crosswalk parquet from a raw GeoCorr export.

The geomap manager DAG imports this module, so a raw `geocorr_*` file dropped in
S3 becomes a `geomapper_crosswalk_YYYYMMDD.parquet` with no local script run by
hand.

Kept free of airflow imports — pure polars — so it can be unit-tested in
isolation and so the heavy network fetches (GitHub state/HHS code tables, the
NCI HSA spreadsheet) can be injected as DataFrames in tests instead of hitting
the network. See `CROSSWALK_PARQUET_SCHEMA` for the output contract.

GeoCorr input is generated manually from
https://mcdc.missouri.edu/applications/geocorr2022.html and uploaded to S3; see
the geomap manager DAG docstring for the column selections used.

See https://github.com/cmu-delphi/epidata-etl/wiki/Geomapping-Documentation
for architecture details and instructions on adding new geographic types.
"""

from __future__ import annotations

from typing import IO

import polars as pl

from dags.common.pipeline.utils.crosswalk_schema import normalize_crosswalk

# Crosswalk source type: anything polars' readers accept (path, bytes, or an
# open binary file handle). The DAG passes the bytes it pulled from S3.
CrosswalkSource = str | bytes | IO[bytes]

# Old delphi_utils repo on GitHub. These supplement GeoCorr with state codes and
# HHS region codes; they are public and stable, so we fetch them at build time
# rather than staging copies in S3.
_GITHUB_2020_DATA = (
    "https://raw.githubusercontent.com/cmu-delphi/covidcast-indicators/"
    "refs/heads/main/_delphi_utils_python/delphi_utils/data/2020/"
)
STATE_CODES_URL = _GITHUB_2020_DATA + "state_codes_table.csv"
HHS_CODES_URL = _GITHUB_2020_DATA + "state_code_hhs_table.csv"
# NCI's modified Health Service Area definitions (an .xls — needs an excel
# reader, hence `fastexcel` in the image).
NCI_HSA_URL = "https://seer.cancer.gov/seerstat/variables/countyattribs/Health.Service.Areas.xls"

# All geo codes are read as strings so leading zeros (e.g. FIPS '06') survive.
# Reused across the GeoCorr read and the GitHub code-table reads; polars ignores
# overrides for columns a given file doesn't have.
_SCHEMA_OVERRIDES: dict[str, pl.DataType] = {
    "state": pl.String(),
    "stab": pl.String(),
    "county": pl.String(),
    "zcta": pl.String(),
    "cbsa20": pl.String(),
    "cbsatype20": pl.String(),
    "hsa19": pl.String(),
    "hrr19": pl.String(),
    "afact": pl.String(),
    "CountyName": pl.String(),
    "CBSAName20": pl.String(),
    "ZIPName": pl.String(),
    "HSAName": pl.String(),
    "HRRName": pl.String(),
    "pop20": pl.Int64(),
    "state_code": pl.String(),
}

# Maps GeoCorr's column names to the canonical schema. Doubles as a documented
# inventory of the final column set, so it includes identity entries for columns
# that are added by later joins (state_name, hhs, hsa_nci, nation, census_*) and
# therefore aren't present at rename time. Applied with strict=False so those
# no-op entries don't trip ColumnNotFoundError. Order is not load bearing —
# `normalize_crosswalk` enforces final column order.
_GEOCORR_RENAMES: dict[str, str] = {
    "county": "county",
    "zcta": "zip",
    "stab": "state",
    "state_name": "state_name",
    "state": "state_num",
    "cbsa20": "msa",
    "hrr19": "hrr",
    "hsa19": "hsa_dha",
    "hsa_nci": "hsa_nci",
    "hhs": "hhs",
    "nation": "nation",
    "CountyName": "county_name",
    "ZIPName": "zip_name",
    "CBSAName20": "msa_name",
    "HSAName": "hsa_dha_name",
    "hsa_nci_name": "hsa_nci_name",
    "HRRName": "hrr_name",
    "census_region": "census_region",
    "census_division": "census_division",
    "census_region_name": "census_region_name",
    "census_division_name": "census_division_name",
    "state_region": "state_region",
    "pop20": "population",
}


# Legacy 2019/2020 crosswalks are assembled from the per-year tables in the old
# delphi_utils data directory (no manual GeoCorr export involved).
_LEGACY_DATA_URL = (
    "https://raw.githubusercontent.com/cmu-delphi/covidcast-indicators/"
    "refs/heads/main/_delphi_utils_python/delphi_utils/data/{year}/"
)
_LEGACY_SCHEMA_OVERRIDES: dict[str, pl.DataType] = {
    "fips": pl.String(),
    "zip": pl.String(),
    "hrr": pl.String(),
    "hsa": pl.String(),
    "hhs": pl.String(),
    "msa": pl.String(),
    "state_code": pl.String(),
    "state_id": pl.String(),
    "state_name": pl.String(),
    "pop": pl.Int64(),
    "weight": pl.Float64(),
}
_LEGACY_RENAMES: dict[str, str] = {
    "fips": "county",
    "state_id": "state",
    "state_code": "state_num",
    "hsa": "hsa_dha",
}


def _add_census_columns(df: pl.DataFrame, census_csv: CrosswalkSource) -> pl.DataFrame:
    """Join the Census region/division table onto a frame keyed by `state`.

    Territories without a Census region fall back to sentinel '0' / 'US Territory'.
    Shared by the GeoCorr and legacy builds.
    """
    census_data = pl.read_csv(
        census_csv,
        schema_overrides={
            "state": pl.String(),
            "census_region_num": pl.String(),
            "census_region_name": pl.String(),
            "census_division_num": pl.String(),
            "census_division_name": pl.String(),
        },
    ).rename({"census_region_num": "census_region", "census_division_num": "census_division"})
    return df.join(census_data, on="state", how="left").with_columns(
        pl.col("census_region").fill_null("0"),
        pl.col("census_division").fill_null("0"),
        pl.col("census_region_name").fill_null("US Territory"),
        pl.col("census_division_name").fill_null("US Territory"),
    )


def _add_state_regions(df: pl.DataFrame, state_regions_csv: CrosswalkSource | None) -> pl.DataFrame:
    """Left-join the county -> state_region table; counties it doesn't list get NULL.

    The table covers only California so far. Passing None leaves every county NULL.
    """
    if state_regions_csv is None:
        return df.with_columns(state_region=pl.lit(None, dtype=pl.String))
    regions = pl.read_csv(state_regions_csv, schema_overrides={"county": pl.String()}).select(
        "county", "state_region"
    )
    return df.join(regions, on="county", how="left")


def fetch_state_codes(source: CrosswalkSource = STATE_CODES_URL) -> pl.DataFrame:
    """State code → state name lookup from the legacy delphi_utils data.

    `source` defaults to the live URL but accepts cached bytes (the DAG passes
    an S3-cached copy) so the network fetch can be done once and frozen.
    """
    return pl.read_csv(source, schema_overrides=_SCHEMA_OVERRIDES).select("state_code", "state_name")


def fetch_hhs_codes(source: CrosswalkSource = HHS_CODES_URL) -> pl.DataFrame:
    """State code → HHS region lookup from the legacy delphi_utils data."""
    return pl.read_csv(source, schema_overrides=_SCHEMA_OVERRIDES)


def fetch_nci_hsa(source: CrosswalkSource = NCI_HSA_URL) -> pl.DataFrame:
    """County → NCI-modified Health Service Area lookup from the SEER .xls."""
    return (
        pl.read_excel(
            source,
            schema_overrides={
                "FIPS": pl.String(),
                "HSA # (NCI Modified)": pl.String(),
                "Health Service Area (NCI Modified) Description": pl.String(),
            },
        )
        .rename(
            {
                "HSA # (NCI Modified)": "hsa_nci",
                "Health Service Area (NCI Modified) Description": "hsa_nci_name",
                "FIPS": "county",
            }
        )
        .select("county", "hsa_nci", "hsa_nci_name")
    )


def build_geocorr_crosswalk(
    geocorr_csv: CrosswalkSource,
    census_csv: CrosswalkSource,
    *,
    state_regions_csv: CrosswalkSource | None = None,
    state_codes_df: pl.DataFrame | None = None,
    hhs_codes_df: pl.DataFrame | None = None,
    nci_hsa_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Build a crosswalk frame conforming to `CROSSWALK_PARQUET_SCHEMA`.

    Reads a raw GeoCorr 2022 export and the Census region/division table,
    supplements them with state codes, HHS regions, and NCI Health Service
    Areas, and normalizes the result. The three supplemental tables default to
    live fetches (`fetch_*`) but can be injected for testing.

    `geocorr_csv` and `census_csv` accept anything polars' CSV reader takes (a
    path, raw bytes, or an open binary handle); the DAG passes bytes read from
    S3. The GeoCorr export occasionally carries non-UTF8 bytes (a few PR/NM/CO
    county names), so it is read lossily rather than requiring a pre-cleaned
    file.
    """
    state_codes = state_codes_df if state_codes_df is not None else fetch_state_codes()
    hhs_codes = hhs_codes_df if hhs_codes_df is not None else fetch_hhs_codes()
    nci_hsa = nci_hsa_df if nci_hsa_df is not None else fetch_nci_hsa()

    # GeoCorr's "not in a CBSA" sentinel (msa='99999') becomes a synthetic
    # per-state code (90000 + state FIPS) instead of NULL, so it survives
    # msa-keyed aggregation. See the wiki's Geomapping-Documentation for why.
    synthetic_msa = pl.format("{}", pl.lit(90000) + pl.col("state_num").cast(pl.Int64))
    synthetic_msa_name = pl.lit("Non-metro, ") + pl.col("state")

    df = pl.read_csv(geocorr_csv, schema_overrides=_SCHEMA_OVERRIDES, encoding="utf8-lossy")
    df = (
        df.rename(_GEOCORR_RENAMES, strict=False)
        .filter(pl.col("population").is_not_null())
        .with_columns(
            pl.when(pl.col("msa") == "99999").then(synthetic_msa).otherwise(pl.col("msa")).alias("msa"),
            pl.when(pl.col("msa_name") == "[not in a CBSA]")
            .then(synthetic_msa_name)
            .otherwise(pl.col("msa_name"))
            .alias("msa_name"),
        )
        .join(state_codes, left_on="state_num", right_on="state_code")
        .join(hhs_codes, left_on="state_num", right_on="state_code")
        .with_columns(nation=pl.lit("us"), state=pl.col("state").str.to_lowercase())
        .join(nci_hsa, on="county", how="left")
        # Census-population crosswalks carry no VHA facilities; the VHA-enrollee
        # version supplies them. "" is normalized to NULL by normalize_crosswalk.
        .with_columns(vha_catchment=pl.lit(""), vha_catchment_name=pl.lit(""))
    )
    df = _add_state_regions(_add_census_columns(df, census_csv), state_regions_csv)

    # Conform to the canonical schema: text dtypes, sentinel-NULL normalization,
    # column order. Raises if any expected column is missing.
    return normalize_crosswalk(df)


# The per-year delphi_utils tables the legacy build joins together, keyed by the
# logical name the build uses and valued by the file in the delphi_utils data
# dir. Exposed (with `legacy_source_urls`) so the DAG can enumerate and cache the
# remote files without duplicating the file list.
LEGACY_TABLE_FILES: dict[str, str] = {
    "fips_zip": "fips_zip_table.csv",
    "fips_pop": "fips_pop.csv",
    "zip_hrr": "zip_hrr_table.csv",
    "fips_hhs": "fips_hhs_table.csv",
    "fips_msa": "fips_msa_table.csv",
    "zip_hsa": "zip_hsa_table.csv",
    "fips_state": "fips_state_table.csv",
}


def legacy_source_urls(year: int) -> dict[str, str]:
    """Map each legacy table name to its remote URL for the given year."""
    base = _LEGACY_DATA_URL.format(year=year)
    return {name: base + filename for name, filename in LEGACY_TABLE_FILES.items()}


def fetch_legacy_geomapper_tables(
    year: int,
    sources: dict[str, CrosswalkSource] | None = None,
) -> dict[str, pl.DataFrame]:
    """Fetch the per-year delphi_utils crosswalk tables used for legacy builds.

    `sources` maps table name → source (path/bytes/URL); when omitted each table
    is read from its live URL. The DAG passes S3-cached bytes so the fetch is
    done once and frozen for provenance.
    """
    sources = sources if sources is not None else legacy_source_urls(year)
    return {name: pl.read_csv(sources[name], schema_overrides=_LEGACY_SCHEMA_OVERRIDES) for name in LEGACY_TABLE_FILES}


def build_legacy_crosswalk(
    year: int,
    census_csv: CrosswalkSource,
    *,
    state_regions_csv: CrosswalkSource | None = None,
    tables: dict[str, pl.DataFrame] | None = None,
    nci_hsa_df: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Build the legacy 2019/2020 crosswalk from the old delphi_utils data.

    Unlike the GeoCorr build there is no manual input file: every FIPS/ZIP table
    is fetched from GitHub for the given `year` (CHNG-FIPS is intentionally
    ignored). Population is derived as the FIPS population times the FIPS-ZIP
    weight. Name columns that GeoCorr supplies (county_name, msa_name, etc.) are
    left blank to match the legacy output. Network fetches are injectable for
    testing via `tables` / `nci_hsa_df`.
    """
    tables = tables if tables is not None else fetch_legacy_geomapper_tables(year)
    nci_hsa = nci_hsa_df if nci_hsa_df is not None else fetch_nci_hsa()

    df = (
        tables["fips_zip"]
        .join(tables["fips_pop"], on="fips", how="left")
        # Intersection population for a FIPS-ZIP cell: county pop x ZIP weight.
        .with_columns(population=(pl.col("weight") * pl.col("pop")).round(0).cast(pl.Int64()))
        .join(tables["zip_hrr"], on="zip", how="left")
        .join(tables["fips_hhs"], on="fips", how="left")
        .join(tables["fips_msa"], on="fips", how="left")
        .join(tables["zip_hsa"], on="zip", how="left")
        # GeoCorr supplies human-readable names; the legacy source doesn't, so
        # leave them blank to keep the schema uniform across versions.
        .with_columns(
            county_name=pl.lit(""),
            msa_name=pl.lit(""),
            zip_name=pl.lit(""),
            hsa_dha_name=pl.lit(""),
            hrr_name=pl.lit(""),
            nation=pl.lit("us"),
            vha_catchment=pl.lit(""),
            vha_catchment_name=pl.lit(""),
        )
        .join(tables["fips_state"], on="fips", how="left")
        .rename(_LEGACY_RENAMES)
        # Some rows come back with a null population; drop them (matches legacy).
        .filter(pl.col("population").is_not_null())
        .join(nci_hsa, on="county", how="left")
    )
    df = _add_state_regions(_add_census_columns(df, census_csv), state_regions_csv)

    return normalize_crosswalk(df)


# --- VHA-enrollee crosswalk ---------------------------------------------------
# The VHA respiratory pipeline needs a crosswalk whose `population` column holds
# VHA county ENROLLMENT rather than census population, and whose `vha_catchment`
# columns are populated. That makes the geomap engine's facility->geo splits
# enrollee-weighted and the derived `_geo_pop` table double as the per-100k
# denominator.

# Where to get the enrollees workbook: VHA "Enrollees by County" on
# data.va.gov (stable Socrata file URL). Upload to S3 for the DAG, or read live.
VHA_ENROLLEES_URL = (
    "https://www.data.va.gov/api/views/yrqn-8ty6/files/"
    "cca74e83-4ecc-4861-bf70-21baab5e78a6?filename=VAEnrolleesByCountyFY2015.xlsx"
)


def load_vha_enrollees(source: CrosswalkSource = VHA_ENROLLEES_URL) -> pl.DataFrame:
    """County (5-digit FIPS) -> VHA enrollee count, from the VHA enrollees workbook.

    Reads the `ExportReport` sheet and returns (county, vetpop). FIPS is coerced
    through numeric so a value stored as `6075` or `"06075"` both land as the
    zero-padded `"06075"`; rows whose FIPS isn't numeric (totals/footers) drop out.
    `source` defaults to the public `VHA_ENROLLEES_URL`.
    """
    return (
        pl.read_excel(source, sheet_name="ExportReport")
        .select(
            pl.col("FIPS").cast(pl.Float64, strict=False).cast(pl.Int64, strict=False).alias("fips_num"),
            pl.col("VeteranEnrollees").cast(pl.Float64, strict=False).alias("vetpop"),
        )
        .drop_nulls("fips_num")
        .select(pl.col("fips_num").cast(pl.String).str.zfill(5).alias("county"), pl.col("vetpop"))
    )


def load_fips_vha_facility(source: CrosswalkSource) -> pl.DataFrame:
    """County (5-digit FIPS) -> VHA facility, from the fips_vha_facility source.

    One row per county from the producer's dominant-catchment pick
    (`signal_analysis/va/build_facility_county_weights.py`), plus a handful of counties
    deliberately duplicated across facilities for the co-located sites (Long Beach, New
    York Harbor) that own no catchment of their own. VHA uses the facility string for
    both the code and the name column.
    """
    return pl.read_csv(source).select(
        pl.col("fips").cast(pl.String).str.zfill(5).alias("county"),
        pl.col("facility").alias("vha_catchment"),
        pl.col("facility").alias("vha_catchment_name"),
    )


def build_vha_crosswalk(
    base: pl.DataFrame,
    county_facility: pl.DataFrame,
    county_enrollees: pl.DataFrame,
) -> pl.DataFrame:
    """Rebase a census crosswalk onto VHA enrollment + facilities.

    - `base`: a frame conforming to CROSSWALK_PARQUET_SCHEMA (census population).
    - `county_facility`: columns (county, vha_catchment, vha_catchment_name).
    - `county_enrollees`: columns (county, vetpop).

    Population per tract = county vetpop * (tract census pop / county census pop),
    so tract enrollees sum back to county enrollees and `_geo_pop` gives enrollees
    per geo. Counties with enrollees but zero census pop split equally across tracts.
    Pure transform (injectable frames) so it unit-tests without S3 or Airflow.
    """
    county_census = base.group_by("county").agg(
        pl.col("population").sum().alias("county_pop"),
        pl.len().alias("n_tracts"),
    )
    df = (
        # Census parquets built before the va_facility -> va_catchment -> vha_catchment renames carry old names.
        base.select(pl.exclude("^vha?_.*$"))
        .join(county_census, on="county", how="left")
        .join(county_enrollees, on="county", how="left")
        .join(county_facility, on="county", how="left")
        .with_columns(pl.col("vetpop").fill_null(0.0))
        .with_columns(
            population=pl.when(pl.col("county_pop") > 0)
            .then(pl.col("vetpop") * pl.col("population") / pl.col("county_pop"))
            .otherwise(pl.col("vetpop") / pl.col("n_tracts"))
            .round(0)
            .cast(pl.Int64())
        )
    )
    return normalize_crosswalk(df)
