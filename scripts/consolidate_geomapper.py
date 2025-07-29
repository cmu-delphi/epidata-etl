"""Consolidate GeoMapper crosswalks to a single table.

To match future GeoCorr implementation, we want to consolidate all GeoMapper
crosswalks into a single table. This script does that.

Usage: python scripts/consolidate_geomapper.py

Consolidates files from `dags/common/utils/data` (both years), writes to
`FILE_PATH/geomapper_crosswalk_{year}.parquet`. Tries to match column names
with GeoCorr 2022 output (see `convert_geocorr_parquet.py`).

Ignores CHNG-FIPS (ChangeHealthcare data source doesn't update anymore and
unclear if it ever will).


TODO we need to handle American Samoa and other geos which are only present at higher levels with nothing at the census tract level
Also we need to avoid the problems of megacounties (it's at a different geo_resolution).
"""

from pathlib import Path

import polars as pl

FILE_PATH = Path("tests/data/full/geomap/")


def consolidate_crosswalks(year: int):
    geomapper_data_path = Path("dags/common/utils/data") / str(year)
    output_path = FILE_PATH / f"geomapper_crosswalk_{year}0101.parquet"
    schema_overrides = {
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
    col_renames = {
        "fips": "county",
        "zip": "zip",
        "hrr": "hrr",
        "hsa": "hsa",
        "hhs": "hhs",
        "msa": "cbsa",
        "state_id": "state_abbr",
        "state_code": "state_num",
    }
    selected_cols = [
        # Geographic identifiers
        "county",
        "zip",
        "state_abbr",
        "state_num",
        "state_name",
        # Metropolitan areas
        "cbsa",
        "cbsa_type",
        # Health regions
        "hrr",
        "hsa",
        "hhs",
        # Additional info
        "county_name",
        "zip_name",
        "cbsa_name",
        "hsa_name",
        "hrr_name",
        # Population
        "population",
    ]
    # Get FIPS-ZIP crosswalk file.
    fips_zip_crosswalk = pl.read_csv(
        geomapper_data_path / "fips_zip_table.csv",
        schema_overrides=schema_overrides,
    )
    # Get FIPS population data.
    fips_pop_data = pl.read_csv(geomapper_data_path / "fips_pop.csv", schema_overrides=schema_overrides)
    # Derive intersection FIPS-ZIP pop.
    fips_zip_pop = fips_zip_crosswalk.join(fips_pop_data, on="fips", how="left").with_columns(
        population=(pl.col("weight") * pl.col("pop")).round(0).cast(pl.Int64())
    )
    # Stack on other GeoCodes.
    # HRR
    zip_hrr_crosswalk = pl.read_csv(geomapper_data_path / "zip_hrr_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(zip_hrr_crosswalk, on="zip", how="left")
    # HHS
    fips_hhs_crosswalk = pl.read_csv(geomapper_data_path / "fips_hhs_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(fips_hhs_crosswalk, on="fips", how="left")
    # MSA
    fips_msa_crosswalk = pl.read_csv(geomapper_data_path / "fips_msa_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(fips_msa_crosswalk, on="fips", how="left")
    fips_zip_pop = fips_zip_pop.with_columns(cbsa_type=pl.lit("Metro"))
    # HSA
    zip_hsa_crosswalk = pl.read_csv(geomapper_data_path / "zip_hsa_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(zip_hsa_crosswalk, on="zip", how="left")
    # State
    fips_state_crosswalk = pl.read_csv(
        geomapper_data_path / "fips_state_table.csv",
        schema_overrides=schema_overrides,
    )
    # Additional info to match GeoCorr (leaving blank for now)
    fips_zip_pop = (
        fips_zip_pop.with_columns(
            county_name=pl.lit(""),
            cbsa_name=pl.lit(""),
            zip_name=pl.lit(""),
            hsa_name=pl.lit(""),
            hrr_name=pl.lit(""),
            nation=pl.lit("us"),
        )
        .join(fips_state_crosswalk, on="fips", how="left")
        .rename(col_renames)
        .select(selected_cols)
        # Somehow we get null population values, not sure how.
        .filter(pl.col("population").is_not_null())
    )
    fips_zip_pop.write_parquet(output_path)
    print(f"Wrote Parquet file to {output_path}. Here are the first 5 rows:")
    print(fips_zip_pop.head())
    print("Schema:")
    print(fips_zip_pop.schema)


def generate_small_test_crosswalks():
    """Generate small test crosswalks for testing."""
    # CA
    df = pl.read_parquet(FILE_PATH / "geomapper_crosswalk_20190101.parquet")
    df = df.filter(pl.col("state_abbr").str.contains("ca"))
    df.write_csv(FILE_PATH / "geomapper_crosswalk_20190101_ca.csv")

    # AZ
    df = pl.read_parquet(FILE_PATH / "geomapper_crosswalk_20200101.parquet")
    df = df.filter(pl.col("state_abbr").str.contains("az"))
    df.write_csv(FILE_PATH / "geomapper_crosswalk_20200101_az.csv")


if __name__ == "__main__":
    consolidate_crosswalks(2019)
    consolidate_crosswalks(2020)
    generate_small_test_crosswalks()
