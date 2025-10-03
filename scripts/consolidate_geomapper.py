"""Consolidate GeoMapper crosswalks to a single table.

Usage: python scripts/consolidate_geomapper.py
Requires: Polars.
Input: CSVs from GeoMapper (pulled via network from GitHub).
Output: two Parquet files with schema matching `convert_geocorr_parquet.py`.
Constraints:
- the `schema_overrides` need to match the column names in the CSV files
- the `selected_cols` need to match schema (in order) in
  `convert_geocorr_parquet.py`
- the `selected_cols` need to match schema (in order) in
  `dags/delphi_geomap/constants.py`

Notes:
- Consolidates data files (both 2019 and 2020) from the old delphi_utils repo:
  https://github.com/cmu-delphi/covidcast-indicators/tree/main/_delphi_utils_python/delphi_utils/data
- Writes to `OUTPUT_FILE_PATH/geomapper_crosswalk_{year}.parquet`. Tries to match column
  names with GeoCorr 2022 output (see `convert_geocorr_parquet.py`).
- Ignores CHNG-FIPS (ChangeHealthcare data source doesn't update anymore and
  unclear if it ever will).
"""

from pathlib import Path

import polars as pl

# The old delphi_utils repo.
INPUT_FILE_PATH = "https://raw.githubusercontent.com/cmu-delphi/covidcast-indicators/refs/heads/main/_delphi_utils_python/delphi_utils/data/"
PROJECT_DIR = Path(__file__).resolve().parents[1]
OUTPUT_FILE_PATH = Path(f"{PROJECT_DIR}/tests/data/full/geomap/")


def consolidate_crosswalks(year: int):
    geomapper_data_path = INPUT_FILE_PATH + str(year) + "/"
    output_path = OUTPUT_FILE_PATH / f"geomapper_crosswalk_{year}0101.parquet"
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
        "msa": "msa",
        "state_id": "state",
        "state_code": "state_num",
    }
    selected_cols = [
        # Geographic identifiers
        "county",
        "zip",
        "state",
        "state_name",
        "state_num",
        # Metropolitan areas (the newest term is cbsa, but currently using msa for compatiblity with api)
        "msa",
        # Health regions
        "hrr",
        "hsa",
        "hhs",
        # National
        "nation",
        # Additional info
        "county_name",
        "zip_name",
        "msa_name",
        "hsa_name",
        "hrr_name",
        # Population
        "population",
    ]
    # Get FIPS-ZIP crosswalk file.
    fips_zip_crosswalk = pl.read_csv(
        geomapper_data_path + "fips_zip_table.csv",
        schema_overrides=schema_overrides,
    )
    # Get FIPS population data.
    fips_pop_data = pl.read_csv(geomapper_data_path + "fips_pop.csv", schema_overrides=schema_overrides)
    # Derive intersection FIPS-ZIP pop.
    fips_zip_pop = fips_zip_crosswalk.join(fips_pop_data, on="fips", how="left").with_columns(
        population=(pl.col("weight") * pl.col("pop")).round(0).cast(pl.Int64())
    )
    # Stack on other GeoCodes.
    # HRR
    zip_hrr_crosswalk = pl.read_csv(geomapper_data_path + "zip_hrr_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(zip_hrr_crosswalk, on="zip", how="left")
    # HHS
    fips_hhs_crosswalk = pl.read_csv(geomapper_data_path + "fips_hhs_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(fips_hhs_crosswalk, on="fips", how="left")
    # MSA
    fips_msa_crosswalk = pl.read_csv(geomapper_data_path + "fips_msa_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(fips_msa_crosswalk, on="fips", how="left")
    # HSA
    zip_hsa_crosswalk = pl.read_csv(geomapper_data_path + "zip_hsa_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(zip_hsa_crosswalk, on="zip", how="left")
    # State
    fips_state_crosswalk = pl.read_csv(
        geomapper_data_path + "fips_state_table.csv",
        schema_overrides=schema_overrides,
    )
    # Additional info to match GeoCorr (leaving blank for now)
    fips_zip_pop = (
        fips_zip_pop.with_columns(
            county_name=pl.lit(""),
            msa_name=pl.lit(""),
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
    df = pl.read_parquet(OUTPUT_FILE_PATH / "geomapper_crosswalk_20190101.parquet")
    df = df.filter(pl.col("state").str.contains("ca"))
    df.write_csv(OUTPUT_FILE_PATH / "geomapper_crosswalk_20190101_ca.csv")

    # AZ
    df = pl.read_parquet(OUTPUT_FILE_PATH / "geomapper_crosswalk_20200101.parquet")
    df = df.filter(pl.col("state").str.contains("az"))
    df.write_csv(OUTPUT_FILE_PATH / "geomapper_crosswalk_20200101_az.csv")


if __name__ == "__main__":
    consolidate_crosswalks(2019)
    consolidate_crosswalks(2020)
    generate_small_test_crosswalks()
