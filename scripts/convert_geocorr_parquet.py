"""Converting GeoCorr data to Parquet.

Usage: python scripts/convert_geocorr_parquet.py
Requires: Polars.
Input: CSV from GeoCorr (see instructions to generate below).
Output: Parquet file with schema matching `consolidate_geomapper.py`.
Constraints:
- the schema_overrides need to match the column names in the Parquet file
- the rename_map.values() need to match schema (in order) in
  `consolidate_geomapper.py`
- the rename_map.values() need to match schema (in order) in
  `dags/delphi_geomap/constants.py`

Input CSV obtained from https://mcdc.missouri.edu/applications/geocorr2022.html.
Further instructions:
- Select all states in the first box (use shift-click).
- Select the following in both of the next boxes:
  - State
  - County / county equivalent
  - ZIP/ZCTA
  - Core-based Statistical Area (CBSA) [under the 2023 dropdown]
  - CBSA Type (metro or micro) [under the 2023 dropdown]
  - Metropolitan division [under the 2023 dropdown]
  - Hospital service area (2019) [under other geographies]
  - Hospital referral region (2019) [under other geographies]
- All other settings are kept default (weight variable is population, ignore
  census blocks of value 0 for weighting).
- Default filename output from GeoCorr is geocorr2022_2514705059. The timestamp
  appears to be YY HH MM XXXX where XXXX is a random job ID number.
- You might run into some non-UTF8 characters in the data (a few PR and NM and
  CO counties). You can use `iconv -f utf-8 -t utf-8 -c input.csv > output.csv`
  to skip those characters.
"""

from pathlib import Path

import pendulum
import polars as pl

PROJECT_DIR = Path(__file__).resolve().parents[1]
INPUT_FILE_PATH = Path("tests/data/full/geomap/")
INPUT_FILE_NAME = "geocorr2022_2514705059_clean.csv"
OUTPUT_FILE_PATH = Path(f"{PROJECT_DIR}/tests/data/full/geomap/")

# Change this to the name of the file you want to write.
today = pendulum.now().format("YYYYMMDD")
OUTPUT_FILE_NAME = f"geomapper_crosswalk_{today}.parquet"


def convert_geocorr_to_parquet():
    # Convert CSV to Parquet, make sure to keep all codes as strings to not miss leading zeros.
    schema_overrides = {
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
    rename_map = {
        # Geographic identifiers
        "county": "county",
        "zcta": "zip",
        "stab": "state",
        "state_name": "state_name",
        "state": "state_num",
        # Metropolitan areas
        "cbsa20": "msa",
        # Health regions
        "hrr19": "hrr",
        "hsa19": "hsa",
        "hhs": "hhs",
        # National
        "nation": "nation",
        # Additional info
        "CountyName": "county_name",
        "ZIPName": "zip_name",
        "CBSAName20": "msa_name",
        "HSAName": "hsa_name",
        "HRRName": "hrr_name",
        # Population
        "pop20": "population",
    }
    df = pl.read_csv(INPUT_FILE_PATH / INPUT_FILE_NAME, schema_overrides=schema_overrides)
    state_codes = pl.read_csv(
        "https://raw.githubusercontent.com/cmu-delphi/covidcast-indicators/refs/heads/main/_delphi_utils_python/delphi_utils/data/2020/state_codes_table.csv",
        schema_overrides=schema_overrides,
    ).select("state_code", "state_name")
    hhs_codes = pl.read_csv(
        "https://raw.githubusercontent.com/cmu-delphi/covidcast-indicators/refs/heads/main/_delphi_utils_python/delphi_utils/data/2020/state_code_hhs_table.csv",
        schema_overrides=schema_overrides,
    )
    df = (
        df.with_columns(state=pl.col("state").str.to_lowercase())
        .rename(rename_map)
        .filter(pl.col("population").is_not_null())
        .filter(pl.col("cbsatype20").eq(pl.lit("Metro")))  # filtering out micro cbsa type while using msa only
        .join(state_codes, left_on="state_num", right_on="state_code")
        .join(hhs_codes, left_on="state_num", right_on="state_code")
        .with_columns(nation=pl.lit("us"))
        .select(list(rename_map.values()))
    )
    df.write_csv("tmp_crosswalk.csv")
    df.write_parquet(OUTPUT_FILE_PATH / OUTPUT_FILE_NAME)
    print("Wrote Parquet file. Here are the first 5 rows:")
    print(df.head())
    print(df.schema)


def compare_geocorr_to_geomapper():
    # GeoCorr FIPS to ZIP crosswalk.
    geocorr_df = (
        pl.read_parquet(OUTPUT_FILE_PATH / OUTPUT_FILE_NAME)
        .group_by(["county", "zip"])
        .agg(population=pl.col("population").fill_null(0).sum())
    )
    geocorr_df = geocorr_df.join(
        geocorr_df.group_by("zip").agg(agg_population=pl.col("population").fill_null(0).sum()), on="zip"
    ).select(
        pl.col("county"),
        pl.col("zip"),
        weight=pl.col("population") / pl.col("agg_population"),
    )

    # GeoMapper FIPS to ZIP crosswalk.
    geomapper_df = pl.read_csv(
        "https://raw.githubusercontent.com/cmu-delphi/covidcast-indicators/refs/heads/main/_delphi_utils_python/delphi_utils/data/2020/zip_fips_table.csv",
        schema_overrides={"fips": pl.String(), "zip": pl.String(), "weight": pl.Float64()},
    ).select(pl.col("zip"), pl.col("fips").alias("county"), pl.col("weight"))

    # Compare the two crosswalks.
    comparison_df = geomapper_df.join(geocorr_df, on=["zip", "county"], how="inner").select(
        pl.col("county"), pl.col("zip"), weight_diff=(pl.col("weight") - pl.col("weight_right")).abs()
    )

    # Compute the 95th percentile of the weight difference.
    percentile_95 = comparison_df.select(pl.col("weight_diff").quantile(0.95, "nearest")).item()
    print("95th percentile weight difference:", percentile_95)

    # Optional: plot histogram using matplotlib
    # import matplotlib.pyplot as plt

    # plt.hist(comparison_df["weight_diff"].to_numpy(), bins=100)
    # plt.title("Distribution of ZIP-to-FIPS Weight Differences")
    # plt.xlabel("Weight Difference")
    # plt.ylabel("Frequency")
    # plt.show()


if __name__ == "__main__":
    convert_geocorr_to_parquet()
    compare_geocorr_to_geomapper()
