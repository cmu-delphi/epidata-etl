# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "fastexcel",
#     "pendulum",
#     "polars",
#     "typer>=0.21.1",
# ]
# ///
"""Geomapping utilities.

See individual function docstrings for more details. Also see the bottom of the
file for CLI usage.

Uploading crosswalks to S3 now lives in tools/etl_utils.py:

    uv run tools/etl_utils.py upload-crosswalks --no-dry-run            # all buckets
    uv run tools/etl_utils.py s3-sync <local> <profile>:<prefix>       # general sync
"""

import sys
from pathlib import Path

import polars as pl

PROJECT_DIR = Path(__file__).resolve().parents[1]
OUTPUT_FILE_PATH = Path(f"{PROJECT_DIR}/tests/data/full/geomap/")
SAMPLE_FILE_PATH = Path(f"{PROJECT_DIR}/tests/data/sample/geomap/")
CENSUS_REGIONS_FILE_PATH = OUTPUT_FILE_PATH / "census_regions_divisions.csv"

# Make the in-repo `dags` package importable for the canonical crosswalk
# schema. The module imported below is intentionally airflow-free so it works
# under this script's PEP 723 environment.
sys.path.insert(0, str(PROJECT_DIR))
from dags.common.pipeline.utils.crosswalk_schema import normalize_crosswalk  # noqa: E402

TODAY = "20251017"


def consolidate_crosswalks(year: int):
    """Consolidate old GeoMapper crosswalks to a single file that can be loaded to Postgres.

    Input: CSVs from GeoMapper (pulled via network from GitHub).
    Output: two Parquet files conforming to `CROSSWALK_PARQUET_SCHEMA` in
    `dags/common/pipeline/utils/crosswalk_schema.py`.
    Constraints:
    - the `schema_overrides` need to match the column names in the CSV files
    - join outputs must include every column in `CROSSWALK_PARQUET_SCHEMA`;
      `normalize_crosswalk` enforces this at write time

    Notes:
    - Consolidates data files (both 2019 and 2020) from the old delphi_utils repo:
    https://github.com/cmu-delphi/covidcast-indicators/tree/main/_delphi_utils_python/delphi_utils/data
    - Writes to `OUTPUT_FILE_PATH/geomapper_crosswalk_{year}.parquet`. Tries to match column
    names with GeoCorr 2022 output (see `convert_geocorr_parquet.py`).
    - Ignores CHNG-FIPS (ChangeHealthcare data source doesn't update anymore and
    unclear if it ever will).
    """
    # Old delphi_utils repo.
    geomapper_github_url = f"https://raw.githubusercontent.com/cmu-delphi/covidcast-indicators/refs/heads/main/_delphi_utils_python/delphi_utils/data/{year}/"
    # These are used to open the CSV files in the Github repo. The main purpose
    # is to make sure numeric columns like FIPS are read as strings.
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
    # These renames will ensure the columns in the output are consistent with
    # GeoCorr. Final column selection and ordering is enforced by
    # `normalize_crosswalk` against the canonical schema.
    col_renames = {
        "fips": "county",
        "state_id": "state",
        "state_code": "state_num",
        "hsa": "hsa_dha",
    }
    print(f"Reading data from {geomapper_github_url}...")
    # Get FIPS-ZIP crosswalk file.
    fips_zip_crosswalk = pl.read_csv(
        geomapper_github_url + "fips_zip_table.csv",
        schema_overrides=schema_overrides,
    )
    # Get FIPS population data.
    fips_pop_data = pl.read_csv(geomapper_github_url + "fips_pop.csv", schema_overrides=schema_overrides)
    # Derive intersection FIPS-ZIP pop.
    fips_zip_pop = fips_zip_crosswalk.join(fips_pop_data, on="fips", how="left").with_columns(
        population=(pl.col("weight") * pl.col("pop")).round(0).cast(pl.Int64())
    )
    # Stack on other GeoCodes.
    # HRR
    zip_hrr_crosswalk = pl.read_csv(geomapper_github_url + "zip_hrr_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(zip_hrr_crosswalk, on="zip", how="left")
    # HHS
    fips_hhs_crosswalk = pl.read_csv(geomapper_github_url + "fips_hhs_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(fips_hhs_crosswalk, on="fips", how="left")
    # MSA
    fips_msa_crosswalk = pl.read_csv(geomapper_github_url + "fips_msa_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(fips_msa_crosswalk, on="fips", how="left")
    # HSA
    zip_hsa_crosswalk = pl.read_csv(geomapper_github_url + "zip_hsa_table.csv", schema_overrides=schema_overrides)
    fips_zip_pop = fips_zip_pop.join(zip_hsa_crosswalk, on="zip", how="left")
    # State
    fips_state_crosswalk = pl.read_csv(
        geomapper_github_url + "fips_state_table.csv",
        schema_overrides=schema_overrides,
    )
    # Additional info to match GeoCorr (leaving blank for now)
    fips_zip_pop = (
        fips_zip_pop.with_columns(
            county_name=pl.lit(""),
            msa_name=pl.lit(""),
            zip_name=pl.lit(""),
            hsa_dha_name=pl.lit(""),
            hrr_name=pl.lit(""),
            nation=pl.lit("us"),
        )
        .join(fips_state_crosswalk, on="fips", how="left")
        .rename(col_renames)
        # Somehow we get null population values, not sure how.
        .filter(pl.col("population").is_not_null())
    )

    # === Add additional columns here ===

    # Add NCI HSA column.
    url = "https://seer.cancer.gov/seerstat/variables/countyattribs/Health.Service.Areas.xls"
    print(f"Adding NCI HSA column from {url}...")
    new_data = (
        pl.read_excel(
            url,
            # Ensure integer codes stay as strings to not miss leading zeros.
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
    fips_zip_pop = fips_zip_pop.join(new_data, on="county", how="left")

    # Add Census region and division columns.
    census_data = pl.read_csv(
        CENSUS_REGIONS_FILE_PATH,
        schema_overrides={
            "state": pl.String(),
            "census_region_num": pl.String(),
            "census_region_name": pl.String(),
            "census_division_num": pl.String(),
            "census_division_name": pl.String(),
        },
    ).rename({"census_region_num": "census_region", "census_division_num": "census_division"})
    fips_zip_pop = fips_zip_pop.join(census_data, on="state", how="left").with_columns(
        pl.col("census_region").fill_null("0"),
        pl.col("census_division").fill_null("0"),
        pl.col("census_region_name").fill_null("US Territory"),
        pl.col("census_division_name").fill_null("US Territory"),
    )

    # === End of additional columns ===

    # Conform to the canonical schema: text dtypes, sentinel-NULL normalization,
    # column order. Raises if any expected column is missing or unexpected.
    fips_zip_pop = normalize_crosswalk(fips_zip_pop)

    # Create output directory if it doesn't exist.
    if not OUTPUT_FILE_PATH.exists():
        OUTPUT_FILE_PATH.mkdir(parents=True, exist_ok=True)

    # Write output file.
    output_path = OUTPUT_FILE_PATH / f"geomapper_crosswalk_{year}0101.parquet"
    fips_zip_pop.write_parquet(output_path)
    print(f"Wrote Parquet file to {output_path}.")
    print("Here are the first 5 rows:")
    print(fips_zip_pop.head())
    print(fips_zip_pop.schema)

    # Write test crosswalks into test directory.
    fips_zip_pop.filter(pl.col("state").str.contains("ca")).write_csv(
        SAMPLE_FILE_PATH / "geomapper_crosswalk_20190101_ca.csv"
    )
    fips_zip_pop.filter(pl.col("state").str.contains("az")).write_csv(
        SAMPLE_FILE_PATH / "geomapper_crosswalk_20200101_az.csv"
    )


def convert_geocorr_to_parquet():
    """Converting GeoCorr data to Parquet.

    Input: CSV from GeoCorr (see instructions to generate below).
    Output: Parquet file conforming to `CROSSWALK_PARQUET_SCHEMA` in
    `dags/common/pipeline/utils/crosswalk_schema.py`.
    Constraints:
    - the `schema_overrides` need to match the column names in the input CSV
    - the renamed/joined frame must include every column in
      `CROSSWALK_PARQUET_SCHEMA`; `normalize_crosswalk` enforces this at write
      time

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

    Alternatively, you can message Dmitry for the file.
    """
    input_file_path = Path("tests/data/full/geomap/") / "geocorr2022_2514705059_clean.csv"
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
    # Note that the order of these column is important and must match the schema in `dags/delphi_geomap/constants.py`.
    col_renames = {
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
        "hsa19": "hsa_dha",
        "hsa_nci": "hsa_nci",
        "hhs": "hhs",
        # National
        "nation": "nation",
        # Additional info
        "CountyName": "county_name",
        "ZIPName": "zip_name",
        "CBSAName20": "msa_name",
        "HSAName": "hsa_dha_name",
        "hsa_nci_name": "hsa_nci_name",
        "HRRName": "hrr_name",
        # Census regions
        "census_region": "census_region",
        "census_division": "census_division",
        "census_region_name": "census_region_name",
        "census_division_name": "census_division_name",
        # Population
        "pop20": "population",
    }
    # Read GeoCorr data.
    print(f"Reading {input_file_path}...")
    df = pl.read_csv(input_file_path, schema_overrides=schema_overrides)
    # Supplement with state codes and HHS codes from old GeoMapper.
    state_codes = pl.read_csv(
        "https://raw.githubusercontent.com/cmu-delphi/covidcast-indicators/refs/heads/main/_delphi_utils_python/delphi_utils/data/2020/state_codes_table.csv",
        schema_overrides=schema_overrides,
    ).select("state_code", "state_name")
    hhs_codes = pl.read_csv(
        "https://raw.githubusercontent.com/cmu-delphi/covidcast-indicators/refs/heads/main/_delphi_utils_python/delphi_utils/data/2020/state_code_hhs_table.csv",
        schema_overrides=schema_overrides,
    )
    df = (
        df.rename(col_renames)
        .filter(pl.col("population").is_not_null())
        .filter(pl.col("cbsatype20").eq(pl.lit("Metro")))  # filtering out micro cbsa type while using msa only
        .join(state_codes, left_on="state_num", right_on="state_code")
        .join(hhs_codes, left_on="state_num", right_on="state_code")
        .with_columns(nation=pl.lit("us"), state=pl.col("state").str.to_lowercase())
    )

    # === Add additional columns here ===

    # Add NCI HSA column.
    url = "https://seer.cancer.gov/seerstat/variables/countyattribs/Health.Service.Areas.xls"
    print(f"Adding NCI HSA column from {url}...")
    new_data = (
        pl.read_excel(
            url,
            # Ensure integer codes stay as strings to not miss leading zeros.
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
    df = df.join(new_data, on="county", how="left")

    # Add Census region and division columns.
    census_data = pl.read_csv(
        CENSUS_REGIONS_FILE_PATH,
        schema_overrides={
            "state": pl.String(),
            "census_region_num": pl.String(),
            "census_region_name": pl.String(),
            "census_division_num": pl.String(),
            "census_division_name": pl.String(),
        },
    ).rename({"census_region_num": "census_region", "census_division_num": "census_division"})
    df = df.join(census_data, on="state", how="left").with_columns(
        pl.col("census_region").fill_null("0"),
        pl.col("census_division").fill_null("0"),
        pl.col("census_region_name").fill_null("US Territory"),
        pl.col("census_division_name").fill_null("US Territory"),
    )

    # === End of additional columns ===

    # Conform to the canonical schema: text dtypes, sentinel-NULL normalization,
    # column order. Raises if any expected column is missing.
    df = normalize_crosswalk(df)

    # Write output file, either hard-code or not.
    df.write_parquet(OUTPUT_FILE_PATH / f"geomapper_crosswalk_{TODAY}.parquet")
    print(
        f"Wrote Parquet file to {OUTPUT_FILE_PATH / f'geomapper_crosswalk_{TODAY}.parquet'}. Here are the first 5 rows:"
    )
    print(df.head())
    print(df.schema)


def compare_geocorr_to_legacy():
    """Simple comparisons of the GeoCorr crosswalk to the old GeoMapper crosswalk."""
    # GeoCorr FIPS to ZIP crosswalk.
    geocorr_df = (
        pl.read_parquet(OUTPUT_FILE_PATH / f"geomapper_crosswalk_{TODAY}.parquet")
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


def find_crosswalks():
    files = []
    for file in OUTPUT_FILE_PATH.iterdir():
        if file.is_file() and file.name.startswith("geomapper_crosswalk_") and file.name.endswith(".parquet"):
            files.append(file.name)
    return files


def list_crosswalks():
    print("Crosswalks:")
    for file in find_crosswalks():
        print(f"- {file}")


def examine_crosswalks():
    for file in find_crosswalks():
        df = pl.read_parquet(OUTPUT_FILE_PATH / file)
        print(f"File: {file}")
        print(df.schema)
        print("First 5 rows as dicts:")
        print(df.head().to_dicts())
        print()


if __name__ == "__main__":
    options = [
        "make-legacy-crosswalks",
        "make-geocorr-crosswalk",
        "compare-geocorr-to-legacy",
        "examine-crosswalks",
        "list-crosswalks",
    ]
    usage_string = f"Usage: python scripts/geo_cli.py [{'|'.join(options)}]"
    if len(sys.argv) < 2:
        print(usage_string)
        sys.exit(1)
    if sys.argv[1] == options[0]:
        consolidate_crosswalks(2019)
        consolidate_crosswalks(2020)
    elif sys.argv[1] == options[1]:
        convert_geocorr_to_parquet()
    elif sys.argv[1] == options[2]:
        compare_geocorr_to_legacy()
    elif sys.argv[1] == options[3]:
        examine_crosswalks()
    elif sys.argv[1] == options[4]:
        list_crosswalks()
    else:
        print(usage_string)
        sys.exit(1)
