# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "matplotlib",
#     "pandas",
#     "polars",
#     "pyarrow",
#     "requests",
#     "typer",
# ]
# ///

"""Pophive Archive CLI."""

import os
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests

# --- CONFIGURATION ---

# Local Paths
PROJECT_DIR = Path(__file__).parent
GITHUB_DOWNLOAD_OUTPUT_DIR = PROJECT_DIR / "github_archive"
PROCESSED_OUTPUT_DIR = PROJECT_DIR / "processed"

# Column standardization config
FINAL_COLUMNS = [
    "epic_pct_rsv",
    "epic_pct_flu",
    "epic_pct_covid",
    "epic_suppressed_flag_rsv",
    "epic_suppressed_flag_flu",
    "epic_suppressed_flag_covid",
]
INT_COLUMNS = ["epic_n_all_encounters_weekly", "epic_n_covid", "epic_n_flu", "epic_n_rsv"]
ARCHIVE_SIGNALS = ["epic_pct_covid", "epic_pct_flu", "epic_pct_rsv"]

FIPS_TO_GEO_VALUE = {
    "00": "us",
    "01": "al",
    "02": "ak",
    "04": "az",
    "05": "ar",
    "06": "ca",
    "08": "co",
    "09": "ct",
    "10": "de",
    "11": "dc",
    "12": "fl",
    "13": "ga",
    "15": "hi",
    "16": "id",
    "17": "il",
    "18": "in",
    "19": "ia",
    "20": "ks",
    "21": "ky",
    "22": "la",
    "23": "me",
    "24": "md",
    "25": "ma",
    "26": "mi",
    "27": "mn",
    "28": "ms",
    "29": "mo",
    "30": "mt",
    "31": "ne",
    "32": "nv",
    "33": "nh",
    "34": "nj",
    "35": "nm",
    "36": "ny",
    "37": "nc",
    "38": "nd",
    "39": "oh",
    "40": "ok",
    "41": "or",
    "42": "pa",
    "44": "ri",
    "45": "sc",
    "46": "sd",
    "47": "tn",
    "48": "tx",
    "49": "ut",
    "50": "vt",
    "51": "va",
    "53": "wa",
    "54": "wv",
    "55": "wi",
    "56": "wy",
}

FILE_INPUT_REGEX = r"([\w\d]+)(\d{8}|\d{8}T\d{6})\.(csv|parquet)$"
FILE_OUTPUT_TEMPLATE = "{metadata}{timestamp}.{ext}"

# Github Configuration
GITHUB_OWNER = "PopHIVE"
GITHUB_REPO = "Ingest"
FILE_PATHS = [
    "data/epic/standard/weekly.csv.gz",
    "data/epic_resp_infections/standard/weekly.csv.gz",
]
# Optional: for higher rate limits
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")


# --- COLUMN STANDARDIZATION ---


def rename_column_mapping(filename, columns):
    column_mapping = {}
    modify_columns = {}
    if filename in (
        "pophive_cosmos_20250711T195315",
        "pophive_cosmos_20250801T014425",
        "pophive_cosmos_20250809T030016",
        "pophive_cosmos_20250811T191622",
        "pophive_cosmos_20250812T014351",
        "pophive_cosmos_20250812T030811",
    ):
        column_mapping = {
            "n_all_encounters": "epic_n_all_encounters_weekly",
            "n_covid": "epic_n_covid",
            "n_flu": "epic_n_flu",
            "n_rsv": "epic_n_rsv",
        }
        existing_columns = list(column_mapping.values()) + columns
        modify_columns = {"ADD": list(set(FINAL_COLUMNS) - set(existing_columns))}
    elif filename in (
        "pophive_cosmos_20250819T114218",
        "pophive_cosmos_20250819T213458",
        "pophive_cosmos_20250820T183146",
        "pophive_cosmos_20250820T211912",
        "pophive_cosmos_20250821T031757",
        "pophive_cosmos_20250825T083957",
        "pophive_cosmos_20250829T153920",
        "pophive_cosmos_20250903T015540",
        "pophive_cosmos_20250903T021037",
        "pophive_cosmos_20250903T024434",
        "pophive_cosmos_20250903T025721",
        "pophive_cosmos_20250903T030946",
        "pophive_cosmos_20250903T035728",
        "pophive_cosmos_20250903T040814",
        "pophive_cosmos_20250904T083935",
        "pophive_cosmos_20250919T204633",
        "pophive_cosmos_20250922T084102",
        "pophive_cosmos_20250923T034835",
        "pophive_cosmos_20250924T144649",
        "pophive_cosmos_20250924T152757",
        "pophive_cosmos_20250925T083623",
        "pophive_cosmos_20250926T183135",
        "pophive_cosmos_20250929T084037",
        "pophive_cosmos_20251009T083758",
        "pophive_cosmos_20251017T164256",
        "pophive_cosmos_20251023T202228",
        "pophive_cosmos_20251023T211739",
        "pophive_cosmos_20251103T181918",
        "pophive_cosmos_20251106T084004",
    ):
        column_mapping = {"epic_n_all_encounters": "epic_n_all_encounters_weekly"}
        existing_columns = list(column_mapping.values()) + columns
        modify_columns = {
            "REMOVE": "epic_positive_rsv_tests_(%)",
            "ADD": list(set(FINAL_COLUMNS) - set(existing_columns)),
        }
    elif filename in ("pophive_cosmos_20250813T030059",):
        column_mapping = {
            "n_all_encounters": "epic_n_all_encounters_weekly",
            "n_covid": "epic_n_covid",
            "n_flu": "epic_n_flu",
            "n_rsv": "epic_n_rsv",
            "rsv_tests": "epic_rsv_tests",
            "n_rsv_tests": "epic_n_rsv_tests",
        }
        existing_columns = list(column_mapping.values()) + columns
        modify_columns = {
            "REMOVE": "positive_rsv_tests_(%)",
            "ADD": list(set(FINAL_COLUMNS) - set(existing_columns)),
        }
    elif filename in (
        "pophive_cosmos_20251231T024140",
        "pophive_cosmos_20251119T054416",
        "pophive_cosmos_20251113T083925",
        "pophive_cosmos_20251112T040934",
        "pophive_cosmos_20251110T084218",
        "pophive_cosmos_20251106T155452",
        "pophive_cosmos_20251106T134521",
        "pophive_cosmos_20251106T133545",
    ):
        modify_columns = {"REMOVE": "epic_positive_rsv_tests_(%)"}
    return column_mapping, modify_columns


def standardize_csv_columns(dest_parent_path, csv_file):
    df = pd.read_csv(csv_file, compression="gzip")
    filename = csv_file.stem.split(".")[0]
    existing_columns = list(df.columns)
    rename_columns, modify_columns = rename_column_mapping(filename, existing_columns)

    df.rename(columns=rename_columns, inplace=True)
    add_columns = modify_columns.get("ADD")
    if add_columns:
        for column in add_columns:
            df[column] = None
    remove_columns = modify_columns.get("REMOVE")
    if remove_columns:
        df.drop(columns=remove_columns, inplace=True)

    for int_column in INT_COLUMNS:
        df[int_column] = df[int_column].astype("Int64")

    date_match = re.match(r"pophive_cosmos_(\d{8}T\d{6})$", filename)
    date_str = date_match.group(1).split("T")[0]
    dest_path = dest_parent_path / date_str
    dest_path.mkdir(exist_ok=True, parents=True)
    df.to_csv(dest_path / f"{filename}.csv.gz", index=False, compression={"method": "gzip", "mtime": 0})


def build_archive_csv(signal: str, age_group: str = "Total"):
    frames = []
    for csv_file in sorted(PROCESSED_OUTPUT_DIR.glob("**/*.csv.gz")):
        filename = csv_file.stem.split(".")[0]
        date_match = re.match(r"pophive_cosmos_(\d{8}T\d{6})$", filename)
        if not date_match:
            continue
        version = datetime.strptime(date_match.group(1), "%Y%m%dT%H%M%S").date()

        try:
            df = pd.read_csv(
                csv_file,
                compression="gzip",
                usecols=["geography", "age", "time", signal],
                low_memory=False,
            )
        except ValueError:
            print(f"  ! Skipping {filename}: column '{signal}' not found")
            continue

        df = df[df["age"] == age_group][["geography", "time", signal]].copy()
        df = df[df["time"].astype(str).str.match(r"\d{4}-\d{2}-\d{2}")]
        df["geo_value"] = df["geography"].astype(str).str.zfill(2).map(FIPS_TO_GEO_VALUE)
        df["time_value"] = pd.to_datetime(df["time"]).dt.date
        df["version"] = version
        df["value"] = df[signal]
        frames.append(df[["geo_value", "time_value", "version", "value"]])

    if not frames:
        print(f"No processed files found for signal '{signal}'")
        return

    archive_df = (
        pd.concat(frames, ignore_index=True)
        .drop_duplicates(subset=["geo_value", "time_value", "version"], keep="last")
        .sort_values(["geo_value", "time_value", "version"])
    )

    out_path = PROCESSED_OUTPUT_DIR / f"{signal}_epi_archive.csv.gz"
    archive_df.to_csv(out_path, index=False, compression={"method": "gzip", "mtime": 0})
    print(f"  ✓ Archive: {out_path.name} ({len(archive_df):,} rows, {archive_df['version'].nunique()} versions)")


# --- FETCH NSSP RAW DATA FROM GITHUB ---
def get_file_commit_history(owner: str, repo: str, file_path: str) -> list[dict]:
    """Get all commits that modified a specific file."""
    url = f"https://api.github.com/repos/{owner}/{repo}/commits"
    params = {"path": file_path, "per_page": 100}
    headers = {}

    if GITHUB_TOKEN:
        headers["Authorization"] = f"token {GITHUB_TOKEN}"

    commits = []
    page = 1

    while True:
        params["page"] = page
        response = requests.get(url, params=params, headers=headers)
        response.raise_for_status()

        page_commits = response.json()
        if not page_commits:
            break

        commits.extend(page_commits)

        # Check if there are more pages
        if "next" not in response.links:
            break
        page += 1

    return commits


def download_file_at_commit(owner: str, repo: str, file_path: str, commit_sha: str) -> bytes:
    """Download file content at a specific commit."""
    url = f"https://api.github.com/repos/{owner}/{repo}/contents/{file_path}"
    params = {"ref": commit_sha}
    headers = {"Accept": "application/vnd.github.raw"}

    if GITHUB_TOKEN:
        headers["Authorization"] = f"token {GITHUB_TOKEN}"

    response = requests.get(url, params=params, headers=headers)
    response.raise_for_status()

    return response.content


def fetch_all_versions():
    """Fetch all historical versions of NSSP files from GitHub."""
    for file_path in FILE_PATHS:
        # Get commit history
        print(f"Fetching commit history for {file_path}...")
        commits = get_file_commit_history(GITHUB_OWNER, GITHUB_REPO, file_path)
        print(f"Found {len(commits)} commits modifying this file")

        # Download each version
        for i, commit in enumerate(commits, 1):
            sha = commit["sha"]
            commit_date = commit["commit"]["committer"]["date"]

            # Parse timestamp
            dt = datetime.fromisoformat(commit_date.replace("Z", "+00:00"))
            timestamp_str = dt.strftime("%Y%m%dT%H%M%S")

            # Create filename with timestamp
            output_filename = FILE_OUTPUT_TEMPLATE.format(
                metadata="pophive_cosmos_",
                timestamp=timestamp_str,
                ext="csv.gz",
            )
            output_path = GITHUB_DOWNLOAD_OUTPUT_DIR / output_filename

            # Skip if already downloaded
            if output_path.exists():
                print(f"[{i}/{len(commits)}] Skipping (exists): {output_filename}")
                continue

            print(f"[{i}/{len(commits)}] Downloading: {output_filename} (commit: {sha[:7]})")

            try:
                content = download_file_at_commit(GITHUB_OWNER, GITHUB_REPO, file_path, sha)

                output_path.write_bytes(content)
                print(f"  ✓ Saved: {output_path}")

                PROCESSED_OUTPUT_DIR.mkdir(exist_ok=True, parents=True)
                standardize_csv_columns(PROCESSED_OUTPUT_DIR, output_path)
                print(f"  ✓ Processed: {output_path.name}")

            except requests.HTTPError as e:
                if e.response.status_code == 404:
                    print(f"[{i}/{len(commits)}] Skipping (file not at this path/commit): {output_filename}")
                else:
                    print(f"  ✗ HTTP error downloading {output_filename}: {e}")
                continue
            except Exception as e:
                print(f"  ✗ Error downloading {output_filename}: {e}")
                continue


def fetch_github():
    """Fetch all historical versions of NSSP files from GitHub.

    Uses the GitHub REST API to get commit history for specific files and downloads
    each version with a timestamp-based filename.
    """
    GITHUB_DOWNLOAD_OUTPUT_DIR.mkdir(exist_ok=True, parents=True)

    fetch_all_versions()

    # Metadata summary
    downloaded_files = sorted(GITHUB_DOWNLOAD_OUTPUT_DIR.glob("*.*"))
    csv_files = [f for f in downloaded_files if f.suffix == ".csv"]
    parquet_files = [f for f in downloaded_files if f.suffix == ".parquet"]

    print(f"\nSummary:")
    print(f"  CSV files: {len(csv_files)}")
    print(f"  Parquet files: {len(parquet_files)}")
    print(f"  Total: {len(downloaded_files)}")


if __name__ == "__main__":
    fetch_github()
    print("\nBuilding epi_archive CSVs...")
    for signal in ARCHIVE_SIGNALS:
        build_archive_csv(signal)
