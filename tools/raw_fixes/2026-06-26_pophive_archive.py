# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "pandas",
#     "requests",
#     "typer",
# ]
# ///

"""CLI for fetching PopHIVE raw data and building epi-archive CSVs.

Historical: a one-time workflow, kept for reference; see tools/raw_fixes/README.md.

**Fetch all historical versions from GitHub** (timestamped CSV snapshots from
the PopHIVE/Ingest repo commit history, standardized into processed/):

    uv run tools/raw_fixes/2026-06-26_pophive_archive.py fetch --no-dry-run

**Build per-signal epi-archive CSVs:**

    uv run tools/raw_fixes/2026-06-26_pophive_archive.py build-archive --no-dry-run

Two archive rules, baked in to mirror what the bucket mirror already reflects:

  - Every downloaded file is deduplicated on (geography, age, time), keeping
    the first occurrence. Upstream files occasionally concatenate two
    overlapping revisions of the same series; this matches the dedup in
    include/sql/pophive/normalize_pophive_table.sql.
  - The archive is built from the latest file per day only. A second file on a
    given day is a correction (typically an upstream processing fix), so the
    latest timestamp supersedes earlier ones.
"""

import os
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
import typer

app = typer.Typer(help="Fetch PopHIVE raw data and build epi-archive CSVs.")

# --- CONFIGURATION ---

# Local Paths
PROJECT_DIR = Path(__file__).resolve().parents[1]  # tools/, where the data dirs live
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

# Key that must be unique within a single raw file. Mirrors NORMALIZED_KEY_COLUMNS
# in dags/delphi_pophive/utils/constants.py (pre-rename column names).
DEDUP_KEY_COLUMNS = ["geography", "age", "time"]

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

FILE_OUTPUT_TEMPLATE = "{metadata}{timestamp}.{ext}"
FILENAME_TS_RE = re.compile(r"pophive_cosmos_(\d{8}T\d{6})$")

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


def _dedup_rows(df: pd.DataFrame, filename: str) -> pd.DataFrame:
    """Drop duplicate (geography, age, time) rows, keeping the last occurrence.

    Upstream files occasionally concatenate two overlapping revisions of the
    same series. The later row is the current revision (it matches the next
    published snapshot ~89% of the time, vs the first, week-shifted, stale row);
    keep-last matches the dedup in normalize_pophive_table.sql so the archive
    agrees with what the ETL pipeline ingests.
    """
    key = [c for c in DEDUP_KEY_COLUMNS if c in df.columns]
    if len(key) != len(DEDUP_KEY_COLUMNS):
        print(f"  ! {filename}: missing key column(s) {set(DEDUP_KEY_COLUMNS) - set(key)}, skipping dedup")
        return df
    before = len(df)
    df = df.drop_duplicates(subset=key, keep="last")
    dropped = before - len(df)
    if dropped:
        print(f"  ! {filename}: dropped {dropped} duplicate {tuple(key)} row(s), kept last occurrence")
    return df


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

    df = _dedup_rows(df, filename)

    date_match = FILENAME_TS_RE.match(filename)
    date_str = date_match.group(1).split("T")[0]
    dest_path = dest_parent_path / date_str
    dest_path.mkdir(exist_ok=True, parents=True)
    df.to_csv(dest_path / f"{filename}.csv.gz", index=False, compression={"method": "gzip", "mtime": 0})


def _latest_processed_file_per_day() -> list[Path]:
    """Return one processed file per day — the latest timestamp wins.

    A second file on a given day is an upstream correction, so the latest
    timestamp supersedes earlier ones. Returns files sorted by date.
    """
    by_day: dict[str, tuple[str, Path]] = {}
    for csv_file in PROCESSED_OUTPUT_DIR.glob("**/*.csv.gz"):
        match = FILENAME_TS_RE.match(csv_file.stem.split(".")[0])
        if not match:
            continue
        ts = match.group(1)
        day = ts[:8]
        if day not in by_day or ts > by_day[day][0]:
            by_day[day] = (ts, csv_file)
    return [by_day[day][1] for day in sorted(by_day)]


def build_archive_csv(signal: str, age_group: str = "Total", dry_run: bool = True):
    frames = []
    files = _latest_processed_file_per_day()
    for csv_file in files:
        filename = csv_file.stem.split(".")[0]
        version = datetime.strptime(FILENAME_TS_RE.match(filename).group(1), "%Y%m%dT%H%M%S").date()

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
    if dry_run:
        print(
            f"  Dry run: would write {out_path.name} "
            f"({len(archive_df):,} rows, {archive_df['version'].nunique()} versions, {len(files)} day(s))"
        )
        return
    archive_df.to_csv(out_path, index=False, compression="gzip")
    print(f"  ✓ Archive: {out_path.name} ({len(archive_df):,} rows, {archive_df['version'].nunique()} versions)")


# --- FETCH RAW DATA FROM GITHUB ---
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


@app.command()
def fetch(dry_run: bool = True):
    """Fetch all historical PopHIVE versions from GitHub and standardize them.

    Uses the GitHub REST API to walk each file's commit history and downloads
    every version with a timestamp-based filename. Already-downloaded files are
    skipped. Each new file is standardized into processed/ and deduplicated on
    (geography, age, time). Defaults to a dry run; pass --no-dry-run to apply.
    """
    if not dry_run:
        GITHUB_DOWNLOAD_OUTPUT_DIR.mkdir(exist_ok=True, parents=True)
        PROCESSED_OUTPUT_DIR.mkdir(exist_ok=True, parents=True)

    for file_path in FILE_PATHS:
        print(f"Fetching commit history for {file_path}...")
        commits = get_file_commit_history(GITHUB_OWNER, GITHUB_REPO, file_path)
        print(f"Found {len(commits)} commits modifying this file")

        for i, commit in enumerate(commits, 1):
            sha = commit["sha"]
            commit_date = commit["commit"]["committer"]["date"]
            dt = datetime.fromisoformat(commit_date.replace("Z", "+00:00"))
            timestamp_str = dt.strftime("%Y%m%dT%H%M%S")

            output_filename = FILE_OUTPUT_TEMPLATE.format(
                metadata="pophive_cosmos_", timestamp=timestamp_str, ext="csv.gz"
            )
            output_path = GITHUB_DOWNLOAD_OUTPUT_DIR / output_filename

            if output_path.exists():
                print(f"[{i}/{len(commits)}] Skipping (exists): {output_filename}")
                continue

            if dry_run:
                print(f"[{i}/{len(commits)}] Dry run: would download {output_filename} (commit: {sha[:7]})")
                continue

            print(f"[{i}/{len(commits)}] Downloading: {output_filename} (commit: {sha[:7]})")
            try:
                content = download_file_at_commit(GITHUB_OWNER, GITHUB_REPO, file_path, sha)
                output_path.write_bytes(content)
                print(f"  ✓ Saved: {output_path}")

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

    downloaded_files = (
        sorted(GITHUB_DOWNLOAD_OUTPUT_DIR.glob("*.csv.gz")) if GITHUB_DOWNLOAD_OUTPUT_DIR.exists() else []
    )
    print("\nSummary:")
    print(f"  Downloaded files: {len(downloaded_files)}")
    if dry_run:
        print("\n[DRY RUN] No files were downloaded. Run with --no-dry-run to apply.")


@app.command()
def build_archive(dry_run: bool = True):
    """Build per-signal epi-archive CSVs from the latest processed file per day.

    Concatenates one file per day (latest timestamp wins) into a versioned
    archive of (geo_value, time_value, version, value) for each signal in
    ARCHIVE_SIGNALS. Defaults to a dry run; pass --no-dry-run to apply.
    """
    if not PROCESSED_OUTPUT_DIR.exists():
        print(f"No processed data at {PROCESSED_OUTPUT_DIR}. Run `fetch --no-dry-run` first.")
        raise typer.Exit(1)

    for signal in ARCHIVE_SIGNALS:
        build_archive_csv(signal, dry_run=dry_run)

    if dry_run:
        print("\n[DRY RUN] No archives were written. Run with --no-dry-run to apply.")


if __name__ == "__main__":
    app()
