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
"""NSSP Archive CLI.

This script provides commands to fetch, process, and analyze NSSP raw data files
from the COVID-19 Forecast Hub GitHub repository.

See `uv run tools/nssp_cli.py --help` for available commands.
See README.md for more details.
"""

import gzip
import hashlib
import json
import os
import shutil
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl
import requests
import typer

app = typer.Typer()

# --- CONFIGURATION ---

# Local Paths
PROJECT_DIR = Path(__file__).parent
OUTPUT_DIR = PROJECT_DIR / "nssp_raw_data"
PROD_ARCHIVE_DIR = OUTPUT_DIR / "prod_archive"
GITHUB_DOWNLOAD_OUTPUT_DIR = OUTPUT_DIR / "github_archive"
GITHUB_PROCESSED_OUTPUT_DIR = OUTPUT_DIR / "nssp_github"
PROD_PROCESSED_OUTPUT_DIR = OUTPUT_DIR / "nssp"
JOINED_ARCHIVE_DIR = OUTPUT_DIR / "nssp_joined"
# Data Processing Configuration
SCHEMA_OVERRIDES = {"hsa_nci_id": pl.Utf8, "fips": pl.Utf8, "county": pl.Utf8, "hsa": pl.Utf8}

FILE_INPUT_REGEX = r"([\w\d]+)(\d{8}|\d{8}T\d{6})\.(csv|parquet)$"
FILE_OUTPUT_TEMPLATE = "{metadata}{timestamp}.{ext}"

# Github Configuration
GITHUB_OWNER = "CDCgov"
GITHUB_REPO = "covid19-forecast-hub"
FILE_PATHS = [
    "auxiliary-data/nssp-raw-data/latest.csv",
    "auxiliary-data/nssp-raw-data/latest.parquet",
]
# Optional: for higher rate limits
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")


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

        # Determine file extension
        file_ext = Path(file_path).suffix

        # Download each version
        for i, commit in enumerate(commits, 1):
            sha = commit["sha"]
            commit_date = commit["commit"]["committer"]["date"]

            # Parse timestamp
            dt = datetime.fromisoformat(commit_date.replace("Z", "+00:00"))
            timestamp_str = dt.strftime("%Y%m%dT%H%M%S")

            # Create filename with timestamp
            output_filename = FILE_OUTPUT_TEMPLATE.format(
                metadata="github_",
                timestamp=timestamp_str,
                ext=file_ext.lstrip("."),
            )
            output_path = GITHUB_DOWNLOAD_OUTPUT_DIR / output_filename

            # Skip if already downloaded
            if output_path.exists():
                print(f"[{i}/{len(commits)}] Skipping (exists): {output_filename}")
                continue

            print(f"[{i}/{len(commits)}] Downloading: {output_filename} (commit: {sha[:7]})")

            try:
                content = download_file_at_commit(GITHUB_OWNER, GITHUB_REPO, file_path, sha)

                # Save to file
                output_path.write_bytes(content)
                print(f"  ✓ Saved: {output_path}")

            except Exception as e:
                print(f"  ✗ Error downloading {output_filename}: {e}")
                continue


@app.command()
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


# --- PROCESS DOWNLOADED NSSP RAW DATA FILES ---


def _extract_date_and_timestamp(file_path: Path, add_time_component: bool) -> tuple[str, str]:
    """Extract date and timestamp from filename.

    Args:
        file_path: Path to the input file
        add_time_component: If True, adds T090000 to filenames that only have dates

    Returns:
        Tuple of (date_str, timestamp_str)
    """
    # Get base name without extension
    if file_path.suffix == ".gz":
        # Handle .csv.gz files
        base_name = file_path.name.replace(".csv.gz", "")
    else:
        # Handle .csv and .parquet files
        base_name = file_path.stem

    if add_time_component:
        # Extract date from filename (e.g., 20240418 -> 20240418)
        date_str = base_name
        timestamp_str = f"{date_str}T090000"
    else:
        # Extract timestamp from filename (e.g., github_20250924T161732 -> 20250924T161732)
        # Remove any known prefixes
        for prefix in ["github_", "socrata_", "pull_data_"]:
            if base_name.startswith(prefix):
                timestamp_str = base_name.replace(prefix, "", 1)
                break
        else:
            timestamp_str = base_name
        date_str = timestamp_str[:8]

    return date_str, timestamp_str


def _process_csv_file(input_path: Path, output_path: Path) -> bool:
    """Process a CSV file: read, clean, compress, and write.

    Returns:
        True if successful, False otherwise
    """
    df = pl.read_csv(input_path, schema_overrides=SCHEMA_OVERRIDES)
    if "BuildNumber" in df.columns:
        print(f"  Dropping 'BuildNumber' column from {input_path.name}")
        df = df.drop("BuildNumber")
    # Use Pandas because Polars does not yet support writing compressed CSV
    # https://github.com/pola-rs/polars/issues/13227
    df.to_pandas().to_csv(output_path, index=False, compression="gzip")
    return True


def _process_csv_gz_file(input_path: Path, output_path: Path) -> bool:
    """Process a CSV.GZ file: just copy it (already compressed).

    Returns:
        True if successful, False otherwise
    """
    shutil.copy2(input_path, output_path)
    return True


def _process_parquet_file(input_path: Path, output_path: Path) -> bool:
    """Process a Parquet file: read, clean, and write as compressed CSV.

    Returns:
        True if successful, False otherwise
    """
    df = pl.read_parquet(input_path)
    if "BuildNumber" in df.columns:
        print(f"  Dropping 'BuildNumber' column from {input_path.name}")
        df = df.drop("BuildNumber")
    # Use Pandas because Polars does not yet support writing compressed CSV
    # https://github.com/pola-rs/polars/issues/13227
    df.to_pandas().to_csv(output_path, index=False, compression="gzip")
    return True


def process_archive(input_dir: Path, output_dir: Path, add_time_component: bool = False, prefix: str = "pull_data_"):
    """Process all files in input directory (convert to csv.gz, ensure consistent schema).

    - Converts CSV/Parquet files to compressed CSV (.csv.gz)
    - Copies CSV.GZ files directly (already compressed)
    - Ensures consistent schema by dropping unwanted columns (e.g., BuildNumber) for CSV/Parquet
    - Appends a time component (T090000) to filenames that only have dates (for prod files)
    - Organizes output files into date-based subdirectories (e.g., output_dir/20240418/socrata_20240418T090000.csv.gz)

    Args:
        input_dir: Directory containing raw CSV/CSV.GZ/Parquet files
        output_dir: Base directory for processed files (files will be in date subdirectories)
        add_time_component: If True, adds T090000 to filenames that only have dates (for prod files)
        prefix: Prefix for output filenames (e.g., "github_", "socrata_")
    """
    output_dir.mkdir(exist_ok=True, parents=True)

    if not input_dir.exists():
        print(f"Error: Input directory not found: {input_dir}")
        return

    # Get all files with supported extensions
    all_files = []
    for pattern in ["*.csv", "*.csv.gz", "*.parquet"]:
        all_files.extend(input_dir.glob(pattern))

    # Sort files for consistent processing order
    all_files = sorted(all_files)

    if not all_files:
        print(f"No CSV, CSV.GZ, or Parquet files found in {input_dir}")
        return

    # Count files by type
    csv_count = sum(1 for f in all_files if f.suffix == ".csv" and not f.name.endswith(".csv.gz"))
    csv_gz_count = sum(1 for f in all_files if f.name.endswith(".csv.gz"))
    parquet_count = sum(1 for f in all_files if f.suffix == ".parquet")

    print(f"Found {csv_count} CSV files, {csv_gz_count} CSV.GZ files, and {parquet_count} Parquet files")
    print(f"\n{'=' * 60}")

    # Process all files
    print("Processing files...")
    for i, input_path in enumerate(all_files, 1):
        # Extract date and timestamp
        date_str, timestamp_str = _extract_date_and_timestamp(input_path, add_time_component)

        # Create date-based subdirectory
        date_subdir = output_dir / date_str
        date_subdir.mkdir(exist_ok=True, parents=True)

        # Create output path
        output_filename = f"{prefix}{timestamp_str}.csv.gz"
        output_path = date_subdir / output_filename

        # Skip if already processed
        if output_path.exists():
            print(f"[{i}/{len(all_files)}] Skipping (exists): {date_str}/{output_filename}")
            continue

        # Determine file type and action
        if input_path.name.endswith(".csv.gz"):
            action = "Copying"
            processor = _process_csv_gz_file
        elif input_path.suffix == ".csv":
            action = "Processing"
            processor = _process_csv_file
        elif input_path.suffix == ".parquet":
            action = "Processing"
            processor = _process_parquet_file
        else:
            print(f"[{i}/{len(all_files)}] Skipping (unsupported): {input_path.name}")
            continue

        print(f"[{i}/{len(all_files)}] {action}: {input_path.name} -> {date_str}/{output_filename}")

        # Process the file
        try:
            processor(input_path, output_path)
        except Exception as e:
            print(f"  ✗ Error: {e}")

    print(f"\n{'=' * 60}")
    print("Processing complete!")

    # Summary
    processed_files = sorted(output_dir.glob("**/*.csv.gz"))
    print(f"\nSummary:")
    print(f"  Processed files: {len(processed_files)}")
    print(f"  Output directory: {output_dir}")

    if processed_files:
        print(f"\nDate range:")
        # Extract timestamps by removing known prefixes
        dates = []
        for f in processed_files:
            timestamp = f.stem.replace(".csv", "")
            for p in ["github_", "socrata_", "pull_data_"]:
                timestamp = timestamp.replace(p, "")
            dates.append(timestamp)
        print(f"  First: {min(dates)}")
        print(f"  Last: {max(dates)}")


# --- COMBINE PROD AND GITHUB NSSP RAW DATA FILES ---


@app.command()
def combine_archives():
    """Build a joined archive of all processed NSSP raw data files.

    Combines files from both prod and github processed directories into a single
    joined archive, maintaining the date-based subdirectory structure. Files with
    the same date will be placed in the same subdirectory.
    """
    JOINED_ARCHIVE_DIR.mkdir(exist_ok=True, parents=True)

    # Get all processed files from both sources
    prod_files = sorted(PROD_PROCESSED_OUTPUT_DIR.glob("**/*.csv.gz")) if PROD_PROCESSED_OUTPUT_DIR.exists() else []
    github_files = (
        sorted(GITHUB_PROCESSED_OUTPUT_DIR.glob("**/*.csv.gz")) if GITHUB_PROCESSED_OUTPUT_DIR.exists() else []
    )

    all_files = prod_files + github_files

    if not all_files:
        print("No processed files found to combine.")
        return

    print(f"Found {len(prod_files)} prod files and {len(github_files)} github files")
    print(f"\n{'=' * 60}")

    # Copy all files maintaining date-based subdirectory structure
    for i, input_path in enumerate(all_files, 1):
        # Extract date from parent directory name (e.g., nssp/20240418/file.csv.gz -> 20240418)
        date_str = input_path.parent.name

        # Create date subdirectory in joined archive
        date_subdir = JOINED_ARCHIVE_DIR / date_str
        date_subdir.mkdir(exist_ok=True, parents=True)

        output_path = date_subdir / input_path.name

        # Skip if already exists
        if output_path.exists():
            print(f"[{i}/{len(all_files)}] Skipping (exists): {date_str}/{input_path.name}")
            continue

        shutil.copy2(input_path, output_path)
        print(
            f"[{i}/{len(all_files)}] Copied: {input_path.parent.parent.name}/{date_str}/{input_path.name} -> {date_str}/{input_path.name}"
        )

    print(f"\n{'=' * 60}")
    print("Combining complete!")

    # Summary
    combined_files = sorted(JOINED_ARCHIVE_DIR.glob("**/*.csv.gz"))
    print(f"\nSummary:")
    print(f"  Combined files: {len(combined_files)}")
    print(f"  Output directory: {JOINED_ARCHIVE_DIR}")

    if combined_files:
        dates = [f.parent.name for f in combined_files]
        print(f"\nDate range:")
        print(f"  First: {min(set(dates))}")
        print(f"  Last: {max(set(dates))}")


@app.command()
def do_all():
    """Fetch, process, and combine NSSP raw data files into a joined archive."""
    fetch_github()
    process_archive(GITHUB_DOWNLOAD_OUTPUT_DIR, GITHUB_PROCESSED_OUTPUT_DIR, add_time_component=False, prefix="github_")
    process_archive(PROD_ARCHIVE_DIR, PROD_PROCESSED_OUTPUT_DIR, add_time_component=True, prefix="socrata_")
    combine_archives()


# --- ANALYZE NSSP RAW DATA FILES ---


def get_csv_gz_files(data_dir: Path) -> list[Path]:
    """Get all CSV.gz files excluding secondary files."""
    files = []
    for file_path in data_dir.glob("**/*.csv.gz"):
        if "_secondary" not in file_path.name:
            files.append(file_path)
    return sorted(files)


def get_data_info(file_path: Path) -> tuple[int, dict, list]:
    """Load data into dataframe and filter out non-numeric rows."""
    # Read full file
    df = pl.read_csv(file_path, schema_overrides=SCHEMA_OVERRIDES)
    # Filter out rows with non-numeric percent_visits_covid
    df = df.filter(
        pl.col("percent_visits_covid").cast(pl.Float64, strict=False).is_not_null(),
        pl.col("geography").is_not_null(),
        pl.col("week_end").is_not_null(),
    )
    sorted_cols = sorted(df.columns)
    schema = {col: str(df.schema[col]) for col in sorted_cols}
    return len(df), schema, sorted_cols


def analyze_files(data_dir: Path) -> dict[str, dict]:
    """Analyze all CSV.gz files for row counts and schema changes."""
    print(f"Analyzing NSSP data files in {data_dir}...")
    files = get_csv_gz_files(data_dir)

    print(f"Found {len(files)} CSV.gz files to analyze...")

    file_metadata = {}
    for file_path in files:
        timestamp_str = _extract_date_and_timestamp(file_path, add_time_component=False)[1]
        if timestamp_str is None:
            print(f"Skipping file with unparseable date: {file_path.name}")
            continue

        print(f"Processing {file_path.name}...")

        # Get row count, schema, and columns
        try:
            row_count, schema, columns = get_data_info(file_path)
        except Exception as e:
            print(f"Error processing {file_path}: {e}")
            continue

        if schema is None:
            continue

        file_metadata[timestamp_str] = {
            "file_path": str(file_path),
            "row_count": row_count,
            "schema": schema,
            "columns": columns,
        }

    return file_metadata


def plot_row_counts(file_metadata: dict):
    """Create a time series plot of row counts."""
    # Create DataFrame for easier plotting
    dates = [datetime.strptime(date, "%Y%m%dT%H%M%S") for date in file_metadata.keys()]
    row_counts = [file_metadata[date]["row_count"] for date in file_metadata.keys()]
    df = pl.DataFrame({"date": dates, "row_count": row_counts}).sort("date")

    plt.figure(figsize=(20, 6))
    plt.plot(df["date"], df["row_count"], marker="o", linewidth=2, markersize=4)
    plt.title("NSSP Data (Non-Null) Row Counts Over Time")
    plt.xlabel("Date")
    plt.ylabel("Row Count")
    plt.xticks(rotation=45)
    plt.grid(True, alpha=0.3)
    plt.tight_layout()

    # Save plot
    output_path = OUTPUT_DIR / "nssp_row_counts.png"
    plt.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.show()

    print(f"Row count plot saved to {output_path}")

    # Print summary statistics
    print(f"\nRow Count Summary:")
    print(f"  Min: {min(row_counts):,}")
    print(f"  Max: {max(row_counts):,}")
    print(f"  Mean: {sum(row_counts) / len(row_counts):,.0f}")


def analyze_column_set_changes(file_metadata: dict):
    """Analyze column set changes over time (column names only)."""
    print("Analyzing column sets...")

    # Track unique column sets
    unique_column_sets = {}

    for date_str in sorted(file_metadata.keys()):
        columns = file_metadata[date_str]["columns"]

        # Create a signature for this column set
        column_set_sig = tuple(columns)

        if column_set_sig not in unique_column_sets:
            unique_column_sets[column_set_sig] = {"first_seen": date_str, "columns": columns, "count": 1}
        else:
            unique_column_sets[column_set_sig]["count"] += 1

    print(f"Found {len(unique_column_sets)} unique column sets across {len(file_metadata)} files")

    # Save column set analysis
    output_path = OUTPUT_DIR / "nssp_column_set_analysis.json"
    with open(output_path, "w") as f:
        json.dump(
            {
                "analysis_date": datetime.now().isoformat(),
                "unique_column_sets": len(unique_column_sets),
                "column_sets (sorted)": {info["first_seen"]: info["columns"] for info in unique_column_sets.values()},
            },
            f,
            indent=2,
        )

    print(f"\nColumn set analysis saved to {output_path}")


def analyze_schema_changes(file_metadata: dict):
    """Analyze schema changes over time (column names and types)."""
    print("Analyzing schemas...")

    # Track unique schemas
    unique_schemas = {}

    for date_str in sorted(file_metadata.keys()):
        schema = file_metadata[date_str]["schema"]
        file_path = file_metadata[date_str]["file_path"]

        # Create a signature for this schema
        schema_sig = json.dumps(schema, sort_keys=True)

        if schema_sig not in unique_schemas:
            unique_schemas[schema_sig] = {
                "first_seen": date_str,
                "schema": schema,
                "count": 1,
                "first_file_path": file_path,
            }
        else:
            unique_schemas[schema_sig]["count"] += 1

    print(f"Found {len(unique_schemas)} unique schemas across {len(file_metadata)} files")

    # Create directory for unique schema files
    unique_schema_dir = OUTPUT_DIR / "unique_schema_files"
    unique_schema_dir.mkdir(exist_ok=True, parents=True)

    # Copy first instance of each unique schema
    print(f"\nCopying first instance of each unique schema to {unique_schema_dir}")
    for i, (schema_sig, info) in enumerate(unique_schemas.items(), 1):
        source_path = Path(info["first_file_path"])
        if source_path.exists():
            # Use the original filename
            dest_path = unique_schema_dir / source_path.name
            shutil.copy2(source_path, dest_path)
            print(f"  [{i}/{len(unique_schemas)}] Copied: {source_path.name} (first seen: {info['first_seen']})")
        else:
            print(f"  [{i}/{len(unique_schemas)}] Skipping: {source_path.name} (file not found)")

    # Save schema analysis
    output_path = OUTPUT_DIR / "nssp_schema_analysis.json"
    with open(output_path, "w") as f:
        json.dump(
            {
                "analysis_date": datetime.now().isoformat(),
                "unique_schemas": len(unique_schemas),
                "schemas": {
                    info["first_seen"]: {
                        "schema": info["schema"],
                        "file_path": info["first_file_path"],
                    }
                    for info in unique_schemas.values()
                },
            },
            f,
            indent=2,
        )

    print(f"\nSchema analysis saved to {output_path}")


@app.command()
def analyze_nssp(data_dir: Path = JOINED_ARCHIVE_DIR):
    """Analyze column and schema changes, produce a time series plot of the row counts, and more."""
    print("Starting NSSP data analysis...")

    if not data_dir.exists():
        print(f"Error: NSSP data directory not found at {data_dir}")
        return

    # Analyze files
    file_metadata = analyze_files(data_dir)

    if not file_metadata:
        print("No valid files found to analyze.")
        return

    # Plot row counts over time
    plot_row_counts(file_metadata)

    # Analyze column set changes
    analyze_column_set_changes(file_metadata)

    # Analyze schema changes
    analyze_schema_changes(file_metadata)

    print("\nAnalysis complete!")


@app.command()
def create_test_files():
    """Copy the unique schema files to the test data directory for testing.

    Copies files to date-based subdirectories (e.g., tests/data/nssp/20241108/pull_data_20241108T090000.csv.gz).
    """
    unique_schema_dir = OUTPUT_DIR / "unique_schema_files"
    common_path = PROJECT_DIR.parent / "tests" / "data" / "full"
    test_data_dir = common_path / "nssp"

    if not unique_schema_dir.exists():
        print(f"Error: Unique schema directory not found at {unique_schema_dir}")
        return

    test_data_dir.mkdir(exist_ok=True, parents=True)

    for file_path in unique_schema_dir.glob("*.csv.gz"):
        # Extract date from filename (e.g., pull_data_20241108T090000.csv.gz -> 20241108)
        date_str, _ = _extract_date_and_timestamp(file_path, add_time_component=False)

        # Copy to nssp directory
        dir_path = test_data_dir / date_str
        dir_path.mkdir(exist_ok=True, parents=True)
        dest_path = dir_path / file_path.name
        shutil.copy2(file_path, dest_path)
        print(f"Copied: {file_path.name} -> {dest_path.relative_to(PROJECT_DIR.parent)}")


def _compute_content_hash(file_path: Path) -> str:
    """Compute SHA-256 hash of the uncompressed content of a gzipped file."""
    sha256 = hashlib.sha256()
    with gzip.open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            sha256.update(chunk)
    return sha256.hexdigest()


def _extract_date_from_path(file_path: Path) -> str:
    """Extract YYYYMMDD date from the parent directory name."""
    return file_path.parent.name


@app.command()
def dedup(
    data_dir: Path = JOINED_ARCHIVE_DIR,
    dry_run: bool = typer.Option(True, help="If True, only print what would be deleted without actually deleting."),
):
    """Remove duplicate files, keeping only the earliest version.

    Since we stitched together the archive above from multiple sources, some
    snapshots might end up time-traveling forward, which can break the actual
    observed values. This script ensures this doesn't happen by removing
    duplicate files with identical content, keeping only the earliest one.

    Finds all .csv.gz files, computes their content hash, and for files with
    identical content, keeps only the one from the earliest date (based on
    the YYYYMMDD parent directory name).
    """
    if not data_dir.exists():
        print(f"Error: Directory not found: {data_dir}")
        raise typer.Exit(1)

    # Find all csv.gz files
    files = sorted(data_dir.glob("**/*.csv.gz"))
    if not files:
        print(f"No .csv.gz files found in {data_dir}")
        return

    print(f"Found {len(files)} files to analyze...")

    # Compute hashes and group by hash
    hash_to_files: dict[str, list[Path]] = defaultdict(list)
    for i, file_path in enumerate(files, 1):
        print(f"[{i}/{len(files)}] Hashing: {file_path.relative_to(data_dir)}")
        content_hash = _compute_content_hash(file_path)
        hash_to_files[content_hash].append(file_path)

    # Find duplicates
    duplicates_found = 0
    files_to_delete: list[Path] = []

    for content_hash, file_list in hash_to_files.items():
        if len(file_list) > 1:
            # Sort by date (YYYYMMDD from parent directory), keep earliest
            sorted_files = sorted(file_list, key=lambda f: _extract_date_from_path(f))
            keep_file = sorted_files[0]
            delete_files = sorted_files[1:]

            duplicates_found += 1
            print(f"\nDuplicate set (hash: {content_hash[:12]}...):")
            print(f"  Keep:   {keep_file.relative_to(data_dir)}")
            for df in delete_files:
                print(f"  Delete: {df.relative_to(data_dir)}")
                files_to_delete.append(df)

    print(f"\n{'=' * 60}")
    print(f"Summary:")
    print(f"  Total files: {len(files)}")
    print(f"  Unique files: {len(hash_to_files)}")
    print(f"  Duplicate sets: {duplicates_found}")
    print(f"  Files to delete: {len(files_to_delete)}")

    if not files_to_delete:
        print("\nNo duplicates found.")
        return

    if dry_run:
        print("\n[DRY RUN] No files were deleted. Run with --no-dry-run to delete.")
    else:
        print(f"\nDeleting {len(files_to_delete)} duplicate files...")
        for file_path in files_to_delete:
            file_path.unlink()
            print(f"  Deleted: {file_path.relative_to(data_dir)}")

        # Clean up empty directories
        for dir_path in sorted(data_dir.glob("**/"), reverse=True):
            if dir_path.is_dir() and not any(dir_path.iterdir()):
                dir_path.rmdir()
                print(f"  Removed empty directory: {dir_path.relative_to(data_dir)}")

        print("\nDeduplication complete!")


@app.command()
def geo_stability(
    data_dir: Path = JOINED_ARCHIVE_DIR,
):
    """Check if geography keys are constant across all versions.

    Loads each version, extracts unique geography values, and reports which
    geos are always present vs intermittent, plus when the set changes.
    """
    from collections import Counter

    if not data_dir.exists():
        print(f"Error: Directory not found: {data_dir}")
        raise typer.Exit(1)

    files = get_csv_gz_files(data_dir)
    if not files:
        print(f"No CSV.gz files found in {data_dir}")
        return

    print(f"Analyzing geography keys across {len(files)} versions\n")

    geo_sets: dict[str, set[str]] = {}
    for f in files:
        df = pl.read_csv(f, columns=["geography"])
        geo_sets[f.name] = set(df["geography"].unique().to_list())

    all_geos = set().union(*geo_sets.values())
    constant_geos = set.intersection(*geo_sets.values())

    print(f"Total unique geo values seen: {len(all_geos)}")
    print(f"Present in ALL versions:      {len(constant_geos)}")
    print()

    presence: Counter[str] = Counter()
    for geos in geo_sets.values():
        for g in geos:
            presence[g] += 1

    n_files = len(files)
    always = sorted(g for g, c in presence.items() if c == n_files)
    intermittent = sorted(
        ((g, c) for g, c in presence.items() if c < n_files),
        key=lambda x: (-x[1], x[0]),
    )

    print(f"Always present ({len(always)}):")
    for g in always:
        print(f"  {g}")
    print()

    if intermittent:
        print(f"Intermittent ({len(intermittent)}):")
        for g, c in intermittent:
            pct = c / n_files * 100
            print(f"  {g}: {c}/{n_files} versions ({pct:.0f}%)")
    else:
        print("No intermittent geos — all are present in every version.")

    print("\n--- Geo set changes over time ---")
    prev_name = None
    prev_geos_set = None
    for name in sorted(geo_sets):
        geos = geo_sets[name]
        if prev_geos_set is not None:
            added = geos - prev_geos_set
            removed = prev_geos_set - geos
            if added or removed:
                parts = [f"{name}:"]
                if added:
                    parts.append(f"+{len(added)} added={sorted(added)}")
                if removed:
                    parts.append(f"-{len(removed)} removed={sorted(removed)}")
                print("  ".join(parts))
        prev_name = name
        prev_geos_set = geos


if __name__ == "__main__":
    app()
