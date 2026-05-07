# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "typer>=0.21.1",
# ]
# ///

"""This script reformats the NHSN forecasting raw archive into the format
expected by our ETL pipeline.

First download the files from the forecasting-team-data bucket like this:

    aws --profile delphi-forecasting-team-data s3 cp "s3://forecasting-team-data/" "tools/nhsn_raw_data/bucket_data" --recursive --exclude "*" --include "nhsn_data_raw*"

Then run this script with `uv run tools/nhsn_cli.py --no-dry-run`.

Then copy to the appropriate bucket with

    aws s3 cp "tools/nhsn_raw_data/organized_data" "s3://localdev/nhsn/" --recursive

"""

import datetime
import glob
import gzip
import hashlib
import re
from collections import defaultdict
from pathlib import Path

import duckdb
import typer

app = typer.Typer()

DIR_PATH = "tools/nhsn_raw_data/bucket_data"
OUTPUT_DIR = "tools/nhsn_raw_data/organized_data"


@app.command()
def format_archive(dry_run: bool = True):
    for file in glob.glob(f"{DIR_PATH}/nhsn_data_raw*"):
        print(f"Processing file: {file}")
        match = re.search(r"nhsn_data_raw_([\d\_\.\-]+)(_prelim)?\.parquet", file)

        if not match:
            print(f"File {file} does not match expected pattern, skipping.")
            continue

        dt = datetime.datetime.strptime(match.group(1).split(".")[0], "%Y-%m-%d_%H-%M-%S")
        is_prelim = match.group(2) == "_prelim"

        dt_date = dt.strftime("%Y%m%d")
        dt_datetime = dt.strftime("%Y%m%dT%H%M%S")
        new_dir_path = Path(OUTPUT_DIR) / dt_date
        new_file_name = f"{'prelim' if is_prelim else 'main'}_{dt_datetime}.csv.gz"

        if not new_dir_path.exists():
            new_dir_path.mkdir(parents=True)

        new_file_path = new_dir_path / new_file_name

        if not dry_run:
            print(f"Converting file {file} to {new_file_path}")

            # 'weekendingdate' has an incorrectly labeled timezone, so ignore it
            query = f"""
            CREATE OR REPLACE TABLE raw AS (
                SELECT *
                REPLACE CASE
                    WHEN typeof(weekendingdate) = 'DATE' THEN weekendingdate
                    ELSE CAST(weekendingdate AT TIME ZONE 'UTC' AS DATE)
                END AS weekendingdate
                FROM '{file}'
            );
            COPY raw TO '{new_file_path}' (FORMAT CSV, COMPRESSION GZIP);
            """
            duckdb.sql(query)
        else:
            print(f"Dry run: would convert file {file} to {new_file_path}")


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
    data_dir: Path = Path(OUTPUT_DIR),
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
    data_dir: Path = Path(OUTPUT_DIR),
):
    """Check if jurisdiction keys are constant across all versions."""
    from collections import Counter

    if not data_dir.exists():
        print(f"Error: Directory not found: {data_dir}")
        raise typer.Exit(1)

    files = sorted(data_dir.glob("**/*.csv.gz"))
    if not files:
        print(f"No .csv.gz files found in {data_dir}")
        return

    print(f"Analyzing jurisdiction keys across {len(files)} versions\n")

    geo_sets: dict[str, set[str]] = {}
    for f in files:
        rows = duckdb.sql(f"SELECT DISTINCT jurisdiction FROM read_csv('{f}', auto_detect=true)").fetchall()
        geo_sets[f.name] = {row[0] for row in rows}

    all_geos = set().union(*geo_sets.values())
    constant_geos = set.intersection(*geo_sets.values())

    print(f"Total unique jurisdiction values seen: {len(all_geos)}")
    print(f"Present in ALL versions:               {len(constant_geos)}")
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
        print("No intermittent jurisdictions — all are present in every version.")

    print("\n--- Jurisdiction set changes over time ---")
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
        prev_geos_set = geos


if __name__ == "__main__":
    app()
