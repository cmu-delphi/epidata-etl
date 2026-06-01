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

import csv
import hashlib
import json
import multiprocessing
import os
import re
import shutil
import subprocess
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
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
COVIDCAST_BACKUP_DIR = OUTPUT_DIR / "covidcast_indicators_backup"
GITHUB_DOWNLOAD_OUTPUT_DIR = OUTPUT_DIR / "github_archive"
ORGANIZED_DATA_DIR = OUTPUT_DIR / "organized_data"
MANIFEST_PATH = OUTPUT_DIR / "manifest.csv"

S3_BUCKETS = {
    "development": "delphi-forecasting-s3-development",
    "production": "delphi-forecasting-s3-production",
}
S3_NSSP_PREFIX = "nssp/"
S3_LOCAL_BUCKET = "localdev"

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


# --- FORMAT COMMANDS ---


def _get_columns(f: Path) -> frozenset[str]:
    if f.suffix == ".parquet":
        return frozenset(pl.read_parquet(f, n_rows=0).columns)
    return frozenset(pl.read_csv(f, n_rows=0, null_values=["NA"], schema_overrides=SCHEMA_OVERRIDES).columns)


def _compute_common_hash(f: Path, cols: list[str]) -> str:
    """Hash the sorted content of cols in f, for duplicate detection.

    Normalises numeric-looking String columns to Float64 before sorting so that
    sources which store Socrata values as strings (covidcast parquet) hash
    identically to sources that infer numeric types (prod csv.gz).
    """
    if f.suffix == ".parquet":
        df = pl.read_parquet(f, columns=cols)
    else:
        df = pl.read_csv(f, columns=cols, null_values=["NA"], schema_overrides=SCHEMA_OVERRIDES)
    casts = {}
    for col in df.columns:
        if df[col].dtype == pl.Utf8 and col not in SCHEMA_OVERRIDES:
            cast_col = df[col].cast(pl.Float64, strict=False)
            if cast_col.null_count() == df[col].null_count():
                casts[col] = cast_col
    if casts:
        df = df.with_columns(**casts)
    df = df.select(cols).sort(cols)
    sha = hashlib.sha256()
    for row in df.iter_rows():
        sha.update("|".join("" if v is None else str(v) for v in row).encode())
        sha.update(b"\n")
    return sha.hexdigest()


def _hash_task(task: tuple[Path, list[str]]) -> tuple[Path, str]:
    f, cols = task
    return f, _compute_common_hash(f, cols)


def _extract_date_from_path(file_path: Path) -> str:
    """Extract YYYYMMDD date from the parent directory name."""
    return file_path.parent.name


def _load_source_map() -> dict[str, str]:
    if not MANIFEST_PATH.exists():
        print("Warning: manifest.csv not found; source annotations will be unavailable.")
        return {}
    with MANIFEST_PATH.open(newline="") as fh:
        return {row["path"]: row["source"] for row in csv.DictReader(fh)}


def _append_manifest(output_path: Path, source: str) -> None:
    rel = output_path.relative_to(ORGANIZED_DATA_DIR)
    date = output_path.parent.name
    kind = output_path.name.split("_")[0]
    write_header = not MANIFEST_PATH.exists()
    with MANIFEST_PATH.open("a", newline="") as fh:
        writer = csv.writer(fh)
        if write_header:
            writer.writerow(["path", "source", "date", "type"])
        writer.writerow([rel, source, date, kind])


def _convert_socrata_file(task: tuple[Path, Path]) -> str:
    src, dst = task
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.suffix == ".parquet":
        df = pl.read_parquet(src)
        tz_cols = [c for c, d in df.schema.items() if isinstance(d, pl.Datetime) and d.time_zone]
        if tz_cols:
            df = df.with_columns(pl.col(c).dt.convert_time_zone("UTC").dt.replace_time_zone(None) for c in tz_cols)
        df.write_parquet(dst)
    else:
        shutil.copy2(src, dst)
    return f"Converted {src.name} -> {dst.name}"


def _format_socrata_archive(src_dir: Path, source: str, dry_run: bool) -> None:
    """Shared conversion logic for prod and covidcast-indicators archives."""
    tasks: list[tuple[Path, Path]] = []

    for file in sorted(src_dir.glob("*")):
        match = re.search(r"^(\d{8})(_secondary)?(_prelim)?\.(csv\.gz|parquet)$", file.name)
        if not match:
            print(f"Skipping unrecognised file: {file.name}")
            continue
        dt_date = match.group(1)
        secondary_suffix = "_secondary" if match.group(2) else ""
        ext = ".parquet" if match.group(4) == "parquet" else ".csv.gz"
        new_dir = ORGANIZED_DATA_DIR / dt_date
        new_file = new_dir / f"socrata_{dt_date}T090000{secondary_suffix}{ext}"

        if dry_run:
            print(f"Dry run: would convert {file.name} -> {new_file}")
            continue

        if new_file.exists():
            cols = sorted(_get_columns(file) & _get_columns(new_file))
            if _compute_common_hash(file, cols) == _compute_common_hash(new_file, cols):
                print(f"Skipping {file.name}: identical content already at {new_file.name}")
                continue
            print(f"Warning: {file.name} conflicts with existing {new_file.name}; writing with later timestamp")
            for ii in range(1, 3600):
                total = 9 * 3600 + ii
                new_file = (
                    new_dir
                    / f"socrata_{dt_date}T{total // 3600:02d}{(total % 3600) // 60:02d}{total % 60:02d}{secondary_suffix}{ext}"
                )
                if not new_file.exists():
                    break

        tasks.append((file, new_file))

    if dry_run or not tasks:
        return

    print(f"Converting {len(tasks)} files...")
    with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
        futures = {pool.submit(_convert_socrata_file, task): task for task in tasks}
        for future in as_completed(futures):
            src, dst = futures[future]
            print(future.result())
            _append_manifest(dst, source)


@app.command()
def process_prod(
    prod_dir: Path = PROD_ARCHIVE_DIR,
    dry_run: bool = True,
):
    """Convert prod-server backup files into the organized_data layout.

    Files are named YYYYMMDD[_prelim].{csv.gz,parquet}; secondary files are skipped.
    """
    if not prod_dir.exists():
        print(f"Error: Directory not found: {prod_dir}")
        raise typer.Exit(1)
    _format_socrata_archive(prod_dir, "prod", dry_run)


@app.command()
def process_covidcast_indicators(
    covidcast_dir: Path = COVIDCAST_BACKUP_DIR,
    dry_run: bool = True,
):
    """Convert CovidCast indicators backup files into the organized_data layout.

    Files are named YYYYMMDD[_prelim].{csv.gz,parquet}; secondary files are skipped.
    """
    if not covidcast_dir.exists():
        print(f"Error: Directory not found: {covidcast_dir}")
        raise typer.Exit(1)
    _format_socrata_archive(covidcast_dir, "covidcast", dry_run)


@app.command()
def process_github(dry_run: bool = True):
    """Convert GitHub archive snapshots into the organized_data layout.

    CSV files are compressed to csv.gz; parquet files are copied as-is with
    timezone columns converted to UTC and stripped if present.
    """
    if not GITHUB_DOWNLOAD_OUTPUT_DIR.exists():
        print(f"Error: Directory not found: {GITHUB_DOWNLOAD_OUTPUT_DIR}")
        raise typer.Exit(1)

    for file in sorted(GITHUB_DOWNLOAD_OUTPUT_DIR.glob("*")):
        match = re.search(r"^github_(\d{8}T\d{6})\.(csv|parquet)$", file.name)
        if not match:
            print(f"Skipping unrecognised file: {file.name}")
            continue
        timestamp, fmt = match.group(1), match.group(2)
        dt_date = timestamp[:8]
        ext = ".parquet" if fmt == "parquet" else ".csv.gz"
        new_dir = ORGANIZED_DATA_DIR / dt_date
        new_file = new_dir / f"github_{timestamp}{ext}"
        if dry_run:
            print(f"Dry run: would convert {file.name} -> {new_file}")
            continue
        if new_file.exists():
            print(f"Skipping {file.name}: output already exists")
            continue
        print(f"Converting {file.name} -> {new_file}")
        new_dir.mkdir(parents=True, exist_ok=True)
        if fmt == "parquet":
            df = pl.read_parquet(file)
            tz_cols = [c for c, d in df.schema.items() if isinstance(d, pl.Datetime) and d.time_zone]
            if tz_cols:
                df = df.with_columns(pl.col(c).dt.convert_time_zone("UTC").dt.replace_time_zone(None) for c in tz_cols)
            df.write_parquet(new_file)
        else:
            pl.read_csv(file, null_values=["NA"], schema_overrides=SCHEMA_OVERRIDES).to_pandas().to_csv(
                new_file, index=False, compression="gzip"
            )
        _append_manifest(new_file, "github")


@app.command()
def do_all():
    """Fetch and process all NSSP raw data sources into the organized_data layout."""
    fetch_github()
    process_github(dry_run=False)
    process_prod(dry_run=False)
    process_covidcast_indicators(dry_run=False)


@app.command()
def dedup(
    data_dir: Path = ORGANIZED_DATA_DIR,
    dry_run: bool = typer.Option(True, help="If True, only print what would be deleted without actually deleting."),
):
    """Remove duplicate files, keeping only the earliest version.

    Compares files on their full column set; identical files keep the earliest-dated copy.
    """
    if not data_dir.exists():
        print(f"Error: Directory not found: {data_dir}")
        raise typer.Exit(1)

    source_map = _load_source_map()
    files = sorted([*data_dir.glob("**/*.csv.gz"), *data_dir.glob("**/*.parquet")])
    if not files:
        print(f"No .csv.gz or .parquet files found in {data_dir}")
        return
    print(f"Found {len(files)} files to analyze...")

    print("Reading column sets...")
    with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
        col_sets = dict(zip(files, pool.map(_get_columns, files)))

    tasks = [(f, sorted(col_sets[f])) for f in files]
    print(f"Computing {len(tasks)} hashes in parallel...")
    hash_to_files: dict[str, list[Path]] = defaultdict(list)
    hashes_done = 0
    with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
        futures = [pool.submit(_hash_task, t) for t in tasks]
        for future in as_completed(futures):
            f, h = future.result()
            hash_to_files[h].append(f)
            hashes_done += 1
            if hashes_done % 50 == 0 or hashes_done == len(tasks):
                print(f"  [{hashes_done}/{len(tasks)}] hashes done...")

    def _fmt(f: Path) -> str:
        rel = str(f.relative_to(data_dir))
        return f"{rel} [{source_map.get(rel, 'unknown')}]"

    files_to_delete: list[Path] = []
    cross_source_kept: Counter[str] = Counter()
    duplicate_sets = 0

    for h, file_list in hash_to_files.items():
        if len(file_list) <= 1:
            continue
        sorted_files = sorted(file_list, key=lambda f: (_extract_date_from_path(f), 0 if f.suffix == ".parquet" else 1))
        keep_file = sorted_files[0]
        delete_files = sorted_files[1:]
        sources = {source_map.get(str(f.relative_to(data_dir)), "unknown") for f in file_list}
        if len(sources) > 1:
            cross_source_kept[source_map.get(str(keep_file.relative_to(data_dir)), "unknown")] += 1
        duplicate_sets += 1
        print(f"\nDuplicate set (hash: {h[:12]}...):")
        print(f"  Keep:   {_fmt(keep_file)}")
        for f in delete_files:
            print(f"  Delete: {_fmt(f)}")
        files_to_delete.extend(delete_files)

    print(f"\n{'=' * 60}")
    print(f"Summary:")
    print(f"  Total files: {len(files)}")
    print(f"  Unique files: {len(hash_to_files)}")
    print(f"  Duplicate sets: {duplicate_sets}")
    print(f"  Files to delete: {len(files_to_delete)}")
    print(f"  Cross-source duplicates: {sum(cross_source_kept.values())}")
    for source, count in sorted(cross_source_kept.items()):
        print(f"    Kept {source}: {count}")

    if not files_to_delete:
        print("\nNo duplicates found.")
        return

    if dry_run:
        print("\n[DRY RUN] No files were modified. Run with --no-dry-run to apply.")
    else:
        _apply_changes(files_to_delete, [], data_dir)


def _apply_changes(
    files_to_delete: list[Path],
    files_to_move: list[tuple[Path, Path]],
    data_dir: Path,
) -> None:
    print(f"\nDeleting {len(files_to_delete)} duplicate files...")
    for file_path in files_to_delete:
        file_path.unlink()
        print(f"  Deleted: {file_path.relative_to(data_dir)}")

    if files_to_move:
        print(f"\nMoving {len(files_to_move)} files to earlier date directories...")
        for src, dst in files_to_move:
            if dst.exists():
                print(f"  Warning: destination {dst.relative_to(data_dir)} already exists, skipping")
                continue
            src.rename(dst)
            print(f"  Moved: {src.relative_to(data_dir)} -> {dst.relative_to(data_dir)}")

    for dir_path in sorted(data_dir.glob("**/"), reverse=True):
        if dir_path.is_dir() and not any(dir_path.iterdir()):
            dir_path.rmdir()
            print(f"  Removed empty directory: {dir_path.relative_to(data_dir)}")

    print("\nDeduplication complete!")


@app.command()
def geo_stability(
    data_dir: Path = ORGANIZED_DATA_DIR,
):
    """Check if geography keys are constant across all versions.

    Loads each version, extracts unique geography values, and reports which
    geos are always present vs intermittent, plus when the set changes.
    """
    if not data_dir.exists():
        print(f"Error: Directory not found: {data_dir}")
        raise typer.Exit(1)

    files = sorted(f for f in data_dir.glob("**/*.csv.gz") if "_secondary" not in f.name)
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


@app.command()
def upload(
    target: str | None = typer.Argument(
        default=None, help="Target environment: 'development', 'production', or 'both'"
    ),
    data_dir: Path = ORGANIZED_DATA_DIR,
    dry_run: bool = True,
):
    """Download the current remote data as a local backup, then upload organized_data to S3.

    Downloads the current remote nssp/ prefix to tools/nssp_raw_data/remote_backup_TIMESTAMP/
    before syncing, so the previous state can be restored locally if needed.
    Defaults to dry-run; pass --no-dry-run to apply.
    """
    valid = [*S3_BUCKETS.keys(), "both", "local"]
    if target not in valid:
        if target is not None:
            print(f"Error: unknown target '{target}'.")
        print(f"Valid targets: {', '.join(valid)}")
        print(f"  Buckets: { {k: v for k, v in S3_BUCKETS.items()} }")
        print(f"  Local bucket: {S3_LOCAL_BUCKET} (uses $AWS_ENDPOINT_URL)")
        raise typer.Exit(1)

    if not data_dir.exists():
        print(f"Error: data directory not found: {data_dir}")
        raise typer.Exit(1)

    targets = list(S3_BUCKETS.keys()) if target == "both" else [target]
    timestamp = datetime.now().strftime("%Y%m%dT%H%M%S")

    minio_vars = {
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    }
    aws_env = {k: v for k, v in os.environ.items() if k not in minio_vars}

    for env_name in targets:
        bucket = S3_LOCAL_BUCKET if env_name == "local" else S3_BUCKETS[env_name]
        target_env = os.environ.copy() if env_name == "local" else aws_env
        remote = f"s3://{bucket}/{S3_NSSP_PREFIX}"
        backup_dir = OUTPUT_DIR / f"remote_backup_{env_name}_{timestamp}"

        print(f"\n{'=' * 60}")
        print(f"Target: {env_name} ({bucket})")

        backup_cmd = ["aws", "s3", "sync", remote, str(backup_dir) + "/"]
        upload_cmd = ["aws", "s3", "sync", str(data_dir) + "/", remote, "--delete"]

        if dry_run:
            if env_name != "local":
                print(f"  Dry run: would back up {remote} -> {backup_dir}/")
            print(f"  Dry run: would sync --delete {data_dir}/ -> {remote}")
        else:
            if env_name != "local":
                print(f"  Backing up {remote} -> {backup_dir}/")
                backup_dir.mkdir(parents=True, exist_ok=True)
                result = subprocess.run(backup_cmd, env=target_env)
                if result.returncode != 0:
                    print(f"  Error: backup failed (exit {result.returncode}), aborting upload.")
                    raise typer.Exit(1)

            print(f"  Uploading {data_dir}/ -> {remote} (--delete)")
            subprocess.run(upload_cmd, check=True, env=target_env)

    print("\nDone.")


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
    df = pl.read_csv(file_path, schema_overrides=SCHEMA_OVERRIDES, null_values=["NA"])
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
        stem = file_path.name.replace(".csv.gz", "")
        for pfx in ("github_", "socrata_", "pull_data_"):
            if stem.startswith(pfx):
                stem = stem[len(pfx) :]
                break
        timestamp_str = stem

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
def analyze_nssp(data_dir: Path = ORGANIZED_DATA_DIR):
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


if __name__ == "__main__":
    app()
