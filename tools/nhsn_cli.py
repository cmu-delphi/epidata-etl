# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "polars>=1.0.0",
#     "typer>=0.21.1",
# ]
# ///

"""CLI for building an NHSN raw data archive from two sources.

**Prod-server backup** (flat files from our prod server):

    rsync -avz -e 'ssh -c aes256-gcm@openssh.com -o Compression=no' \\
        delphiProdServer:/common/covidcast/source_backup/nhsn \\
        tools/nhsn_raw_data/prod_archive
    uv run tools/nhsn_cli.py format-prod-archive --no-dry-run

**Forecasting-team S3 bucket** (timestamped parquet snapshots):

    aws --profile delphi-forecasting-team-data s3 cp \\
        "s3://forecasting-team-data/" "tools/nhsn_raw_data/bucket_data" \\
        --recursive --exclude "*" --include "nhsn_data_raw*"
    uv run tools/nhsn_cli.py format-archive --no-dry-run

**Deduplicate and upload:**

    uv run tools/nhsn_cli.py dedup --no-dry-run
    uv run tools/nhsn_cli.py upload local --no-dry-run
    uv run tools/nhsn_cli.py upload development --no-dry-run
    uv run tools/nhsn_cli.py upload production --no-dry-run

"""

import csv
import datetime
import glob
import hashlib
import multiprocessing
import os
import re
import shutil
import subprocess
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

import duckdb
import polars as pl
import typer

app = typer.Typer()

BUCKET_ARCHIVE_DIR = "tools/nhsn_raw_data/bucket_data"
PROD_ARCHIVE_DIR = "tools/nhsn_raw_data/prod_archive"
OUTPUT_DIR = "tools/nhsn_raw_data/organized_data"
MANIFEST_PATH = Path("tools/nhsn_raw_data/manifest.csv")

S3_BUCKETS = {
    "development": "delphi-forecasting-s3-development",
    "production": "delphi-forecasting-s3-production",
}
S3_NHSN_PREFIX = "nhsn/"
S3_LOCAL_BUCKET = "localdev"


NEW_BUCKET_DIR = "tools/nhsn_raw_data/new_bucket_data"


@app.command()
def merge_new(
    new_dir: Path = Path(NEW_BUCKET_DIR),
    data_dir: Path = Path(OUTPUT_DIR),
    after: str = typer.Option(
        None, help="Only copy dates strictly after YYYYMMDD (default: latest date in organized_data)."
    ),
    dry_run: bool = True,
):
    """Copy date directories from new_bucket_data that are absent from organized_data.

    Only dates strictly after the cutoff are considered — defaults to the latest
    date already in organized_data, so stray backfill dates are ignored.
    """
    if not new_dir.exists():
        print(f"Error: Directory not found: {new_dir}")
        raise typer.Exit(1)

    existing_dates = {d.name for d in data_dir.iterdir() if d.is_dir()} if data_dir.exists() else set()
    cutoff = after if after is not None else (max(existing_dates) if existing_dates else "")
    new_dates = sorted(
        d for d in new_dir.iterdir() if d.is_dir() and re.fullmatch(r"\d{8}", d.name) and d.name > cutoff
    )

    missing = [d for d in new_dates if d.name not in existing_dates]
    present = [d for d in new_dates if d.name in existing_dates]

    print(f"Dates in new_bucket_data: {len(new_dates)}")
    print(f"  Already in organized_data (skipped): {len(present)}")
    print(f"  Missing from organized_data (to copy): {len(missing)}")

    if not missing:
        print("Nothing to copy.")
        return

    for src_date_dir in missing:
        dest_date_dir = data_dir / src_date_dir.name
        files = sorted(src_date_dir.iterdir())
        for src_file in files:
            dest_file = dest_date_dir / src_file.name
            if dry_run:
                print(f"Dry run: would copy {src_file.relative_to(new_dir)} -> {dest_file.relative_to(data_dir)}")
            else:
                dest_date_dir.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src_file, dest_file)
                _append_manifest(dest_file, "bucket")
                print(f"Copied {src_file.relative_to(new_dir)} -> {dest_file.relative_to(data_dir)}")

    if dry_run:
        print("\n[DRY RUN] No files were copied. Run with --no-dry-run to apply.")


@app.command()
def format_archive(dry_run: bool = True):
    """Convert forecasting-team S3 bucket snapshots into the organized_data layout.

    Files are named nhsn_data_raw_YYYY-MM-DD_HH-MM-SS[_prelim].parquet and are
    written to organized_data/YYYYMMDD/[main|prelim]_YYYYMMDDTHHMMSS.csv.gz.
    """
    for file in glob.glob(f"{BUCKET_ARCHIVE_DIR}/nhsn_data_raw*"):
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
        new_file_name = f"{'prelim' if is_prelim else 'main'}_{dt_datetime}.parquet"

        if not new_dir_path.exists():
            new_dir_path.mkdir(parents=True)

        new_file_path = _unique_path(new_dir_path / new_file_name)

        if not dry_run:
            print(f"Converting file {file} to {new_file_path}")
            duckdb.sql(f"""
                CREATE OR REPLACE TABLE raw AS (
                    SELECT * REPLACE CAST(weekendingdate AT TIME ZONE 'UTC' AS DATE) AS weekendingdate
                    FROM '{file}'
                );
                COPY raw TO '{new_file_path}' (FORMAT PARQUET);
            """)
            _append_manifest(new_file_path, "bucket")
        else:
            print(f"Dry run: would convert file {file} to {new_file_path}")


@app.command()
def format_prod_archive(
    prod_dir: Path = Path(PROD_ARCHIVE_DIR),
    dry_run: bool = True,
    force: bool = typer.Option(False, help="Overwrite existing output files."),
):
    """Convert flat prod-server backup files into the organized_data layout.

    Files are named YYYYMMDD[_prelim].{csv.gz,parquet} and contain no time
    component, so T000000 is used as a placeholder timestamp.
    """
    if not prod_dir.exists():
        print(f"Error: Directory not found: {prod_dir}")
        raise typer.Exit(1)

    files = sorted(prod_dir.glob("*"))
    if not files:
        print(f"No files found in {prod_dir}")
        return

    for file in files:
        match = re.search(r"^(\d{8})(_prelim)?\.(csv\.gz|parquet)$", file.name)
        if not match:
            print(f"Skipping unrecognised file: {file.name}")
            continue

        dt_date = match.group(1)
        is_prelim = match.group(2) == "_prelim"
        dt_datetime = f"{dt_date}T000000"
        ext = ".parquet" if match.group(3) == "parquet" else ".csv.gz"

        new_dir_path = Path(OUTPUT_DIR) / dt_date
        new_file_name = f"{'prelim' if is_prelim else 'main'}_{dt_datetime}{ext}"
        new_file_path = new_dir_path / new_file_name

        if dry_run:
            action = "overwrite" if (new_file_path.exists() and force) else "convert"
            print(f"Dry run: would {action} {file.name} to {new_file_path}")
            continue

        if new_file_path.exists() and not force:
            print(f"Skipping {file.name}: output {new_file_path} already exists")
            continue

        print(f"Converting {file.name} to {new_file_path}")
        new_dir_path.mkdir(parents=True, exist_ok=True)
        copy_opts = "FORMAT PARQUET" if new_file_path.suffix == ".parquet" else "FORMAT CSV, COMPRESSION GZIP"
        duckdb.sql(f"""
            CREATE OR REPLACE TABLE raw AS (
                SELECT * REPLACE CAST(weekendingdate AS DATE) AS weekendingdate
                FROM {_na_safe_from_clause(file)}
            );
            COPY raw TO '{new_file_path}' ({copy_opts});
        """)
        _append_manifest(new_file_path, "prod")


_NON_NUMERIC_COLUMNS = {"jurisdiction", "respseason", "weekendingdate"}


def _na_safe_from_clause(file: Path) -> str:
    """Return a DuckDB FROM expression that coerces 'NA' strings to NULL.

    Prod-archive files use R-style NA for missing values. CSV files are handled
    by DuckDB's nullstr option; parquet files have VARCHAR-typed numeric columns
    (because they were written from the same NA-containing CSVs) and need
    explicit TRY_CAST.
    """
    if file.suffix != ".parquet":
        return f"read_csv('{file}', nullstr='NA', auto_detect=true)"
    schema = duckdb.sql(f"DESCRIBE SELECT * FROM '{file}'").fetchall()
    parts = []
    for col_name, col_type, *_ in schema:
        if col_type == "VARCHAR" and col_name not in _NON_NUMERIC_COLUMNS:
            parts.append(f"TRY_CAST(NULLIF({col_name}, 'NA') AS DOUBLE) AS {col_name}")
        else:
            parts.append(col_name)
    return f"(SELECT {', '.join(parts)} FROM '{file}')"


def _unique_path(path: Path) -> Path:
    if not path.exists():
        return path
    stem = path.stem.split(".")[0]  # handle .csv.gz double-extension
    suffixes = "".join(path.suffixes)
    counter = 1
    while True:
        candidate = path.with_name(f"{stem}_{counter}{suffixes}")
        if not candidate.exists():
            return candidate
        counter += 1


def _append_manifest(output_path: Path, source: str) -> None:
    rel = output_path.relative_to(OUTPUT_DIR)
    date = output_path.parent.name
    kind = output_path.name.split("_")[0]
    write_header = not MANIFEST_PATH.exists()
    with MANIFEST_PATH.open("a", newline="") as fh:
        writer = csv.writer(fh)
        if write_header:
            writer.writerow(["path", "source", "date", "type"])
        writer.writerow([rel, source, date, kind])


def _get_columns(f: Path) -> frozenset[str]:
    if f.suffix == ".parquet":
        return frozenset(pl.read_parquet(f, n_rows=0).columns)
    return frozenset(pl.read_csv(f, n_rows=0, null_values=["NA"]).columns)


def _compute_common_hash(f: Path, cols: list[str]) -> str:
    """Hash the sorted content of cols in f, for cross-source duplicate detection."""
    if f.suffix == ".parquet":
        df = pl.read_parquet(f, columns=cols)
    else:
        df = pl.read_csv(f, columns=cols, null_values=["NA"])
    df = df.select(cols).sort(cols)
    sha = hashlib.sha256()
    for row in df.iter_rows():
        sha.update("|".join("" if v is None else str(v) for v in row).encode())
        sha.update(b"\n")
    return sha.hexdigest()


def _extract_date_from_path(file_path: Path) -> str:
    """Extract YYYYMMDD date from the parent directory name."""
    return file_path.parent.name


@app.command()
def dedup(
    data_dir: Path = Path(OUTPUT_DIR),
    dry_run: bool = typer.Option(True, help="If True, only print what would be deleted without actually deleting."),
):
    """Remove duplicate files, keeping the richest version dated to the earliest observation.

    Files from different sources may have different column counts for the same
    underlying data. This command compares files only on their common columns;
    if those match, the file with the most columns is kept and moved to the
    earliest date directory. Within-source duplicates (identical column sets)
    are handled the same way — earliest date wins.
    """
    if not data_dir.exists():
        print(f"Error: Directory not found: {data_dir}")
        raise typer.Exit(1)

    # get the manifest entries
    source_map = _load_source_map()

    files = sorted([*data_dir.glob("**/*.csv.gz"), *data_dir.glob("**/*.parquet")])
    if not files:
        print(f"No .csv.gz or .parquet files found in {data_dir}")
        return
    print(f"Found {len(files)} files to analyze...")

    # not all files saved all columns, so we need to get a list of the columns saved
    col_sets, distinct_col_sets = _find_column_sets(files)
    # two files are considered the same if they're the same under any subset of their shared columns
    components = _find_duplicate_components(files, col_sets, distinct_col_sets)
    # if they're the same use the earliest pull date and the most complete file
    files_to_delete, files_to_move, cross_source_kept, cross_source_conflicts = _resolve_components(
        components, col_sets, source_map, data_dir
    )

    unique_files = sum(1 for ff in components.values() if len(ff) == 1)
    duplicate_sets = sum(1 for ff in components.values() if len(ff) > 1)
    print(f"\n{'=' * 60}")
    print("Summary:")
    print(f"  Total files: {len(files)}")
    print(f"  Unique files: {unique_files}")
    print(f"  Duplicate sets: {duplicate_sets}")
    print(f"  Files to delete: {len(files_to_delete)}")
    print(f"  Files to move: {len(files_to_move)}")
    print(f"  Cross-source conflicts: {sum(cross_source_kept.values())}")
    for source, count in sorted(cross_source_kept.items()):
        print(f"    Kept {source}: {count}")
    if cross_source_conflicts:
        print("\nCross-source conflict details:")
        for keep, new_path, deletes in cross_source_conflicts:
            keep_rel = str(keep.relative_to(data_dir))
            keep_src = source_map.get(keep_rel, "unknown")
            keep_str = f"{keep_rel} [{keep_src}]"
            if new_path is not None:
                keep_str += f" -> {new_path.relative_to(data_dir)}"
            print(f"  Keep:   {keep_str}")
            for df in deletes:
                df_rel = str(df.relative_to(data_dir))
                print(f"  Delete: {df_rel} [{source_map.get(df_rel, 'unknown')}]")

    if not files_to_delete and not files_to_move:
        print("\nNo duplicates found.")
        return

    if dry_run:
        print("\n[DRY RUN] No files were modified. Run with --no-dry-run to apply.")
    else:
        _apply_changes(files_to_delete, files_to_move, data_dir)


# --- dedup helpers ---


def _load_source_map() -> dict[str, str]:
    if not MANIFEST_PATH.exists():
        print("Warning: manifest.csv not found; source annotations will be unavailable.")
        return {}
    with MANIFEST_PATH.open(newline="") as fh:
        return {row["path"]: row["source"] for row in csv.DictReader(fh)}


def _find_column_sets(files: list[Path]) -> tuple[dict[Path, frozenset[str]], list[frozenset[str]]]:
    print("Reading column sets...")
    with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
        col_sets = dict(zip(files, pool.map(_get_columns, files)))
    distinct = list({frozenset(c) for c in col_sets.values()})
    print(f"Found {len(distinct)} distinct column set(s): {sorted(len(c) for c in distinct)} columns each")
    return col_sets, distinct


def _hash_task(task: tuple[Path, tuple[str, ...]]) -> tuple[Path, tuple[str, ...], str]:
    f, si_key = task
    return f, si_key, _compute_common_hash(f, list(si_key))


def _find_duplicate_components(
    files: list[Path],
    col_sets: dict[Path, frozenset[str]],
    distinct_col_sets: list[frozenset[str]],
) -> dict[Path, list[Path]]:
    """Return connected components of files that are duplicates of each other.

    For each distinct column set Si, every file whose columns are a superset of
    Si is hashed on Si. Files that share a hash under any Si are unioned together,
    so cross-schema duplicates (matched on the smaller schema) and same-schema
    duplicates (matched on the full schema) both end up in the same component.
    """
    hash_tasks: list[tuple[Path, tuple[str, ...]]] = [
        (f, tuple(sorted(si))) for si in distinct_col_sets for f in files if si <= col_sets[f]
    ]
    print(f"Computing {len(hash_tasks)} hashes in parallel...")

    hashes_done = 0
    results: list[tuple[Path, tuple[str, ...], str]] = []
    with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
        futures = [pool.submit(_hash_task, t) for t in hash_tasks]
        for future in as_completed(futures):
            results.append(future.result())
            hashes_done += 1
            if hashes_done % 100 == 0 or hashes_done == len(hash_tasks):
                print(f"  [{hashes_done}/{len(hash_tasks)}] hashes done...")

    parent: dict[Path, Path] = {f: f for f in files}

    def _find(f: Path) -> Path:
        while parent[f] != f:
            parent[f] = parent[parent[f]]
            f = parent[f]
        return f

    si_hash_groups: dict[tuple[tuple[str, ...], str], list[Path]] = defaultdict(list)
    for f, si_key, h in results:
        si_hash_groups[(si_key, h)].append(f)

    for file_list in si_hash_groups.values():
        if len(file_list) > 1:
            for f in file_list[1:]:
                ra, rb = _find(file_list[0]), _find(f)
                if ra != rb:
                    parent[rb] = ra

    components: dict[Path, list[Path]] = defaultdict(list)
    for f in files:
        components[_find(f)].append(f)
    return dict(components)


CrossSourceConflict = tuple[Path, Path | None, list[Path]]  # (keep, new_path_if_move, deletes)


def _resolve_components(
    components: dict[Path, list[Path]],
    col_sets: dict[Path, frozenset[str]],
    source_map: dict[str, str],
    data_dir: Path,
) -> tuple[list[Path], list[tuple[Path, Path]], Counter[str], list[CrossSourceConflict]]:
    """Determine which files to delete and move, and count cross-source conflicts."""

    def _fmt(f: Path) -> str:
        rel = str(f.relative_to(data_dir))
        return f"{rel} [{source_map.get(rel, 'unknown')}]"

    files_to_delete: list[Path] = []
    files_to_move: list[tuple[Path, Path]] = []
    cross_source_kept: Counter[str] = Counter()
    cross_source_conflicts: list[CrossSourceConflict] = []

    for component_files in components.values():
        if len(component_files) <= 1:
            continue

        earliest_dir = min(component_files, key=lambda f: _extract_date_from_path(f)).parent
        max_cols = max(len(col_sets[f]) for f in component_files)
        keep_file = min(
            (f for f in component_files if len(col_sets[f]) == max_cols),
            key=lambda f: _extract_date_from_path(f),
        )
        delete_files = [f for f in component_files if f != keep_file]

        is_cross_source = len({len(col_sets[f]) for f in component_files}) > 1

        new_keep_path = earliest_dir / keep_file.name
        needs_move = keep_file.parent != earliest_dir

        if is_cross_source:
            cross_source_kept[source_map.get(str(keep_file.relative_to(data_dir)), "unknown")] += 1
            cross_source_conflicts.append((keep_file, new_keep_path if needs_move else None, delete_files))

        label = "Cross-source conflict" if is_cross_source else "Duplicate set"
        print(f"\n{label} ({len(component_files)} files):")
        if needs_move:
            print(f"  Keep:   {_fmt(keep_file)} -> {new_keep_path.relative_to(data_dir)}")
            files_to_move.append((keep_file, new_keep_path))
        else:
            print(f"  Keep:   {_fmt(keep_file)}")
        for df in delete_files:
            print(f"  Delete: {_fmt(df)}")
            files_to_delete.append(df)

    return files_to_delete, files_to_move, cross_source_kept, cross_source_conflicts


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
    data_dir: Path = Path(OUTPUT_DIR),
):
    """Check if jurisdiction keys are constant across all versions."""
    from collections import Counter

    if not data_dir.exists():
        print(f"Error: Directory not found: {data_dir}")
        raise typer.Exit(1)

    files = sorted([*data_dir.glob("**/*.csv.gz"), *data_dir.glob("**/*.parquet")])
    if not files:
        print(f"No .csv.gz or .parquet files found in {data_dir}")
        return

    print(f"Analyzing jurisdiction keys across {len(files)} versions\n")

    geo_sets: dict[str, set[str]] = {}
    for f in files:
        rows = duckdb.sql(f"SELECT DISTINCT jurisdiction FROM '{f}'").fetchall()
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


def _check_file_nas(args: tuple[Path, Path]) -> tuple[Path, list[str]]:
    f, data_dir = args
    schema = duckdb.sql(f"DESCRIBE SELECT * FROM '{f}'").fetchall()
    varchar_cols = [
        col_name for col_name, col_type, *_ in schema if col_type == "VARCHAR" and col_name not in _NON_NUMERIC_COLUMNS
    ]
    if not varchar_cols:
        return f.relative_to(data_dir), []
    selects = ", ".join(f"SUM(CASE WHEN {col} = 'NA' THEN 1 ELSE 0 END) AS {col}" for col in varchar_cols)
    counts = duckdb.sql(f"SELECT {selects} FROM '{f}'").fetchone()
    return f.relative_to(data_dir), [col for col, cnt in zip(varchar_cols, counts) if cnt]


@app.command()
def check_nas(
    data_dir: Path = Path(OUTPUT_DIR),
):
    """Scan organized_data for literal 'NA' strings that PostgreSQL cannot ingest."""
    files = sorted([*data_dir.glob("**/*.csv.gz"), *data_dir.glob("**/*.parquet")])
    if not files:
        print(f"No files found in {data_dir}")
        return

    print(f"Scanning {len(files)} files for literal 'NA' strings...")
    with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
        results = list(pool.map(_check_file_nas, [(f, data_dir) for f in files]))

    found_any = False
    for rel, na_cols in results:
        if na_cols:
            found_any = True
            print(f"  {rel}: NA in {', '.join(na_cols)}")

    if not found_any:
        print("No literal 'NA' values found.")


@app.command()
def upload(
    target: str | None = typer.Argument(
        default=None, help="Target environment: 'development', 'production', 'local', or 'both'"
    ),
    data_dir: Path = Path(OUTPUT_DIR),
    dry_run: bool = True,
):
    """Download the current remote data as a local backup, then upload organized_data to S3.

    Downloads the current remote nhsn/ prefix to tools/nhsn_raw_data/remote_backup_TIMESTAMP/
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
    timestamp = datetime.datetime.now().strftime("%Y%m%dT%H%M%S")

    # Strip MinIO endpoint and credential overrides so commands hit real S3
    # with credentials from ~/.aws/credentials instead of local MinIO keys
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
        remote = f"s3://{bucket}/{S3_NHSN_PREFIX}"
        backup_dir = Path("tools/nhsn_raw_data") / f"remote_backup_{env_name}_{timestamp}"

        print(f"\n{'=' * 60}")
        print(f"Target: {env_name} ({bucket})")

        backup_cmd = ["aws", "s3", "sync", remote, str(backup_dir) + "/"]
        upload_cmd = ["aws", "s3", "sync", str(data_dir) + "/", remote, "--delete"]

        if dry_run:
            if env_name != "local":
                print(f"  Dry run: would back up {remote} -> {backup_dir}/")
            print(f"  Dry run: would sync --delete {data_dir}/ -> {remote}")
            subprocess.run(upload_cmd + ["--dryrun"], check=True, env=target_env)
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


if __name__ == "__main__":
    app()
