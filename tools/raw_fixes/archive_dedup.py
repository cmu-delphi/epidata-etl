"""`etl archive`: dedup and merge raw-data archives before uploading them.

Dedup: two files are duplicates if their data is identical over a shared column
subset. Numeric-looking columns are coerced to a canonical float first, so string-
and numeric-typed copies of the same snapshot (e.g. socrata parquet vs prod csv)
compare equal. The richest (most columns) file, dated to the earliest observation,
is kept. Superset matching, numeric normalisation and move-to-earliest are flags.

Merge runs after dedup. The merge tree is laid out as <source>/<bucket>/<date>/file
so per-source dedup can span both buckets; merge drops the <bucket> level to produce
<source>/<date>/file, ready to upload to the single target bucket.
"""

import hashlib
import json
import multiprocessing
import os
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from functools import partial
from pathlib import Path

import typer
from tools.etlkit.s3_sync import local_md5

app = typer.Typer(help="Raw-data archives: dedup and merge.", no_args_is_help=True)


DEDUP_GLOBS = ("**/*.csv", "**/*.csv.gz", "**/*.parquet")


# ID-like columns kept as text: coercing them to float would silently drop
# leading zeros (fips '06075') and could collapse distinct ids into one.
DEDUP_STRING_COLUMNS = frozenset({"fips", "county", "hsa", "hsa_nci_id"})


# Per-source columns dropped before comparing: build/run metadata that varies
# between otherwise-identical snapshots (nssp 'buildnumber') and would block dedup.
# '*' applies to every source. Overridable via --ignore-col 'source:column'.
DEDUP_IGNORE_COLUMNS: dict[str, frozenset[str]] = {"nssp": frozenset({"buildnumber"})}


def _dedup_get_columns(f: Path, ignore: frozenset[str] = frozenset()) -> frozenset[str]:
    import polars as pl

    if f.suffix == ".parquet":
        cols = pl.read_parquet(f, n_rows=0).columns
    else:
        cols = pl.read_csv(f, n_rows=0, null_values=["NA"], infer_schema_length=0).columns
    return frozenset(cols) - ignore


def _dedup_compute_hash(f: Path, cols: list[str], normalize_numeric: bool, string_columns: frozenset[str]) -> str:
    import polars as pl

    if f.suffix == ".parquet":
        df = pl.read_parquet(f, columns=cols)
    else:
        # Read everything as text (infer_schema_length=0): per-column type
        # inference is both unreliable across snapshots (an int-looking column
        # gaining a "2.0" later in the file errors out) and unnecessary, since
        # normalize_numeric re-derives a canonical float below.
        df = pl.read_csv(f, columns=cols, null_values=["NA"], infer_schema_length=0)
    if normalize_numeric:
        casts = {}
        for col in df.columns:
            if col in string_columns:
                continue
            # Never float-normalize a temporal column: a parquet Date/Datetime
            # casts cleanly to an epoch number (e.g. 19581.0), diverging from the
            # same date read as an ISO string from a csv sibling, which str()s to
            # "2023-08-12" either way if left untouched. Skipping keeps the two
            # representations equal so csv/parquet sister files dedup.
            if df[col].dtype.is_temporal():
                continue
            # Only adopt the float cast if it loses nothing (no value that was
            # non-null becomes null) — this skips genuine text columns.
            try:
                cast_col = df[col].cast(pl.Float64, strict=False)
            except Exception:
                continue
            if cast_col.null_count() == df[col].null_count():
                casts[col] = cast_col
        if casts:
            df = df.with_columns(**casts)
    df = df.select(cols).sort(cols)
    sha = hashlib.sha256()
    for row in df.iter_rows():
        # JSON-encode so field boundaries are unambiguous. NULL and "" stay equal on
        # purpose: csv writers emit both as an empty field, so csv/parquet copies must match.
        sha.update(json.dumps(["" if v is None else str(v) for v in row]).encode())
        sha.update(b"\n")
    return sha.hexdigest()


def _dedup_hash_task(task: tuple[Path, tuple[str, ...], bool, frozenset[str]]) -> tuple[Path, tuple[str, ...], str]:
    f, si_key, normalize_numeric, string_columns = task
    return f, si_key, _dedup_compute_hash(f, list(si_key), normalize_numeric, string_columns)


def _dedup_find_components(
    files: list[Path],
    col_sets: dict[Path, frozenset[str]],
    *,
    superset: bool,
    normalize_numeric: bool,
    string_columns: frozenset[str],
) -> tuple[dict[Path, list[Path]], dict[tuple[Path, tuple[str, ...]], str]]:
    """Group files into connected components of candidate duplicates (union-find).

    With superset matching, every file whose columns are a superset of some
    distinct column set Si is hashed on Si; files sharing a hash under any Si are
    unioned, so cross-schema dups (matched on the smaller schema) join the same
    component. Without it, files are matched only on their own full column set.

    Returns (components, hashes), where hashes maps (file, sorted columns) to the
    file's data hash on those columns. A component can hold files that disagree
    on columns outside the shared ones, so `_dedup_plan` re-checks each delete.
    """
    if superset:
        distinct = list({col_sets[f] for f in files})
        tasks = [
            (f, tuple(sorted(si)), normalize_numeric, string_columns)
            for si in distinct
            for f in files
            if si <= col_sets[f]
        ]
    else:
        tasks = [(f, tuple(sorted(col_sets[f])), normalize_numeric, string_columns) for f in files]

    print(f"Computing {len(tasks)} hashes in parallel...")
    results: list[tuple[Path, tuple[str, ...], str]] = []
    done = 0
    with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
        for fut in as_completed([pool.submit(_dedup_hash_task, t) for t in tasks]):
            results.append(fut.result())
            done += 1
            if done % 100 == 0 or done == len(tasks):
                print(f"  [{done}/{len(tasks)}] hashes done...")

    parent: dict[Path, Path] = {f: f for f in files}

    def _find(x: Path) -> Path:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    groups: dict[tuple[tuple[str, ...], str], list[Path]] = defaultdict(list)
    for f, si_key, h in results:
        groups[(si_key, h)].append(f)
    for file_list in groups.values():
        for f in file_list[1:]:
            ra, rb = _find(file_list[0]), _find(f)
            if ra != rb:
                parent[rb] = ra

    components: dict[Path, list[Path]] = defaultdict(list)
    for f in files:
        components[_find(f)].append(f)
    hashes = {(f, si_key): h for f, si_key, h in results}
    return dict(components), hashes


def _dedup_plan(
    components: dict[Path, list[Path]],
    col_sets: dict[Path, frozenset[str]],
    hashes: dict[tuple[Path, tuple[str, ...]], str],
    data_dir: Path,
    *,
    move_to_earliest: bool,
) -> tuple[list[Path], list[tuple[Path, Path]], Counter]:
    """Pick keep/delete/move for each duplicate component (richest, earliest date).

    A file is deleted only if the kept file has all of its columns and the same
    data on them. Files in the component that the kept file doesn't cover go
    through the same selection again among themselves.
    """

    def _source(f: Path) -> str:
        return f.relative_to(data_dir).parts[0]

    def _fmt(f: Path) -> str:
        return f"{f.relative_to(data_dir)} [{_source(f)}]"

    def _date(f: Path) -> str:
        return f.parent.name

    to_delete: list[Path] = []
    to_move: list[tuple[Path, Path]] = []
    cross_source_kept: Counter = Counter()

    def _covers(keep: Path, f: Path) -> bool:
        key = tuple(sorted(col_sets[f]))
        return col_sets[f] <= col_sets[keep] and hashes.get((keep, key)) == hashes[(f, key)]

    dup_sets: list[tuple[Path, list[Path]]] = []
    for comp in components.values():
        remaining = list(comp)
        while len(remaining) > 1:
            max_cols = max(len(col_sets[f]) for f in remaining)
            keep = min((f for f in remaining if len(col_sets[f]) == max_cols), key=_date)
            deletes = [f for f in remaining if f != keep and _covers(keep, f)]
            remaining = [f for f in remaining if f != keep and f not in deletes]
            if deletes:
                dup_sets.append((keep, deletes))

    for keep, deletes in dup_sets:
        comp = [keep, *deletes]
        is_cross = len({_source(f) for f in comp}) > 1
        if is_cross:
            cross_source_kept[_source(keep)] += 1

        earliest_dir = min(comp, key=_date).parent
        needs_move = move_to_earliest and keep.parent != earliest_dir

        print(f"\n{'Cross-source dup' if is_cross else 'Duplicate set'} ({len(comp)} files):")
        if needs_move:
            new_keep = earliest_dir / keep.name
            print(f"  Keep:   {_fmt(keep)} -> {new_keep.relative_to(data_dir)}")
            to_move.append((keep, new_keep))
        else:
            print(f"  Keep:   {_fmt(keep)}")
        for d in deletes:
            print(f"  Delete: {_fmt(d)}")
            to_delete.append(d)

    return to_delete, to_move, cross_source_kept


def _dedup_apply(to_delete: list[Path], to_move: list[tuple[Path, Path]], data_dir: Path) -> None:
    print(f"\nDeleting {len(to_delete)} duplicate files...")
    for p in to_delete:
        p.unlink()
        print(f"  Deleted: {p.relative_to(data_dir)}")
    if to_move:
        print(f"\nMoving {len(to_move)} files to earlier date directories...")
        for src, dst in to_move:
            if dst.exists():
                print(f"  Warning: destination {dst.relative_to(data_dir)} exists, skipping")
                continue
            dst.parent.mkdir(parents=True, exist_ok=True)
            src.rename(dst)
            print(f"  Moved: {src.relative_to(data_dir)} -> {dst.relative_to(data_dir)}")
    for d in sorted(data_dir.glob("**/"), reverse=True):
        if d.is_dir() and not any(d.iterdir()):
            d.rmdir()
            print(f"  Removed empty directory: {d.relative_to(data_dir)}")


@app.command()
def dedup(
    data_dir: Path = typer.Argument(..., help="Root of the archive (e.g. _local/prod_bucket_mirror)."),
    per_source: bool = typer.Option(
        True, help="Dedup each top-level subdir independently so unrelated schemas never interact."
    ),
    superset: bool = typer.Option(
        True, help="Match on shared column subsets (union-find), not just identical schemas."
    ),
    normalize_numeric: bool = typer.Option(True, help="Coerce numeric-looking columns to float before hashing."),
    string_col: list[str] = typer.Option(
        sorted(DEDUP_STRING_COLUMNS), "--string-col", help="Column(s) kept as text (never numeric-normalized)."
    ),
    ignore_col: list[str] = typer.Option(
        sorted(f"{src}:{col}" for src, cols in DEDUP_IGNORE_COLUMNS.items() for col in cols),
        "--ignore-col",
        help="Columns dropped before comparing, as 'source:column' (or bare 'column' for all sources); repeatable.",
    ),
    move_to_earliest: bool = typer.Option(False, help="Move each kept file into the earliest-dated dir of its set."),
    dry_run: bool = typer.Option(True, help="Plan only. Pass --no-dry-run to apply."),
):
    """Remove duplicate raw-archive files, keeping the richest copy at the earliest date.

    Globs *.csv, *.csv.gz and *.parquet recursively. With
    --per-source (default) each top-level directory under DATA_DIR (e.g. nssp,
    nhsn, nwss) is deduped on its own; pass --no-per-source for one global pass.
    Defaults to a dry run; pass --no-dry-run to apply.
    """
    if not data_dir.exists():
        typer.echo(f"Directory not found: {data_dir}", err=True)
        raise typer.Exit(1)
    string_columns = frozenset(string_col)

    # Build {source -> ignored columns}; bare 'column' (no source) lands under '*'.
    ignore_map: dict[str, set[str]] = defaultdict(set)
    for entry in ignore_col:
        src, sep, col = entry.partition(":")
        ignore_map[src if sep else "*"].add(col if sep else src)

    if per_source:
        groups = {
            sub.name: sorted(f for g in DEDUP_GLOBS for f in sub.glob(g))
            for sub in sorted(p for p in data_dir.iterdir() if p.is_dir())
        }
        groups = {k: v for k, v in groups.items() if v}
    else:
        groups = {"<all>": sorted(f for g in DEDUP_GLOBS for f in data_dir.glob(g))}

    total_files = sum(len(v) for v in groups.values())
    if not total_files:
        print(f"No .csv/.csv.gz/.parquet files found under {data_dir}")
        return
    print(f"Found {total_files} files across {len(groups)} group(s).")

    all_delete: list[Path] = []
    all_move: list[tuple[Path, Path]] = []
    cross_total: Counter = Counter()
    for name, files in groups.items():
        ignored = frozenset(ignore_map.get(name, set()) | ignore_map.get("*", set()))
        print(f"\n{'#' * 60}\n# {name}: {len(files)} files\n{'#' * 60}")
        if ignored:
            print(f"Ignoring columns: {sorted(ignored)}")
        print("Reading column sets...")
        with ProcessPoolExecutor(max_workers=os.cpu_count(), mp_context=multiprocessing.get_context("spawn")) as pool:
            col_sets = dict(zip(files, pool.map(partial(_dedup_get_columns, ignore=ignored), files)))
        distinct = sorted({len(c) for c in col_sets.values()})
        print(f"Distinct column counts: {distinct}")
        components, hashes = _dedup_find_components(
            files, col_sets, superset=superset, normalize_numeric=normalize_numeric, string_columns=string_columns
        )
        to_delete, to_move, cross = _dedup_plan(
            components, col_sets, hashes, data_dir, move_to_earliest=move_to_earliest
        )
        print(f"  {name}: {len(to_delete)} to delete, {len(to_move)} to move")
        all_delete += to_delete
        all_move += to_move
        cross_total += cross

    print(f"\n{'=' * 60}\nSummary:")
    print(f"  Total files:     {total_files}")
    print(f"  Files to delete: {len(all_delete)}")
    print(f"  Files to move:   {len(all_move)}")
    print(f"  Cross-source dup sets: {sum(cross_total.values())}")
    for source, count in sorted(cross_total.items()):
        print(f"    Kept {source}: {count}")

    if not all_delete and not all_move:
        print("\nNo duplicates found.")
        return
    if dry_run:
        print("\n[DRY RUN] No files were modified. Run with --no-dry-run to apply.")
    else:
        _dedup_apply(all_delete, all_move, data_dir)


def _merge_target(data_dir: Path, f: Path) -> Path:
    """Strip the second path component (the bucket) from F's location under DATA_DIR."""
    parts = f.relative_to(data_dir).parts
    return data_dir.joinpath(parts[0], *parts[2:])


def _merge_plan(
    data_dir: Path,
) -> tuple[list[tuple[Path, Path]], list[Path], list[tuple[Path, list[Path]]]]:
    """Plan the bucket-level collapse.

    Returns (moves, redundant, conflicts):
      - moves:     (src, dst) renames into the flattened layout.
      - redundant: extra files that collapse onto a target with byte-identical
                   content — safe to delete (dedup should already have caught
                   these, but two buckets can still hold identical copies).
      - conflicts: (target, srcs) where >1 file collapses onto one target with
                   differing content — left untouched for manual resolution.
    """
    files = sorted(f for f in data_dir.rglob("*") if f.is_file())
    by_target: dict[Path, list[Path]] = defaultdict(list)
    for f in files:
        if len(f.relative_to(data_dir).parts) < 3:
            raise ValueError(f"Path too shallow for <source>/<bucket>/<date>/...: {f.relative_to(data_dir)}")
        by_target[_merge_target(data_dir, f)].append(f)

    moves: list[tuple[Path, Path]] = []
    redundant: list[Path] = []
    conflicts: list[tuple[Path, list[Path]]] = []
    for target, srcs in sorted(by_target.items()):
        if len(srcs) == 1:
            moves.append((srcs[0], target))
            continue
        if len({local_md5(s) for s in srcs}) == 1:
            moves.append((srcs[0], target))
            redundant += srcs[1:]
        else:
            conflicts.append((target, srcs))
    return moves, redundant, conflicts


@app.command()
def merge(
    data_dir: Path = typer.Argument(..., help="Root of the prod bucket mirror (e.g. _local/prod_bucket_mirror)."),
    dry_run: bool = typer.Option(True, help="Plan only. Pass --no-dry-run to apply."),
):
    """Collapse the per-bucket level: <source>/<bucket>/<date>/file -> <source>/<date>/file.

    Run after `etl archive dedup --no-dry-run`. Each file's second path component (the
    bucket it came from) is dropped. When two survivors collapse onto the same
    target: byte-identical copies keep one and delete the rest; differing content
    is a real conflict, reported and left untouched for manual resolution.
    Defaults to a dry run; pass --no-dry-run to apply.
    """
    if not data_dir.exists():
        typer.echo(f"Directory not found: {data_dir}", err=True)
        raise typer.Exit(1)

    moves, redundant, conflicts = _merge_plan(data_dir)
    if not moves and not redundant and not conflicts:
        print(f"Nothing to flatten under {data_dir}.")
        return

    for src, dst in moves:
        print(f"  move   {src.relative_to(data_dir)} -> {dst.relative_to(data_dir)}")
    for r in redundant:
        print(f"  delete {r.relative_to(data_dir)} (identical copy)")
    for target, srcs in conflicts:
        print(f"\n  CONFLICT {target.relative_to(data_dir)} — {len(srcs)} differing sources, left in place:")
        for s in srcs:
            print(f"    {s.relative_to(data_dir)}")

    print(f"\n{'=' * 60}\nSummary:")
    print(f"  Moves:     {len(moves)}")
    print(f"  Redundant: {len(redundant)}")
    print(f"  Conflicts: {len(conflicts)}")

    if dry_run:
        print("\n[DRY RUN] No files were modified. Run with --no-dry-run to apply.")
        return

    for src, dst in moves:
        if dst.exists():
            print(f"  Warning: destination {dst.relative_to(data_dir)} exists, skipping {src.relative_to(data_dir)}")
            continue
        dst.parent.mkdir(parents=True, exist_ok=True)
        src.rename(dst)
    for r in redundant:
        r.unlink()
    for d in sorted(data_dir.glob("**/"), reverse=True):
        if d.is_dir() and d != data_dir and not any(d.iterdir()):
            d.rmdir()
    print(f"\nDone. Moved {len(moves)}, deleted {len(redundant)} redundant.")
    if conflicts:
        print(f"{len(conflicts)} conflict(s) left in place — resolve manually.")
