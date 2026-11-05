# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "polars",
#     "typer",
# ]
# ///
"""Dedup and merge of the per-bucket raw-archive mirrors, run on 2026-06-18.

Dedup: keep the richest (most columns) copy of each duplicate set, dated to the
earliest observation; dedup also ran on the NHSN and NSSP organized_data dirs.
Merge then dropped the <bucket> level of _local/bucket_merge, turning
<source>/<bucket>/<date>/file into <source>/<date>/file for upload to one bucket.
"""

import multiprocessing
import os
import sys
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from pathlib import Path

import typer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.raw_fixes.archive_dedup import STRING_COLUMNS, file_columns, find_duplicate_components, plan_keeps
from tools.etlkit.s3_sync import local_md5

app = typer.Typer(help="Raw-data archives: dedup and merge.", no_args_is_help=True)


DEDUP_GLOBS = ("**/*.csv", "**/*.csv.gz", "**/*.parquet")


# Per-source columns dropped before comparing: build/run metadata that varies
# between otherwise-identical snapshots (nssp 'buildnumber') and would block dedup.
# '*' applies to every source. Overridable via --ignore-col 'source:column'.
DEDUP_IGNORE_COLUMNS: dict[str, frozenset[str]] = {"nssp": frozenset({"buildnumber"})}


def _dedup_plan(
    components: dict[Path, list[Path]],
    col_sets: dict[Path, frozenset[str]],
    hashes: dict[tuple[Path, tuple[str, ...]], str],
    data_dir: Path,
    *,
    move_to_earliest: bool,
) -> tuple[list[Path], list[tuple[Path, Path]], Counter]:
    """Pick keep/delete/move for each duplicate component (richest, earliest date)."""

    def _source(f: Path) -> str:
        return f.relative_to(data_dir).parts[0]

    def _fmt(f: Path) -> str:
        return f"{f.relative_to(data_dir)} [{_source(f)}]"

    def _date(f: Path) -> str:
        return f.parent.name

    to_delete: list[Path] = []
    to_move: list[tuple[Path, Path]] = []
    cross_source_kept: Counter = Counter()

    for keep, deletes in plan_keeps(components, col_sets, hashes, tiebreak=_date):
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
        sorted(STRING_COLUMNS), "--string-col", help="Column(s) kept as text (never numeric-normalized)."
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
            col_sets = dict(zip(files, pool.map(partial(file_columns, ignore=ignored), files)))
        distinct = sorted({len(c) for c in col_sets.values()})
        print(f"Distinct column counts: {distinct}")
        components, hashes = find_duplicate_components(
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

    Run after `dedup --no-dry-run`. Each file's second path component (the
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


if __name__ == "__main__":
    app()
