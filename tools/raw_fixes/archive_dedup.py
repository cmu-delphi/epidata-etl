"""Primitives for deduplicating raw-data archive files.

Two files are duplicates if their data is identical over a shared column subset.
Numeric-looking columns can be coerced to a canonical float first, so string- and
numeric-typed copies of the same snapshot (e.g. socrata parquet vs prod csv)
compare equal. Directory layout and keep/move policy belong to the caller; see
tools/raw_fixes/AGENTS.md for how one-off scripts use these.
"""

import hashlib
import json
import multiprocessing
import os
from collections import defaultdict
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

# ID-like columns kept as text: coercing them to float would silently drop
# leading zeros (fips '06075') and could collapse distinct ids into one.
STRING_COLUMNS = frozenset({"fips", "county", "hsa", "hsa_nci_id"})


def file_columns(f: Path, ignore: frozenset[str] = frozenset()) -> frozenset[str]:
    """Column names of a .csv/.csv.gz/.parquet file, minus IGNORE."""
    import polars as pl

    if f.suffix == ".parquet":
        cols = pl.read_parquet(f, n_rows=0).columns
    else:
        cols = pl.read_csv(f, n_rows=0, null_values=["NA"], infer_schema_length=0).columns
    return frozenset(cols) - ignore


def data_hash(
    f: Path, cols: list[str], *, normalize_numeric: bool = True, string_columns: frozenset[str] = STRING_COLUMNS
) -> str:
    """Order-independent hash of F's rows on COLS."""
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
            if cast_col.null_count() != df[col].null_count():
                continue
            # Past 2**53 distinct integers share a float, so leave them as text:
            # a missed duplicate is safe, a false one deletes real data.
            if (cast_col.abs() >= 2**53).any():
                continue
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


def _hash_task(task: tuple[Path, tuple[str, ...], bool, frozenset[str]]) -> tuple[Path, tuple[str, ...], str]:
    f, si_key, normalize_numeric, string_columns = task
    return f, si_key, data_hash(f, list(si_key), normalize_numeric=normalize_numeric, string_columns=string_columns)


def find_duplicate_components(
    files: list[Path],
    col_sets: dict[Path, frozenset[str]],
    *,
    superset: bool = True,
    normalize_numeric: bool = True,
    string_columns: frozenset[str] = STRING_COLUMNS,
) -> tuple[dict[Path, list[Path]], dict[tuple[Path, tuple[str, ...]], str]]:
    """Group files into connected components of candidate duplicates (union-find).

    With superset matching, every file whose columns are a superset of some
    distinct column set Si is hashed on Si; files sharing a hash under any Si are
    unioned, so cross-schema dups (matched on the smaller schema) join the same
    component. Without it, files are matched only on their own full column set.

    Returns (components, hashes), where hashes maps (file, sorted columns) to the
    file's data hash on those columns. A component can hold files that disagree
    on columns outside the shared ones, so pass it to `plan_keeps` rather than
    deleting all but one file.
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
        for fut in as_completed([pool.submit(_hash_task, t) for t in tasks]):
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


def plan_keeps(
    components: dict[Path, list[Path]],
    col_sets: dict[Path, frozenset[str]],
    hashes: dict[tuple[Path, tuple[str, ...]], str],
    *,
    tiebreak: Callable[[Path], object],
) -> list[tuple[Path, list[Path]]]:
    """Pick (keep, deletes) sets from duplicate components, keeping the richest file.

    Among the files with the most columns, the one with the smallest TIEBREAK wins.
    A file is deleted only if the kept file has all of its columns and the same
    data on them. Files in the component that the kept file doesn't cover go
    through the same selection again among themselves.
    """

    def _covers(keep: Path, f: Path) -> bool:
        key = tuple(sorted(col_sets[f]))
        return col_sets[f] <= col_sets[keep] and hashes.get((keep, key)) == hashes[(f, key)]

    dup_sets: list[tuple[Path, list[Path]]] = []
    for comp in components.values():
        remaining = list(comp)
        while len(remaining) > 1:
            max_cols = max(len(col_sets[f]) for f in remaining)
            keep = min((f for f in remaining if len(col_sets[f]) == max_cols), key=tiebreak)
            deletes = [f for f in remaining if f != keep and _covers(keep, f)]
            remaining = [f for f in remaining if f != keep and f not in deletes]
            if deletes:
                dup_sets.append((keep, deletes))
    return dup_sets
