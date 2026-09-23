"""
Generate or validate dags/delphi_nhsn/utils/column_map.csv from a raw NHSN file.

Rules encode the NHSN column naming grammar deterministically so that new
columns get correct target names and rate_like flags automatically.

Usage:
    # Validate existing column_map.csv against the latest raw file:
    uv run tools/nhsn_generate_column_map.py --validate

    # Write a freshly generated column_map.csv:
    uv run tools/nhsn_generate_column_map.py --write

    # Print what would change without writing:
    uv run tools/nhsn_generate_column_map.py --diff

# /// script
# requires-python = ">=3.12"
# dependencies = ["polars"]
# ///
"""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

import polars as pl

RAW_DIR = Path(__file__).parent / "nhsn_raw_data" / "organized_data"
MAP_PATH = Path(__file__).parent.parent / "dags" / "delphi_nhsn" / "utils" / "column_map.csv"

# ---------------------------------------------------------------------------
# NHSN source grammar tokens
# ---------------------------------------------------------------------------

_PATHOGENS = [
    ("confc19", "covid"),
    ("confflu", "flu"),  # note double-f: conf + flu
    ("confrsv", "rsv"),
    ("conf", None),  # combined (all pathogens), no pathogen token in target
]

_METRICS = [
    ("hosppats", "inpatients"),
    ("icupats", "icu_patients"),
    ("newadm", "confirmed_admissions"),
    ("inptbeds", "inpatient_beds"),
    ("icubeds", "icu_beds"),
]

# Composite age tokens (ped0to4 etc.) must come before simple tokens so the
# longer match wins. The group prefix (ped/adult) is dropped in the target.
_AGES = [
    ("ped0to4", "0_4"),
    ("ped5to17", "5_17"),
    ("adult18to49", "18_49"),
    ("adult50to64", "50_64"),
    ("adult65to74", "65_74"),
    ("adult75plus", "75"),
    ("0to4", "0_4"),
    ("5to17", "5_17"),
    ("18to49", "18_49"),
    ("50to64", "50_64"),
    ("65to74", "65_74"),
    ("75plus", "75"),
    ("adult", "adult"),
    ("ped", "ped"),
    ("unk", "unk_age"),
]

# Identifiers that map to non-DOUBLE PRECISION targets.
_IDENTIFIERS: dict[str, tuple[str, str, bool]] = {
    "weekendingdate": ("DATE", "time_value", False),
    "jurisdiction": ("TEXT", "geo_value", False),
}

# Columns present in raw data that should not appear in column_map.csv.
_SKIP: set[str] = {"respseason"}

# ---------------------------------------------------------------------------
# NHSN uses truncated names for some abs_chg companions to *perchosprep cols.
# These cannot be derived algorithmically, so they are hardcoded here.
# Format: src → (abs_chg_target, rate_like)
# ---------------------------------------------------------------------------
_TRUNCATED_ABS_CHG: dict[str, tuple[str, bool]] = {
    # icupatsperch = abs_chg of icupatsperchosprep
    "totalconfc19icupatsperch": ("abs_chg_hosprep_pct_covid_icu_patients_ew", True),
    "totalconffluicupatsperch": ("abs_chg_hosprep_pct_flu_icu_patients_ew", True),
    "totalconfrsvicupatsperch": ("abs_chg_hosprep_pct_rsv_icu_patients_ew", True),
    # percho = abs_chg of perchosprep (newadm total)
    "totalconfc19newadmpercho": ("abs_chg_hosprep_pct_confirmed_admissions_covid_ew", True),
    "totalconfflunewadmpercho": ("abs_chg_hosprep_pct_confirmed_admissions_flu_ew", True),
    "totalconfrsvnewadmpercho": ("abs_chg_hosprep_pct_confirmed_admissions_rsv_ew", True),
    # perchospre / perchos = truncated perchosprep abs_chg (bed metrics)
    "numinptbedsoccperchospre": ("abs_chg_hosprep_pct_inpatient_beds_occupied_ew", True),
    "numicubedsoccperchosprepabschg": ("abs_chg_hosprep_pct_icu_beds_occupied_ew", True),
    "pctinptbedsoccperchospre": ("abs_chg_hosprep_pct_inpatient_beds_occupied_pct_ew", True),
    "pctconfc19inptbedspercho": ("abs_chg_hosprep_pct_inpatient_beds_covid_pct_ew", True),
    "pctconffluinptbedspercho": ("abs_chg_hosprep_pct_inpatient_beds_flu_pct_ew", True),
    "pctconfrsvinptbedspercho": ("abs_chg_hosprep_pct_inpatient_beds_rsv_pct_ew", True),
    "pctconfc19icubedsperchos": ("abs_chg_hosprep_pct_icu_beds_covid_pct_ew", True),
    "pctconffluicubedsperchos": ("abs_chg_hosprep_pct_icu_beds_flu_pct_ew", True),
    "pctconfrsvicubedsperchos": ("abs_chg_hosprep_pct_icu_beds_rsv_pct_ew", True),
}

# Truncated % reporting columns (per / adultp) that look like hosprep_pct rows.
# Format: src → (target, rate_like)
_TRUNCATED_PCT_REPORT: dict[str, tuple[str, bool]] = {
    "totalconfc19newadmpedper": ("hosprep_pct_confirmed_admissions_covid_ped_ew", True),
    "totalconfc19newadmadultp": ("hosprep_pct_confirmed_admissions_covid_adult_ew", True),
    "totalconfflunewadmpedper": ("hosprep_pct_confirmed_admissions_flu_ped_ew", True),
    "totalconfflunewadmadultp": ("hosprep_pct_confirmed_admissions_flu_adult_ew", True),
    "totalconfrsvnewadmpedper": ("hosprep_pct_confirmed_admissions_rsv_ped_ew", True),
    "totalconfrsvnewadmadultp": ("hosprep_pct_confirmed_admissions_rsv_adult_ew", True),
}

# Lookup for all edge-case columns (union of above with their abs_chg partners).
_LOOKUP: dict[str, tuple[str, bool]] = {
    **_TRUNCATED_ABS_CHG,
    **_TRUNCATED_PCT_REPORT,
    # _1 suffix variants: abs_chg of their base perc columns
    "totalconfc19hosppatsperc_1": ("abs_chg_hosprep_pct_covid_inpatients_ew", True),
    "totalconffluhosppatsperc_1": ("abs_chg_hosprep_pct_flu_inpatients_ew", True),
    "totalconfrsvhosppatsperc_1": ("abs_chg_hosprep_pct_rsv_inpatients_ew", True),
    "totalconfc19newadmpedper_1": ("abs_chg_hosprep_pct_confirmed_admissions_covid_ped_ew", True),
    "totalconfc19newadmadultp_1": ("abs_chg_hosprep_pct_confirmed_admissions_covid_adult_ew", True),
    "totalconfflunewadmpedper_1": ("abs_chg_hosprep_pct_confirmed_admissions_flu_ped_ew", True),
    "totalconfflunewadmadultp_1": ("abs_chg_hosprep_pct_confirmed_admissions_flu_adult_ew", True),
    "totalconfrsvnewadmpedper_1": ("abs_chg_hosprep_pct_confirmed_admissions_rsv_ped_ew", True),
    "totalconfrsvnewadmadultp_1": ("abs_chg_hosprep_pct_confirmed_admissions_rsv_adult_ew", True),
}

# ---------------------------------------------------------------------------
# Token parsing helpers
# ---------------------------------------------------------------------------


def _strip_suffix(name: str, suffix: str) -> tuple[str, bool]:
    if name.endswith(suffix):
        return name[: -len(suffix)], True
    return name, False


def _strip_prefix(name: str, prefix: str) -> tuple[str, bool]:
    if name.startswith(prefix):
        return name[len(prefix) :], True
    return name, False


def _match_token(name: str, tokens: list[tuple[str, str]]) -> tuple[str, str | None]:
    """Strip the first matching token from the start of name."""
    for src, tgt in tokens:
        if name.startswith(src):
            return name[len(src) :], tgt
    return name, None


# ---------------------------------------------------------------------------
# Core parser
# ---------------------------------------------------------------------------


def _parse(src: str) -> tuple[str, str, bool] | None:
    """
    Return (pg_type, target, rate_like) for a source column name,
    or None if the column cannot be parsed (flagged for manual review).
    """
    if src in _IDENTIFIERS:
        return _IDENTIFIERS[src]

    if src in _LOOKUP:
        target, rate_like = _LOOKUP[src]
        return "DOUBLE PRECISION", target, rate_like

    name = src
    abs_chg = False
    pct_chg = False
    per100k = False
    seasonal = False
    threshold = None
    pct_report = False  # % hospitals reporting
    n_report = False  # N hospitals reporting (count)

    # --- Suffix stripping (order matters: longest/most-specific first) ---

    name, abs_chg = _strip_suffix(name, "abschg")

    for t in ("above90pct", "above80pct"):
        name, hit = _strip_suffix(name, t)
        if hit:
            threshold = t.replace("above", "").replace("pct", "")
            break

    name, seasonal = _strip_suffix(name, "cumulativeseasonalsum")
    name, pct_chg = _strip_suffix(name, "pctchg")
    name, per100k = _strip_suffix(name, "per100k")

    # Hosprep reporting suffixes — strip longest match first.
    for suffix in ("perchosprep", "hosprep"):
        name, hit = _strip_suffix(name, suffix)
        if hit:
            pct_report = suffix.startswith("perc")
            n_report = not pct_report
            break
    else:
        # Short perc (total...hosppatsperc, total...icupatsperchosprep stripped to perc)
        name, hit = _strip_suffix(name, "perc")
        if hit:
            pct_report = True

    # --- Prefix stripping ---
    pct_prefix = False
    for prefix in ("pct", "num", "total"):
        name, hit = _strip_prefix(name, prefix)
        if hit:
            pct_prefix = prefix == "pct"
            break

    # --- Core tokens ---
    name, pathogen = _match_token(name, _PATHOGENS)
    name, metric = _match_token(name, _METRICS)

    # ICU qualifier — only for hosppats (e.g. hosppatsicu); placed after age in target.
    icu_qual = False
    if metric == "inpatients":
        name, icu_qual = _strip_prefix(name, "icu")

    # Occupied qualifier (bed metrics only)
    name, occupied = _strip_prefix(name, "occ")

    # Age
    name, age = _match_token(name, _AGES)

    # Should be fully consumed
    if name:
        return None

    # --- Target reconstruction ---

    # Threshold flags are their own format
    if threshold and pathogen:
        return ("DOUBLE PRECISION", f"flag_hosprep_{pathogen}_admissions_above{threshold}pct_ew", True)

    if metric is None:
        return None

    # Build ordered parts
    if metric == "confirmed_admissions":
        parts = ["confirmed_admissions"] + ([pathogen] if pathogen else [])
    elif metric in ("inpatient_beds", "icu_beds"):
        parts = [metric]
        if pathogen:
            parts.append(pathogen)
        if occupied:
            parts.append("occupied")
    elif metric in ("inpatients", "icu_patients"):
        parts = ([pathogen] if pathogen else []) + [metric]
    else:
        return None

    if age:
        parts.append(age)
    if icu_qual:
        parts.append("icu")

    base = "_".join(parts)

    # Scale
    if per100k:
        scale, rate_like = "_per100k_ew", False
    elif pct_chg:
        scale, rate_like = "_chg_pct_ew", True
    elif seasonal:
        scale, rate_like = "_cumulative_ew", False
    elif pct_prefix:
        scale, rate_like = "_pct_ew", True
    else:
        scale, rate_like = "_ew", False

    # Apply hosprep reporting context
    if pct_report:
        target = f"hosprep_pct_{base}_pct_ew" if pct_prefix else f"hosprep_pct_{base}_ew"
        rate_like = True
    elif n_report:
        target = f"hosprep_{base}_pct_ew" if pct_prefix else f"hosprep_{base}_ew"
        rate_like = False
    else:
        target = base + scale

    if abs_chg:
        target = f"abs_chg_{target}"
        rate_like = True

    return "DOUBLE PRECISION", target, rate_like


# ---------------------------------------------------------------------------
# File helpers
# ---------------------------------------------------------------------------


def _latest_csv(raw_dir: Path) -> Path:
    csvs = sorted(raw_dir.glob("**/*.csv.gz"))
    if not csvs:
        raise FileNotFoundError(f"No .csv.gz files found under {raw_dir}")
    return csvs[-1]


def _numeric_columns(path: Path) -> list[str]:
    df = pl.read_csv(path, infer_schema_length=10000)
    numeric = {pl.Float64, pl.Float32, pl.Int64, pl.Int32, pl.Int16, pl.Int8, pl.UInt64, pl.UInt32, pl.UInt16, pl.UInt8}
    return [col for col, dtype in zip(df.columns, df.dtypes) if dtype in numeric]


def _all_columns(path: Path) -> list[str]:
    """Return all column names in their original order."""
    df = pl.read_csv(path, infer_schema_length=10000, n_rows=0)
    return df.columns


def _load_existing(path: Path) -> tuple[list[str], dict[str, tuple[str, str, bool]]]:
    """Return (ordered src keys, src → (pg_type, target, rate_like))."""
    order = []
    mapping = {}
    with open(path) as fh:
        for row in csv.DictReader(fh):
            order.append(row["src"])
            mapping[row["src"]] = (row["pg_type"], row["target"], row["rate_like"] == "True")
    return order, mapping


def _generate(raw_path: Path) -> list[tuple[str, str, str, bool]]:
    """Generate rows for all columns in the raw file."""
    rows = []
    unknowns = []
    for col in _all_columns(raw_path):
        if col in _SKIP:
            continue
        result = _parse(col)
        if result is None:
            unknowns.append(col)
        else:
            pg_type, target, rate_like = result
            rows.append((col, pg_type, target, rate_like))
    return rows, unknowns


def _write(rows: list[tuple], path: Path, existing_order: list[str]) -> None:
    """Write rows in existing order, with new columns appended at the end."""
    by_src = {src: (pg_type, target, rate_like) for src, pg_type, target, rate_like in rows}
    ordered = [(src, *by_src[src]) for src in existing_order if src in by_src]
    new_srcs = [src for src, *_ in rows if src not in set(existing_order)]
    for src in new_srcs:
        ordered.append((src, *by_src[src]))

    with open(path, "w", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(["src", "pg_type", "target", "rate_like"])
        for src, pg_type, target, rate_like in ordered:
            writer.writerow([src, pg_type, target, rate_like])


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _validate(raw_path: Path, map_path: Path) -> int:
    _, existing = _load_existing(map_path)
    rows, unknowns = _generate(raw_path)
    errors = 0
    for src, pg_type, target, rate_like in rows:
        if src not in existing:
            print(f"NEW     {src!r:55s}  →  {target}")
            continue
        _, ex_target, ex_rl = existing[src]
        if ex_target != target or ex_rl != rate_like:
            print(f"MISMATCH {src!r}")
            print(f"  existing  target={ex_target!r}  rate_like={ex_rl}")
            print(f"  generated target={target!r}  rate_like={rate_like}")
            errors += 1
    if unknowns:
        print(f"\nUNKNOWN ({len(unknowns)}) — add to _LOOKUP in this script:")
        for col in unknowns:
            print(f"  {col}")
        errors += len(unknowns)
    if errors == 0:
        print("OK — all columns match.")
    return errors


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--validate", action="store_true", help="Compare generated map to existing CSV")
    group.add_argument("--diff", action="store_true", help="Print what would change (no write)")
    group.add_argument("--write", action="store_true", help="Overwrite column_map.csv")
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--map", type=Path, default=MAP_PATH)
    args = parser.parse_args()

    raw_path = _latest_csv(args.raw_dir)
    print(f"Raw file: {raw_path}", file=sys.stderr)

    if args.validate:
        sys.exit(_validate(raw_path, args.map))

    rows, unknowns = _generate(raw_path)
    if unknowns:
        print(f"WARNING: {len(unknowns)} unknown column(s) — add to _LOOKUP:", file=sys.stderr)
        for col in unknowns:
            print(f"  {col}", file=sys.stderr)

    if args.diff:
        ex_order, existing = _load_existing(args.map)
        for src, pg_type, target, rate_like in rows:
            ex = existing.get(src)
            if ex is None:
                print(f"+ {src},{pg_type},{target},{rate_like}")
            elif (ex[1], ex[2]) != (target, rate_like):
                print(f"- {src},{ex[0]},{ex[1]},{ex[2]}")
                print(f"+ {src},{pg_type},{target},{rate_like}")

    if args.write:
        ex_order, _ = _load_existing(args.map)
        _write(rows, args.map, ex_order)
        print(f"Wrote {len(rows)} rows to {args.map}")


if __name__ == "__main__":
    main()
