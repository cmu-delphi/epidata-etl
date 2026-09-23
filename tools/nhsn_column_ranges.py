"""
Compute per-column range statistics from the most recent NHSN raw CSV and
inline them into the existing tables in potential_columns.md.

Each table row whose first cell is a backtick-quoted fieldName gets
min | q25 | median | mean | q75 | max appended.
Re-running is idempotent: existing stat columns are replaced.

Usage:
    uv run tools/nhsn_column_ranges.py [--raw-dir PATH] [--md PATH] [--dry-run]

# /// script
# requires-python = ">=3.12"
# dependencies = ["polars"]
# ///
"""

import argparse
import re
from pathlib import Path

import polars as pl

RAW_DIR = Path(__file__).parent / "nhsn_raw_data" / "organized_data"
MD_PATH = Path(__file__).parent.parent / "dags" / "delphi_nhsn" / "potential_columns.md"

STAT_COLS = ("min", "q25", "median", "mean", "q75", "max")

# Marker appended to table header lines so re-runs can strip old stat columns.
STAT_MARKER = " min | q25 |"


def latest_csv(raw_dir: Path) -> Path:
    csvs = sorted(raw_dir.glob("**/*.csv.gz"))
    if not csvs:
        raise FileNotFoundError(f"No .csv.gz files found under {raw_dir}")
    return csvs[-1]


def compute_stats(path: Path) -> dict[str, dict]:
    df = pl.read_csv(path, infer_schema_length=10000)
    numeric_cols = [
        col
        for col, dtype in zip(df.columns, df.dtypes)
        if dtype
        in (pl.Float64, pl.Float32, pl.Int64, pl.Int32, pl.Int16, pl.Int8, pl.UInt64, pl.UInt32, pl.UInt16, pl.UInt8)
    ]

    stats = {}
    for col in numeric_cols:
        series = df[col].drop_nulls()
        if series.is_empty():
            continue
        stats[col] = {
            "min": series.min(),
            "q25": series.quantile(0.25, interpolation="linear"),
            "median": series.median(),
            "mean": series.mean(),
            "q75": series.quantile(0.75, interpolation="linear"),
            "max": series.max(),
        }
    return stats


def fmt(val) -> str:
    if val is None:
        return ""
    if isinstance(val, float):
        if val == int(val):
            return str(int(val))
        return f"{val:.4g}"
    return str(val)


def strip_stat_cols(line: str) -> str:
    """Remove previously appended stat columns from a pipe-delimited line."""
    cells = line.split("|")
    # Stat columns start after the first occurrence of " min " header cell.
    # More robustly: drop the last len(STAT_COLS) non-empty trailing cells.
    # We detect them by presence of STAT_MARKER on the header, but for data/sep
    # rows we just drop the last N cells. Caller controls when to invoke this.
    return "|".join(cells[: -(len(STAT_COLS) + 1)]) + "|"


def pad(val: str, width: int) -> str:
    return val.ljust(width)


def process_markdown(text: str, stats: dict[str, dict]) -> str:
    # Pre-compute max widths for each stat column across all known values.
    widths: dict[str, int] = {col: len(col) for col in STAT_COLS}
    for row in stats.values():
        for col in STAT_COLS:
            widths[col] = max(widths[col], len(fmt(row[col])))

    stat_header_suffix = " " + " | ".join(pad(col, widths[col]) for col in STAT_COLS) + " |"
    stat_sep_suffix = "+" + "+".join("-" * (widths[col] + 2) for col in STAT_COLS) + "|"

    lines = text.splitlines()
    out = []
    in_stat_table = False  # True while inside a table that has fieldName rows

    for ii, line in enumerate(lines):
        # Detect table separator rows (contain | and ----).
        is_sep = bool(re.match(r"^\|[-|+ ]+\|$", line))
        is_table = line.startswith("|")

        if not is_table:
            in_stat_table = False
            out.append(line)
            continue

        # Strip previously injected stat columns if present.
        had_stats = STAT_MARKER in line
        if had_stats:
            line = strip_stat_cols(line)

        if is_sep:
            if in_stat_table:
                out.append(line.rstrip("|") + stat_sep_suffix)
            else:
                out.append(line)
            continue

        # Data or header row — split on |.
        cells = [c.strip() for c in line.split("|")]
        # cells[0] and cells[-1] are empty (outside leading/trailing |).
        inner = cells[1:-1]
        if not inner:
            out.append(line)
            continue

        first = inner[0]

        # Header row: first cell is literal "fieldName".
        if first == "fieldName":
            in_stat_table = True
            out.append(line + stat_header_suffix)
            continue

        # Data row with a backtick-quoted fieldName.
        field_match = re.match(r"^`([^`]+)`$", first)
        if field_match and in_stat_table:
            field = field_match.group(1)
            row_stats = stats.get(field)
            if row_stats:
                suffix = " " + " | ".join(pad(fmt(row_stats[col]), widths[col]) for col in STAT_COLS) + " |"
            else:
                suffix = " " + " | ".join(pad("", widths[col]) for col in STAT_COLS) + " |"
            out.append(line + suffix)
            continue

        out.append(line)

    return "\n".join(out) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--md", type=Path, default=MD_PATH)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    csv_path = latest_csv(args.raw_dir)
    print(f"Reading {csv_path}")

    stats = compute_stats(csv_path)
    print(f"Computed stats for {len(stats)} numeric columns")

    text = args.md.read_text()

    # Strip the old appended section if present.
    text = re.sub(r"\n---\n\n## 20\. Range Statistics.*$", "", text, flags=re.DOTALL)

    result = process_markdown(text, stats)

    if args.dry_run:
        # Print a few representative lines.
        for line in result.splitlines():
            if "fieldName" in line or "`num" in line or "`pct" in line:
                print(line)
    else:
        args.md.write_text(result)
        print(f"Updated {args.md}")


if __name__ == "__main__":
    main()
