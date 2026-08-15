# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb",
#   "typer",
#   "polars",
#   "matplotlib",
#   "pyarrow",
# ]
# ///
"""Source-quality analysis of raw CDC FluView archival pulls, independent of any ETL pipeline.

Run with: uv run tools/fluview_source_quality.py <build|residuals|participation|all>
See tools/fluview_source_quality.md for the data model and methodology.
"""

from __future__ import annotations

import io
import re
import shutil
import time
import zipfile
from pathlib import Path
from typing import Optional

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import polars as pl
import tarfile
import typer

app = typer.Typer(add_completion=False, help=__doc__)

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parent.parent
ARCHIVE_PATH = REPO_ROOT / "_local" / "flu_data_archive.tar.gz"
OUT_DIR = REPO_ROOT / "_local" / "fluview_source_quality"
RAW_DIR = OUT_DIR / "raw"
BATCH_DIR = OUT_DIR / "_batches"
PLOT_DIR = OUT_DIR / "plots"

BATCH_SIZE = 500
LOG_EVERY = 1000

# ---------------------------------------------------------------------------
# Palette (dataviz skill reference palette, static-PNG subset)
# ---------------------------------------------------------------------------
INK_PRIMARY = "#0b0b0b"
INK_SECONDARY = "#52514e"
INK_MUTED = "#898781"
GRID = "#e1e0d9"
SURFACE = "#fcfcfb"
STATUS_REPORTED = "#2a78d6"  # categorical slot 1 (blue)
STATUS_SUPPRESSED = "#eb6834"  # categorical slot 2 (orange)
STATUS_ABSENT = "#c3c2b7"  # baseline/axis gray
DIVERGING_BLUE = "#256abf"
DIVERGING_RED = "#e34948"

# ---------------------------------------------------------------------------
# Geo hierarchy, transcribed from delphi-epidata's fluview_locations.py
# (cdc_to_delphi) and delphi.utils.geo.locations.Locations. Raw CDC region
# names (lowercased) map to two/three-letter codes; codes are then grouped
# into the HHS-region and census-division partitions of the same 54 atoms
# that "national" totals over. Guam, American Samoa, and the Commonwealth of
# the Northern Mariana Islands appear as raw States-tier rows in some FluView
# CSVs but are NOT part of any HHS region, census division, or the national
# total in this hierarchy -- they are excluded from residual aggregation by
# construction (the inner joins below only keep the 54 mapped atoms).
# ---------------------------------------------------------------------------

STATE_CODE: dict[str, str] = {
    "alabama": "al",
    "alaska": "ak",
    "arizona": "az",
    "arkansas": "ar",
    "california": "ca",
    "colorado": "co",
    "connecticut": "ct",
    "delaware": "de",
    "florida": "fl",
    "georgia": "ga",
    "hawaii": "hi",
    "idaho": "id",
    "illinois": "il",
    "indiana": "in",
    "iowa": "ia",
    "kansas": "ks",
    "kentucky": "ky",
    "louisiana": "la",
    "maine": "me",
    "maryland": "md",
    "massachusetts": "ma",
    "michigan": "mi",
    "minnesota": "mn",
    "mississippi": "ms",
    "missouri": "mo",
    "montana": "mt",
    "nebraska": "ne",
    "nevada": "nv",
    "new hampshire": "nh",
    "new jersey": "nj",
    "new mexico": "nm",
    "new york": "ny_minus_jfk",  # rest-of-state, excludes NYC -- see Locations.ny_state_map
    "north carolina": "nc",
    "north dakota": "nd",
    "ohio": "oh",
    "oklahoma": "ok",
    "oregon": "or",
    "pennsylvania": "pa",
    "rhode island": "ri",
    "south carolina": "sc",
    "south dakota": "sd",
    "tennessee": "tn",
    "texas": "tx",
    "utah": "ut",
    "vermont": "vt",
    "virginia": "va",
    "washington": "wa",
    "west virginia": "wv",
    "wisconsin": "wi",
    "wyoming": "wy",
    "american samoa": "as",  # not in hierarchy (no hhs/cen membership)
    "commonwealth of the northern mariana islands": "mp",  # not in hierarchy
    "district of columbia": "dc",
    "guam": "gu",  # not in hierarchy
    "puerto rico": "pr",
    "virgin islands": "vi",
    "new york city": "jfk",
    "chicago": "ord",  # legacy GFT-era city, not in hierarchy
    "los angeles": "lax",  # legacy GFT-era city, not in hierarchy
}

HHS_MAP: dict[str, list[str]] = {
    "hhs1": ["ct", "ma", "me", "nh", "ri", "vt"],
    "hhs2": ["jfk", "nj", "ny_minus_jfk", "pr", "vi"],
    "hhs3": ["dc", "de", "md", "pa", "va", "wv"],
    "hhs4": ["al", "fl", "ga", "ky", "ms", "nc", "sc", "tn"],
    "hhs5": ["il", "in", "mi", "mn", "oh", "wi"],
    "hhs6": ["ar", "la", "nm", "ok", "tx"],
    "hhs7": ["ia", "ks", "mo", "ne"],
    "hhs8": ["co", "mt", "nd", "sd", "ut", "wy"],
    "hhs9": ["az", "ca", "hi", "nv"],
    "hhs10": ["ak", "id", "or", "wa"],
}

CEN_MAP: dict[str, list[str]] = {
    "cen1": ["ct", "ma", "me", "nh", "ri", "vt"],
    "cen2": ["jfk", "nj", "ny_minus_jfk", "pa", "pr", "vi"],
    "cen3": ["il", "in", "mi", "oh", "wi"],
    "cen4": ["ia", "ks", "mn", "mo", "nd", "ne", "sd"],
    "cen5": ["dc", "de", "fl", "ga", "md", "nc", "sc", "va", "wv"],
    "cen6": ["al", "ky", "ms", "tn"],
    "cen7": ["ar", "la", "ok", "tx"],
    "cen8": ["az", "co", "id", "mt", "nm", "nv", "ut", "wy"],
    "cen9": ["ak", "ca", "hi", "or", "wa"],
}

CODE_TO_HHS: dict[str, str] = {code: hhs for hhs, codes in HHS_MAP.items() for code in codes}
CODE_TO_CEN: dict[str, str] = {code: cen for cen, codes in CEN_MAP.items() for code in codes}

HHS_REGION_NAME_TO_CODE = {f"region {i}": f"hhs{i}" for i in range(1, 11)}
CEN_REGION_NAME_TO_CODE = {
    "new england": "cen1",
    "mid-atlantic": "cen2",
    "east north central": "cen3",
    "west north central": "cen4",
    "south atlantic": "cen5",
    "east south central": "cen6",
    "west south central": "cen7",
    "mountain": "cen8",
    "pacific": "cen9",
}

# ---------------------------------------------------------------------------
# CSV column maps: raw CDC header text -> canonical snake_case column name.
# ---------------------------------------------------------------------------

ILINET_COLS: dict[str, str] = {
    "% WEIGHTED ILI": "pct_weighted_ili",
    "%UNWEIGHTED ILI": "pct_unweighted_ili",
    "AGE 0-4": "age_0_4",
    "AGE 25-49": "age_25_49",
    "AGE 25-64": "age_25_64",
    "AGE 5-24": "age_5_24",
    "AGE 50-64": "age_50_64",
    "AGE 65": "age_65",
    "ILITOTAL": "ilitotal",
    "NUM. OF PROVIDERS": "num_providers",
    "TOTAL PATIENTS": "total_patients",
}

CLINICAL_COLS: dict[str, str] = {
    "TOTAL SPECIMENS": "total_specimens",
    "TOTAL A": "total_a",
    "TOTAL B": "total_b",
    "PERCENT POSITIVE": "percent_positive",
    "PERCENT A": "percent_a",
    "PERCENT B": "percent_b",
}

# Public Health Labs' column set grew over time (e.g. "A (H5)" added ~2025);
# this is a superset -- missing columns are filled with NULL per row.
PUBLIC_COLS: dict[str, str] = {
    "TOTAL SPECIMENS": "total_specimens",
    "A (2009 H1N1)": "a_2009_h1n1",
    "A (H3)": "a_h3",
    "A (Subtyping not Performed)": "a_subtyping_not_performed",
    "B": "b",
    "BVic": "bvic",
    "BYam": "byam",
    "H3N2v": "h3n2v",
    "A (H5)": "a_h5",
}

ILINET_CANON = list(ILINET_COLS.values())
CLINICAL_CANON = list(CLINICAL_COLS.values())
PUBLIC_CANON = list(PUBLIC_COLS.values())

BASE_KEYS = ["issue", "tier", "pull_ts", "region_type", "region", "year", "week", "epiweek"]
PUBLIC_KEYS = BASE_KEYS + ["season"]

SCHEMA_ILINET = {
    "issue": pl.Int32,
    "tier": pl.Utf8,
    "pull_ts": pl.Utf8,
    "region_type": pl.Utf8,
    "region": pl.Utf8,
    "year": pl.Int32,
    "week": pl.Int32,
    "epiweek": pl.Int32,
    **{c: pl.Utf8 for c in ILINET_CANON},
}
SCHEMA_CLINICAL = {
    "issue": pl.Int32,
    "tier": pl.Utf8,
    "pull_ts": pl.Utf8,
    "region_type": pl.Utf8,
    "region": pl.Utf8,
    "year": pl.Int32,
    "week": pl.Int32,
    "epiweek": pl.Int32,
    **{c: pl.Utf8 for c in CLINICAL_CANON},
}
SCHEMA_PUBLIC = {
    "issue": pl.Int32,
    "tier": pl.Utf8,
    "pull_ts": pl.Utf8,
    "region_type": pl.Utf8,
    "region": pl.Utf8,
    "year": pl.Int32,
    "week": pl.Int32,
    "epiweek": pl.Int32,
    "season": pl.Utf8,
    **{c: pl.Utf8 for c in PUBLIC_CANON},
}

SOURCES = {
    "ilinet": (BASE_KEYS + ILINET_CANON, SCHEMA_ILINET),
    "clinical": (BASE_KEYS + CLINICAL_CANON, SCHEMA_CLINICAL),
    "public": (PUBLIC_KEYS + PUBLIC_CANON, SCHEMA_PUBLIC),
}

FNAME_RE = re.compile(r"ilinet_(sta|nat|hhs|cen)_(\d{6})_(\d{8})_(\d{6})\.zip$")


# ---------------------------------------------------------------------------
# build: stream the tar, parse CSVs in memory, write batched parquet
# ---------------------------------------------------------------------------


def _new_accum() -> dict[str, dict[str, list]]:
    return {src: {k: [] for k in keys} for src, (keys, _schema) in SOURCES.items()}


def _parse_year_week_csv(
    text: str,
    tier: str,
    issue: int,
    pull_ts: str,
    accum: dict[str, list],
    value_map: dict[str, str],
    canon_cols: list[str],
) -> None:
    """Parse ILINet.csv / *_Clinical_Labs.csv: always REGION TYPE,REGION,YEAR,WEEK,... ."""
    lines = text.splitlines()
    if len(lines) < 3:
        return
    header = [h.strip() for h in lines[1].split(",")]
    idx = {canon: header.index(raw) for raw, canon in value_map.items() if raw in header}
    for line in lines[2:]:
        if not line:
            continue
        row = line.split(",")
        if len(row) < 4:
            continue
        region_type, region, year_s, week_s = row[0], row[1], row[2], row[3]
        year = int(year_s) if year_s.isdigit() else None
        week = int(week_s) if week_s.isdigit() else None
        epiweek = year * 100 + week if year is not None and week is not None else None
        accum["issue"].append(issue)
        accum["tier"].append(tier)
        accum["pull_ts"].append(pull_ts)
        accum["region_type"].append(region_type)
        accum["region"].append(region)
        accum["year"].append(year)
        accum["week"].append(week)
        accum["epiweek"].append(epiweek)
        for canon in canon_cols:
            i = idx.get(canon)
            accum[canon].append(row[i] if i is not None and i < len(row) else None)


def _parse_public_csv(text: str, tier: str, issue: int, pull_ts: str, accum: dict[str, list]) -> None:
    """Parse *_Public_Health_Labs.csv: sta-tier uses SEASON_DESCRIPTION, nat/hhs/cen use YEAR,WEEK."""
    lines = text.splitlines()
    if len(lines) < 3:
        return
    header = [h.strip() for h in lines[1].split(",")]
    year_week_mode = len(header) > 2 and header[2] == "YEAR"
    idx = {canon: header.index(raw) for raw, canon in PUBLIC_COLS.items() if raw in header}
    for line in lines[2:]:
        if not line:
            continue
        row = line.split(",")
        if len(row) < 3:
            continue
        region_type, region = row[0], row[1]
        if year_week_mode:
            year_s, week_s = row[2], row[3]
            year = int(year_s) if year_s.isdigit() else None
            week = int(week_s) if week_s.isdigit() else None
            epiweek = year * 100 + week if year is not None and week is not None else None
            season = None
        else:
            year = week = epiweek = None
            season = row[2]
        accum["issue"].append(issue)
        accum["tier"].append(tier)
        accum["pull_ts"].append(pull_ts)
        accum["region_type"].append(region_type)
        accum["region"].append(region)
        accum["year"].append(year)
        accum["week"].append(week)
        accum["epiweek"].append(epiweek)
        accum["season"].append(season)
        for canon in PUBLIC_CANON:
            i = idx.get(canon)
            accum[canon].append(row[i] if i is not None and i < len(row) else None)


def _parse_zip(zf: zipfile.ZipFile, tier: str, issue: int, pull_ts: str, accum: dict[str, dict[str, list]]) -> None:
    names = zf.namelist()
    ilinet_name = next((n for n in names if n.endswith("ILINet.csv")), None)
    clinical_name = next((n for n in names if n.endswith("NREVSS_Clinical_Labs.csv")), None)
    public_name = next((n for n in names if n.endswith("NREVSS_Public_Health_Labs.csv")), None)
    if ilinet_name:
        text = zf.read(ilinet_name).decode("utf-8", errors="replace")
        _parse_year_week_csv(text, tier, issue, pull_ts, accum["ilinet"], ILINET_COLS, ILINET_CANON)
    if clinical_name:
        text = zf.read(clinical_name).decode("utf-8", errors="replace")
        _parse_year_week_csv(text, tier, issue, pull_ts, accum["clinical"], CLINICAL_COLS, CLINICAL_CANON)
    if public_name:
        text = zf.read(public_name).decode("utf-8", errors="replace")
        _parse_public_csv(text, tier, issue, pull_ts, accum["public"])


def _flush_batch(accum: dict[str, list], source: str, batch_idx: int) -> None:
    any_key = next(iter(accum))
    if not accum[any_key]:
        return
    _keys, schema = SOURCES[source]
    df = pl.DataFrame(accum, schema=schema)
    out_dir = BATCH_DIR / source
    out_dir.mkdir(parents=True, exist_ok=True)
    df.write_parquet(out_dir / f"part_{batch_idx:05d}.parquet")
    for k in accum:
        accum[k].clear()


def _combine_batches() -> None:
    con = duckdb.connect()
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    for source in SOURCES:
        src_dir = BATCH_DIR / source
        parts = sorted(src_dir.glob("part_*.parquet")) if src_dir.exists() else []
        if not parts:
            print(f"  no batches for {source}, skipping combine")
            continue
        glob_pat = str(src_dir / "part_*.parquet")
        out_path = RAW_DIR / f"{source}.parquet"
        con.execute(f"COPY (SELECT * FROM read_parquet('{glob_pat}')) TO '{out_path}' (FORMAT PARQUET)")
        n = con.execute(f"SELECT count(*) FROM read_parquet('{out_path}')").fetchone()[0]
        print(f"  wrote {out_path} ({n:,} rows)")
    con.close()
    shutil.rmtree(BATCH_DIR, ignore_errors=True)


@app.command()
def build(limit: Optional[int] = typer.Option(None, "--limit", help="max number of ilinet zips to process")) -> None:
    """Stream the tar archive, parse all ilinet_{sta,nat,hhs,cen} zips, write raw parquet."""
    if not ARCHIVE_PATH.exists():
        raise typer.BadParameter(f"archive not found: {ARCHIVE_PATH}")
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for source in SOURCES:
        (BATCH_DIR / source).mkdir(parents=True, exist_ok=True)

    accum = _new_accum()
    batch_idx = {src: 0 for src in SOURCES}
    n_zips = 0
    n_bad = 0
    t0 = time.time()

    with tarfile.open(ARCHIVE_PATH, "r:gz") as tar:
        for member in tar:
            if not member.isfile():
                continue
            m = FNAME_RE.search(member.name)
            if not m:
                continue
            tier, issue_s, date_s, time_s = m.groups()
            issue = int(issue_s)
            pull_ts = f"{date_s}_{time_s}"
            fobj = tar.extractfile(member)
            if fobj is None:
                continue
            data = fobj.read()
            try:
                zf = zipfile.ZipFile(io.BytesIO(data))
            except zipfile.BadZipFile:
                n_bad += 1
                print(f"  WARN: bad zip {member.name}")
                continue
            _parse_zip(zf, tier, issue, pull_ts, accum)
            n_zips += 1

            if n_zips % BATCH_SIZE == 0:
                for source in SOURCES:
                    _flush_batch(accum[source], source, batch_idx[source])
                    batch_idx[source] += 1
            if n_zips % LOG_EVERY == 0:
                elapsed = time.time() - t0
                print(f"  processed {n_zips} zips in {elapsed:.0f}s ({n_zips / elapsed:.1f}/s), {n_bad} bad zips")
            if limit is not None and n_zips >= limit:
                break

    for source in SOURCES:
        _flush_batch(accum[source], source, batch_idx[source])
        batch_idx[source] += 1

    elapsed = time.time() - t0
    print(f"parsed {n_zips} zips ({n_bad} bad) in {elapsed:.0f}s, combining batches...")
    _combine_batches()
    print("build complete.")


# ---------------------------------------------------------------------------
# residuals
# ---------------------------------------------------------------------------


def _sql_values(pairs: list[tuple[str, str]]) -> str:
    return ", ".join("('{}', '{}')".format(a.replace("'", "''"), b.replace("'", "''")) for a, b in pairs)


def _build_geo_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE state_code AS
        SELECT * FROM (VALUES {_sql_values(list(STATE_CODE.items()))}) AS t(region, code)
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE hhs_region_code AS
        SELECT * FROM (VALUES {_sql_values(list(HHS_REGION_NAME_TO_CODE.items()))}) AS t(region, code)
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE cen_region_code AS
        SELECT * FROM (VALUES {_sql_values(list(CEN_REGION_NAME_TO_CODE.items()))}) AS t(region, code)
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE code_to_hhs AS
        SELECT * FROM (VALUES {_sql_values(list(CODE_TO_HHS.items()))}) AS t(code, hhs_code)
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE code_to_cen AS
        SELECT * FROM (VALUES {_sql_values(list(CODE_TO_CEN.items()))}) AS t(code, cen_code)
        """
    )


def _build_latest_pull_tables(con: duckdb.DuckDBPyConnection, source: str) -> None:
    path = RAW_DIR / f"{source}.parquet"
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE latest_pulls AS
        SELECT tier, issue, max(pull_ts) AS pull_ts
        FROM read_parquet('{path}')
        GROUP BY tier, issue
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE nat_latest AS
        SELECT r.* FROM read_parquet('{path}') r
        JOIN latest_pulls lp ON lp.tier = r.tier AND lp.issue = r.issue AND lp.pull_ts = r.pull_ts
        WHERE r.tier = 'nat'
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE hhs_latest AS
        SELECT r.*, hc.code AS hhs_code FROM read_parquet('{path}') r
        JOIN latest_pulls lp ON lp.tier = r.tier AND lp.issue = r.issue AND lp.pull_ts = r.pull_ts
        JOIN hhs_region_code hc ON lower(r.region) = hc.region
        WHERE r.tier = 'hhs'
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE cen_latest AS
        SELECT r.*, cc.code AS cen_code FROM read_parquet('{path}') r
        JOIN latest_pulls lp ON lp.tier = r.tier AND lp.issue = r.issue AND lp.pull_ts = r.pull_ts
        JOIN cen_region_code cc ON lower(r.region) = cc.region
        WHERE r.tier = 'cen'
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE sta_atoms AS
        SELECT s.*, ch.hhs_code, cc.cen_code FROM (
            SELECT r.*, sc.code FROM read_parquet('{path}') r
            JOIN latest_pulls lp ON lp.tier = r.tier AND lp.issue = r.issue AND lp.pull_ts = r.pull_ts
            JOIN state_code sc ON lower(r.region) = sc.region
            WHERE r.tier = 'sta'
        ) s
        JOIN code_to_hhs ch ON ch.code = s.code
        JOIN code_to_cen cc ON cc.code = s.code
        """
    )


def _column_residuals(con: duckdb.DuckDBPyConnection, source: str, column: str) -> pl.DataFrame:
    """All hierarchy-residual rows for one (source, column), across every issue/epiweek."""
    members = con.execute(
        f"""
        SELECT issue, epiweek, hhs_code, cen_code,
               SUM(TRY_CAST({column} AS DOUBLE)) AS member_sum,
               COUNT(TRY_CAST({column} AS DOUBLE)) AS n_reported,
               COUNT(*) FILTER (WHERE {column} = 'X') AS n_suppressed,
               COUNT(*) AS n_members
        FROM sta_atoms
        GROUP BY GROUPING SETS ((issue, epiweek), (issue, epiweek, hhs_code), (issue, epiweek, cen_code))
        """
    ).pl()
    total_members = members.filter(pl.col("hhs_code").is_null() & pl.col("cen_code").is_null()).drop(
        ["hhs_code", "cen_code"]
    )
    hhs_members = members.filter(pl.col("hhs_code").is_not_null()).drop("cen_code").rename({"hhs_code": "code"})
    cen_members = members.filter(pl.col("cen_code").is_not_null()).drop("hhs_code").rename({"cen_code": "code"})

    hhs_agg_members = con.execute(
        f"""
        SELECT issue, epiweek,
               SUM(TRY_CAST({column} AS DOUBLE)) AS member_sum,
               COUNT(TRY_CAST({column} AS DOUBLE)) AS n_reported,
               COUNT(*) FILTER (WHERE {column} = 'X') AS n_suppressed,
               COUNT(*) AS n_members
        FROM hhs_latest GROUP BY issue, epiweek
        """
    ).pl()
    cen_agg_members = con.execute(
        f"""
        SELECT issue, epiweek,
               SUM(TRY_CAST({column} AS DOUBLE)) AS member_sum,
               COUNT(TRY_CAST({column} AS DOUBLE)) AS n_reported,
               COUNT(*) FILTER (WHERE {column} = 'X') AS n_suppressed,
               COUNT(*) AS n_members
        FROM cen_latest GROUP BY issue, epiweek
        """
    ).pl()

    nat_vals = con.execute(f"SELECT issue, epiweek, TRY_CAST({column} AS DOUBLE) AS agg_value FROM nat_latest").pl()
    hhs_vals = con.execute(
        f"SELECT issue, epiweek, hhs_code AS code, TRY_CAST({column} AS DOUBLE) AS agg_value FROM hhs_latest"
    ).pl()
    cen_vals = con.execute(
        f"SELECT issue, epiweek, cen_code AS code, TRY_CAST({column} AS DOUBLE) AS agg_value FROM cen_latest"
    ).pl()

    def finalize(df: pl.DataFrame, aggregate: str) -> pl.DataFrame:
        return df.with_columns(
            (pl.col("agg_value") - pl.col("member_sum")).alias("residual"),
            pl.lit(source).alias("source"),
            pl.lit(column).alias("column"),
            pl.lit(aggregate).alias("aggregate"),
        ).select(
            "issue", "epiweek", "source", "column", "aggregate", "agg_value", "member_sum", "residual",
            "n_members", "n_reported", "n_suppressed",
        )

    def finalize_by_code(df: pl.DataFrame) -> pl.DataFrame:
        """Like finalize(), but the aggregate label comes from the joined `code` column (hhs_k/cen_k)."""
        return df.with_columns(
            (pl.col("agg_value") - pl.col("member_sum")).alias("residual"),
            pl.lit(source).alias("source"),
            pl.lit(column).alias("column"),
            pl.col("code").alias("aggregate"),
        ).select(
            "issue", "epiweek", "source", "column", "aggregate", "agg_value", "member_sum", "residual",
            "n_members", "n_reported", "n_suppressed",
        )

    out = [
        finalize(nat_vals.join(total_members, on=["issue", "epiweek"], how="inner"), "nat_vs_states"),
        finalize(nat_vals.join(hhs_agg_members, on=["issue", "epiweek"], how="inner"), "nat_vs_hhs"),
        finalize(nat_vals.join(cen_agg_members, on=["issue", "epiweek"], how="inner"), "nat_vs_census"),
        finalize_by_code(hhs_vals.join(hhs_members, on=["issue", "epiweek", "code"], how="inner")),
        finalize_by_code(cen_vals.join(cen_members, on=["issue", "epiweek", "code"], how="inner")),
    ]
    return pl.concat(out, how="vertical")


def _plot_residuals(df: pl.DataFrame, source: str, columns: list[str], latest_issue: int) -> None:
    PLOT_DIR.mkdir(parents=True, exist_ok=True)
    sub = df.filter((pl.col("issue") == latest_issue) & pl.col("aggregate").is_in(
        ["nat_vs_states"] + list(HHS_MAP.keys())
    )).sort("epiweek")
    if sub.is_empty():
        return
    agg_order = ["nat_vs_states"] + list(HHS_MAP.keys())
    cmap = plt.get_cmap("tab20")
    colors = {a: cmap(i % 20) for i, a in enumerate(agg_order)}

    for relative in (False, True):
        fig, axes = plt.subplots(len(columns), 1, figsize=(11, 2.4 * len(columns)), sharex=True, facecolor=SURFACE)
        if len(columns) == 1:
            axes = [axes]
        for ax, col in zip(axes, columns):
            ax.set_facecolor(SURFACE)
            colsub = sub.filter(pl.col("column") == col)
            for agg in agg_order:
                s = colsub.filter(pl.col("aggregate") == agg).sort("epiweek")
                if s.is_empty():
                    continue
                y = s["residual"].to_numpy()
                if relative:
                    denom = s["agg_value"].to_numpy()
                    y = [v / d if d not in (0, None) else None for v, d in zip(y, denom)]
                ax.plot(s["epiweek"].to_numpy(), y, label=agg, color=colors[agg], linewidth=1.2)
            ax.axhline(0, color=GRID, linewidth=1, zorder=0)
            ax.set_ylabel(col, fontsize=8, color=INK_SECONDARY)
            ax.tick_params(colors=INK_MUTED, labelsize=7)
            for spine in ax.spines.values():
                spine.set_color(GRID)
        axes[0].legend(loc="upper left", bbox_to_anchor=(1.01, 1), fontsize=7, frameon=False)
        axes[-1].set_xlabel("epiweek", color=INK_SECONDARY)
        kind = "relative" if relative else "absolute"
        fig.suptitle(
            f"{source} hierarchy residuals ({kind}) -- issue {latest_issue}", color=INK_PRIMARY, fontsize=11
        )
        fig.tight_layout(rect=(0, 0, 0.85, 0.97))
        out = PLOT_DIR / f"residuals_{source}_{kind}.png"
        fig.savefig(out, dpi=130)
        plt.close(fig)
        print(f"  wrote {out}")


def _print_residual_table(df: pl.DataFrame, source: str, latest_issue: int) -> None:
    sub = df.filter(pl.col("issue") == latest_issue)
    summary = (
        sub.with_columns((pl.col("residual") != 0).alias("nonzero"))
        .group_by(["source", "column", "aggregate"])
        .agg(
            pl.col("nonzero").sum().alias("weeks_nonzero"),
            pl.col("residual").mean().alias("mean_residual"),
            pl.col("residual").min().alias("min_residual"),
            pl.col("residual").max().alias("max_residual"),
        )
        .sort(["column", "aggregate"])
    )
    print(f"\n=== residual summary: source={source}, issue={latest_issue} ===")
    with pl.Config(tbl_rows=-1, tbl_width_chars=140):
        print(summary)


@app.command()
def residuals() -> None:
    """Hierarchy-residual series (nat vs states/hhs/census, hhs_k/cen_k vs member states)."""
    for source in ("ilinet", "clinical"):
        if not (RAW_DIR / f"{source}.parquet").exists():
            raise typer.BadParameter(f"missing {RAW_DIR / f'{source}.parquet'}; run `build` first")

    con = duckdb.connect()
    _build_geo_tables(con)

    per_source_results = []
    for source, columns in (("ilinet", ILINET_CANON), ("clinical", CLINICAL_CANON)):
        print(f"computing residuals for {source} ...")
        _build_latest_pull_tables(con, source)
        latest_issue = con.execute("SELECT max(issue) FROM nat_latest").fetchone()[0]
        column_results = [_column_residuals(con, source, column) for column in columns]
        df_source = pl.concat(column_results, how="vertical")
        _print_residual_table(df_source, source, latest_issue)
        _plot_residuals(df_source, source, columns, latest_issue)
        per_source_results.append(df_source)

    con.close()
    result = pl.concat(per_source_results, how="vertical")
    out_path = OUT_DIR / "residuals.parquet"
    result.write_parquet(out_path)
    print(f"\nwrote {out_path} ({result.height:,} rows)")


# ---------------------------------------------------------------------------
# participation
# ---------------------------------------------------------------------------


def _order_states(states: list[str]) -> list[str]:
    states = sorted(states)
    if "New York" in states and "New York City" in states:
        states.remove("New York City")
        idx = states.index("New York")
        states.insert(idx + 1, "New York City")
    return states


def _status_grid(con: duckdb.DuckDBPyConnection, path: Path, tier: str, issue: int, column: str) -> pl.DataFrame:
    """Full geo x epiweek status grid ('reported'/'suppressed'/'absent') for one tier/column at one issue."""
    return con.execute(
        f"""
        WITH latest AS (
            SELECT tier, issue, max(pull_ts) AS pull_ts
            FROM read_parquet('{path}') WHERE tier = '{tier}' AND issue = {issue}
            GROUP BY tier, issue
        ),
        rows AS (
            SELECT r.region, r.epiweek, r."{column}" AS value
            FROM read_parquet('{path}') r
            JOIN latest lp ON lp.tier = r.tier AND lp.issue = r.issue AND lp.pull_ts = r.pull_ts
            WHERE r.tier = '{tier}' AND r.issue = {issue} AND r.epiweek IS NOT NULL
        ),
        geos AS (SELECT DISTINCT region FROM rows),
        weeks AS (SELECT DISTINCT epiweek FROM rows),
        grid AS (SELECT geos.region, weeks.epiweek FROM geos CROSS JOIN weeks)
        SELECT grid.region, grid.epiweek,
               CASE
                   WHEN rows.value IS NULL THEN 'absent'
                   WHEN rows.value = 'X' OR trim(rows.value) = '' THEN 'suppressed'
                   WHEN TRY_CAST(rows.value AS DOUBLE) IS NOT NULL THEN 'reported'
                   ELSE 'absent'
               END AS status
        FROM grid LEFT JOIN rows ON rows.region = grid.region AND rows.epiweek = grid.epiweek
        """
    ).pl()


def _plot_heatmap(grid: pl.DataFrame, title: str, out_path: Path, geo_order: list[str]) -> None:
    status_code = {"reported": 0, "suppressed": 1, "absent": 2}
    weeks = sorted(grid["epiweek"].unique().to_list())
    geo_index = {g: i for i, g in enumerate(geo_order)}
    week_index = {w: i for i, w in enumerate(weeks)}
    import numpy as np

    mat = np.full((len(geo_order), len(weeks)), 2, dtype=int)  # default absent
    for region, epiweek, status in grid.select(["region", "epiweek", "status"]).iter_rows():
        if region not in geo_index:
            continue
        mat[geo_index[region], week_index[epiweek]] = status_code[status]

    cmap = matplotlib.colors.ListedColormap([STATUS_REPORTED, STATUS_SUPPRESSED, STATUS_ABSENT])
    fig_h = max(2.5, 0.16 * len(geo_order))
    fig_w = max(6, 0.09 * len(weeks))
    fig, ax = plt.subplots(figsize=(fig_w, fig_h), facecolor=SURFACE)
    ax.set_facecolor(SURFACE)
    ax.imshow(mat, aspect="auto", cmap=cmap, vmin=0, vmax=2, interpolation="none")
    ax.set_yticks(range(len(geo_order)))
    ax.set_yticklabels(geo_order, fontsize=6, color=INK_SECONDARY)
    step = max(1, len(weeks) // 30)
    ax.set_xticks(range(0, len(weeks), step))
    ax.set_xticklabels([weeks[i] for i in range(0, len(weeks), step)], rotation=90, fontsize=6, color=INK_MUTED)
    ax.set_title(title, fontsize=10, color=INK_PRIMARY)
    handles = [
        matplotlib.patches.Patch(color=STATUS_REPORTED, label="reported"),
        matplotlib.patches.Patch(color=STATUS_SUPPRESSED, label="suppressed"),
        matplotlib.patches.Patch(color=STATUS_ABSENT, label="absent"),
    ]
    ax.legend(handles=handles, loc="upper left", bbox_to_anchor=(1.01, 1), fontsize=8, frameon=False)
    fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)
    print(f"  wrote {out_path}")


PARTICIPATION_GROUPS = {
    "ilinet": [
        ("totals", ["ilitotal", "total_patients", "num_providers"]),
        ("pct_weighted_ili", ["pct_weighted_ili"]),
        ("pct_unweighted_ili", ["pct_unweighted_ili"]),
        ("age_0_4", ["age_0_4"]),
        ("age_5_24", ["age_5_24"]),
        ("age_25_49", ["age_25_49"]),
        ("age_25_64", ["age_25_64"]),
        ("age_50_64", ["age_50_64"]),
        ("age_65", ["age_65"]),
    ],
    "clinical": [
        ("total_specimens", ["total_specimens"]),
        ("total_a", ["total_a"]),
        ("total_b", ["total_b"]),
        ("percent_positive", ["percent_positive"]),
    ],
}


@app.command()
def participation(issue: Optional[int] = typer.Option(None, "--issue", help="issue to analyze (default: latest)")) -> None:
    """Participation heatmaps (reported / suppressed / absent) at one issue."""
    for source in ("ilinet", "clinical"):
        if not (RAW_DIR / f"{source}.parquet").exists():
            raise typer.BadParameter(f"missing {RAW_DIR / f'{source}.parquet'}; run `build` first")

    PLOT_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()

    long_rows = []
    dark_summary = []
    suppressed_summary = []

    for source in ("ilinet", "clinical"):
        path = RAW_DIR / f"{source}.parquet"
        use_issue = issue or con.execute(f"SELECT max(issue) FROM read_parquet('{path}')").fetchone()[0]
        print(f"\n=== participation: source={source}, issue={use_issue} ===")

        for group_name, cols in PARTICIPATION_GROUPS[source]:
            grids = {col: _status_grid(con, path, "sta", use_issue, col) for col in cols}
            first = grids[cols[0]]
            if len(cols) > 1:
                identical = all(g.equals(first) for g in grids.values())
            else:
                identical = True

            def emit_states(name: str, g: pl.DataFrame) -> None:
                states = _order_states(g["region"].unique().to_list())
                _plot_heatmap(
                    g, f"{source} / {name} / States tier / issue {use_issue}",
                    PLOT_DIR / f"participation_{source}_{name}_states.png", states,
                )
                long_rows.append(g.with_columns(
                    pl.lit(source).alias("source"), pl.lit("sta").alias("tier"),
                    pl.lit(name).alias("column_group"), pl.lit(use_issue).alias("issue"),
                ))
                max_week = g["epiweek"].max()
                for state in states:
                    sg = g.filter(pl.col("region") == state).sort("epiweek")
                    reported = sg.filter(pl.col("status") == "reported")
                    last_reported = reported["epiweek"].max() if reported.height else None
                    if last_reported is None or last_reported < max_week:
                        dark_summary.append((source, name, state, last_reported, max_week))
                for state in states:
                    sg = g.filter(pl.col("region") == state)
                    if sg.height and (sg["status"] == "suppressed").all():
                        suppressed_summary.append((source, name, "sta", state))

            def emit_nathhscen(name: str) -> None:
                blocks = []
                for tier in ("nat", "hhs", "cen"):
                    tg = _status_grid(con, path, tier, use_issue, cols[0])
                    blocks.append(tg.with_columns(pl.lit(tier).alias("tier_lbl")))
                combo = pl.concat(blocks, how="vertical")
                geo_order = sorted(combo["region"].unique().to_list())
                _plot_heatmap(
                    combo, f"{source} / {name} / nat+hhs+cen / issue {use_issue}",
                    PLOT_DIR / f"participation_{source}_{name}_nathhscen.png", geo_order,
                )
                for tier in ("nat", "hhs", "cen"):
                    tg = combo.filter(pl.col("tier_lbl") == tier)
                    for region in tg["region"].unique().to_list():
                        rg = tg.filter(pl.col("region") == region)
                        if rg.height and (rg["status"] == "suppressed").all():
                            suppressed_summary.append((source, name, tier, region))

            if identical:
                emit_states(group_name, first)
            else:
                for col in cols:
                    emit_states(col, grids[col])
            emit_nathhscen(group_name)

    con.close()

    print("\n--- geos that went dark (last reported epiweek < max epiweek) ---")
    for row in dark_summary:
        print(f"  {row[0]:9s} {row[1]:16s} {row[2]:35s} last_reported={row[3]}  max_epiweek={row[4]}")
    if not dark_summary:
        print("  (none)")

    print("\n--- columns suppressed for 100% of weeks at some tier/geo ---")
    for row in suppressed_summary:
        print(f"  {row[0]:9s} {row[1]:16s} tier={row[2]:5s} geo={row[3]}")
    if not suppressed_summary:
        print("  (none)")

    long_df = pl.concat(long_rows, how="vertical")
    out_path = OUT_DIR / "participation.parquet"
    long_df.write_parquet(out_path)
    print(f"\nwrote {out_path} ({long_df.height:,} rows)")


@app.command(name="all")
def run_all(limit: Optional[int] = typer.Option(None, "--limit", help="max ilinet zips for build (testing)")) -> None:
    """Run build, then residuals, then participation."""
    build(limit=limit)
    residuals()
    participation(issue=None)


if __name__ == "__main__":
    app()
