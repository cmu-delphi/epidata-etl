"""Benchmark NSSP geomapping: CTE vs per-pair rollup tables vs single long tables.

Three crosswalk modes are compared:

  tract   -- inline CTE that does SUM(population) GROUP BY from_code, to_code
             against the full ~42k-row tract table on every geomap run.
             Uses bench/sql/ templates (the original, unmodified versions).
  rollup  -- same templates, but pointed at a tiny pre-aggregated per-(from,to)
             sibling table. One table per (from_code, to_code) pair per version.
             Same templates as "tract" (rollup has the same column structure).
  long    -- a single ``_pairs`` table (all directed pairs, long format with
             from_type/to_type discriminators) plus a ``_geo_pop`` table.
             Uses the modified templates in include/sql/common/geomap/.

All modes run as a single bundled transaction (the production path). Only the
crosswalk-aggregating CREATE TABLE transforms are timed: present-geo extraction
and merge INSERTs are identical across all variants.

Run: ``uv run python bench/geomap_bench.py``
"""

from __future__ import annotations

import statistics
import time
from dataclasses import dataclass
from pathlib import Path

import psycopg2
import typer
from jinja2 import Template

from dags.common.pipeline.utils.crosswalk_schema import CROSSWALK_PARQUET_SCHEMA

CROSSWALK_SCHEMA_COLS = list(CROSSWALK_PARQUET_SCHEMA.keys())

app = typer.Typer(add_completion=False, help=__doc__)

# data-postgres, exposed by the local compose stack (see common-services.yaml).
DSN = "host=127.0.0.1 port=5433 dbname=postgres user=postgres password=postgres"

SQL_DIR = Path("tools/bench/sql")
PROD_SQL_DIR = Path("include/sql/common/geomap")

SOURCE = "nssp"  # schema for both the input table and the transform outputs
NORMALIZED_TABLE = "github_normalized_20251119t221708"
CROSSWALK_VERSION = 20251017
GROUP_BY_COLS = ["time_value", "signal"]

STATE_FILTER = "data_table.county = 'All' AND data_table.geography != 'United States'"
COUNTY_FILTER = "data_table.county != 'All' AND data_table.geography != 'United States'"


@dataclass(frozen=True)
class Transform:
    """One geomap CREATE TABLE step, mirroring nssp_tasks.nssp_geomapping."""

    geo_res: str
    fill: str  # "zero" | "ave"
    from_code: str
    from_geo_col: str
    filter_conditions: str

    @property
    def to_table(self) -> str:
        return f"f{self.fill[0]}__{self.geo_res}__bench"


# Mirrors the (mapped_geos x fill_types) loop in nssp_geomapping, including the
# "skip state ave-fill" rule (a single source geo maps to itself).
TRANSFORMS: list[Transform] = [
    Transform("state", "zero", "state_name", "geography", STATE_FILTER),
    Transform("hhs", "zero", "state_name", "geography", STATE_FILTER),
    Transform("hhs", "ave", "state_name", "geography", STATE_FILTER),
    Transform("hrr", "zero", "county", "fips", COUNTY_FILTER),
    Transform("hrr", "ave", "county", "fips", COUNTY_FILTER),
    Transform("msa", "zero", "county", "fips", COUNTY_FILTER),
    Transform("msa", "ave", "county", "fips", COUNTY_FILTER),
]

# Distinct (from_code, to_code) pairs that need a pre-materialized rollup.
ROLLUP_PAIRS: list[tuple[str, str]] = sorted({(t.from_code, t.geo_res) for t in TRANSFORMS})


def rollup_table_name(from_code: str, to_code: str, version: int) -> str:
    return f"{SOURCE}.rollup_{from_code}_{to_code}_{version}"


def long_base_table(version: int) -> str:
    return f"geomap.crosswalk_{version}"


def render_transform(t: Transform, crosswalk_table_name: str, sql_suffix: str = "") -> str:
    """Render a geomap template for a transform, faithful to run_geomap."""
    base = "map_rate_like_fill_ave" if t.fill == "ave" else "map_rate_like"
    if sql_suffix == "_long":
        src = (PROD_SQL_DIR / f"{base}.sql").read_text()
    else:
        src = (SQL_DIR / f"{base}{sql_suffix}.sql").read_text()
    # work_mem is an experimental production hint that causes POSIX shm exhaustion
    # inside the Docker container's constrained /dev/shm; skip it for benchmarking.
    src = "\n".join(line for line in src.splitlines() if "work_mem" not in line)
    template = Template(src)
    return template.render(
        params={
            "source": SOURCE,
            "to_table_name": t.to_table,
            "from_table_name": NORMALIZED_TABLE,
            "crosswalk_table_name": crosswalk_table_name,
            "from_code": t.from_code,
            "to_code": t.geo_res,
            "data_cols": [("value", "val")],
            "group_by_cols": GROUP_BY_COLS,
            "from_geo_col": t.from_geo_col,
            "to_geo_col": "geo_value",
            "filter_conditions": t.filter_conditions,
        }
    )


def build_rollups(conn, version: int) -> tuple[float, dict[tuple[str, str], int]]:
    """Create per-(from,to) rollup tables. Returns (seconds, row counts)."""
    counts: dict[tuple[str, str], int] = {}
    t0 = time.perf_counter()
    with conn.cursor() as cur:
        for from_code, to_code in ROLLUP_PAIRS:
            name = rollup_table_name(from_code, to_code, version)
            cur.execute(f"DROP TABLE IF EXISTS {name}")
            cur.execute(
                f"CREATE TABLE {name} AS "
                f"SELECT {from_code}, {to_code}, SUM(population)::bigint AS population "
                f"FROM geomap.crosswalk_{version} "
                f"GROUP BY {from_code}, {to_code}"
            )
            cur.execute(f"SELECT count(*) FROM {name}")
            counts[(from_code, to_code)] = cur.fetchone()[0]
    conn.commit()
    return time.perf_counter() - t0, counts


def build_long_tables(conn, version: int) -> tuple[float, tuple[int, int]]:
    """Create the ``_pairs`` and ``_geo_pop`` aggregate tables. Returns (seconds, (pair_rows, pop_rows))."""
    geo_key_cols = [col for col in CROSSWALK_SCHEMA_COLS if col != "population"]
    base = f"geomap.crosswalk_{version}"
    t0 = time.perf_counter()
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {base}_geo_pop")
        cur.execute(f"CREATE TABLE {base}_geo_pop (geo_type TEXT NOT NULL, geo_val TEXT NOT NULL, pop BIGINT NOT NULL)")
        for col in geo_key_cols:
            cur.execute(
                f"INSERT INTO {base}_geo_pop (geo_type, geo_val, pop) "
                f"SELECT %s, {col}, SUM(population) FROM {base} "
                f"WHERE {col} IS NOT NULL GROUP BY {col}",
                (col,),
            )
        cur.execute(f"CREATE INDEX ON {base}_geo_pop (geo_type)")

        cur.execute(f"DROP TABLE IF EXISTS {base}_pairs")
        cur.execute(
            f"CREATE TABLE {base}_pairs ("
            f"from_type TEXT NOT NULL, from_val TEXT NOT NULL, "
            f"to_type TEXT NOT NULL, to_val TEXT NOT NULL, pop BIGINT NOT NULL)"
        )
        for from_col in geo_key_cols:
            for to_col in geo_key_cols:
                if from_col == to_col:
                    continue
                cur.execute(
                    f"INSERT INTO {base}_pairs (from_type, from_val, to_type, to_val, pop) "
                    f"SELECT %s, {from_col}, %s, {to_col}, SUM(population) "
                    f"FROM {base} "
                    f"WHERE {from_col} IS NOT NULL AND {to_col} IS NOT NULL "
                    f"GROUP BY {from_col}, {to_col}",
                    (from_col, to_col),
                )
        cur.execute(f"CREATE INDEX ON {base}_pairs (from_type, to_type)")

        cur.execute(f"SELECT count(*) FROM {base}_pairs")
        pair_rows = cur.fetchone()[0]
        cur.execute(f"SELECT count(*) FROM {base}_geo_pop")
        pop_rows = cur.fetchone()[0]
    conn.commit()
    # VACUUM must run outside a transaction. Updates the visibility map so
    # index-only scans work immediately rather than falling back to heap fetches.
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(f"VACUUM ANALYZE {base}_pairs")
        cur.execute(f"VACUUM ANALYZE {base}_geo_pop")
    conn.autocommit = False
    return time.perf_counter() - t0, (pair_rows, pop_rows)


def drop_outputs(conn) -> None:
    with conn.cursor() as cur:
        for t in TRANSFORMS:
            cur.execute(f"DROP TABLE IF EXISTS {SOURCE}.{t.to_table}")
    conn.commit()


def crosswalk_table_and_suffix(t: Transform, mode: str, version: int) -> tuple[str, str]:
    if mode == "tract":
        return f"geomap.crosswalk_{version}", ""
    if mode == "rollup":
        return rollup_table_name(t.from_code, t.geo_res, version), ""
    if mode == "long":
        return long_base_table(version), "_long"
    raise ValueError(mode)


def run_once(conn, crosswalk_mode: str, version: int) -> float:
    """Execute all transforms in one transaction, return wall-clock seconds."""
    drop_outputs(conn)
    statements = [render_transform(t, *crosswalk_table_and_suffix(t, crosswalk_mode, version)) for t in TRANSFORMS]
    t0 = time.perf_counter()
    with conn.cursor() as cur:
        cur.execute("\n".join(statements))
    conn.commit()
    return time.perf_counter() - t0


def summarize(samples: list[float]) -> str:
    return f"median={statistics.median(samples):6.3f}s  min={min(samples):6.3f}s  mean={statistics.mean(samples):6.3f}s"


@app.command()
def main(
    reps: int = typer.Option(5, help="Timed repetitions per cell (after 1 warmup)."),
    version: int = typer.Option(CROSSWALK_VERSION, help="Crosswalk version_id."),
    modes: list[str] = typer.Option(["tract", "rollup", "long"], help="Crosswalk modes to run."),
) -> None:
    conn = psycopg2.connect(DSN)
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {SOURCE}.{NORMALIZED_TABLE}")
            n_rows = cur.fetchone()[0]
            cur.execute(f"SELECT count(*) FROM geomap.crosswalk_{version}")
            n_tract = cur.fetchone()[0]

        typer.echo(f"input long table:  {SOURCE}.{NORMALIZED_TABLE}  ({n_rows:,} rows)")
        typer.echo(f"crosswalk version: {version}  ({n_tract:,} tract rows)")
        typer.echo(f"transforms:        {len(TRANSFORMS)}  ({len(ROLLUP_PAIRS)} distinct from->to pairs)\n")

        if "rollup" in modes:
            rollup_secs, rollup_counts = build_rollups(conn, version)
            typer.echo(f"rollup build (one-time per version): {rollup_secs:.3f}s")
            for (frm, to), cc in rollup_counts.items():
                typer.echo(f"    {frm:>11} -> {to:<5}  {cc:>6,} rows")
            typer.echo("")

        if "long" in modes:
            long_secs, (pair_rows, pop_rows) = build_long_tables(conn, version)
            typer.echo(f"long table build (one-time per version): {long_secs:.3f}s")
            typer.echo(f"    _pairs:   {pair_rows:>8,} rows  (all directed key-type pairs)")
            typer.echo(f"    _geo_pop: {pop_rows:>8,} rows")
            typer.echo("")

        results: dict[str, list[float]] = {}
        for crosswalk_mode in modes:
            run_once(conn, crosswalk_mode, version)  # warmup
            samples = [run_once(conn, crosswalk_mode, version) for _ in range(reps)]
            results[crosswalk_mode] = samples
            typer.echo(f"[{crosswalk_mode:>6}]  {summarize(samples)}")

        if "tract" in results:
            base = statistics.median(results["tract"])
            typer.echo("\n--- speedup vs tract baseline ---")
            typer.echo(f"  tract:  {base:6.3f}s")
            for mode in ("rollup", "long"):
                if mode in results:
                    med = statistics.median(results[mode])
                    typer.echo(f"  {mode:<6}  {med:6.3f}s  ({(base - med) / base:+6.1%})")

        drop_outputs(conn)
    finally:
        conn.close()


if __name__ == "__main__":
    app()
