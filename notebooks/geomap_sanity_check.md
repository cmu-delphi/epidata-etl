---
title: Geomap Sanity Check
marimo-version: 0.23.10
width: medium
header: |-
  # /// script
  # requires-python = ">=3.12"
  # dependencies = [
  #     "marimo",
  #     "polars",
  #     "psycopg2-binary",
  # ]
  # ///
---
# Geomapping sanity checks

Running record of correctness/formatting checks against the live geomap
crosswalk tables (`geomap.crosswalk_*` in the local `data-postgres` instance,
port 5433) -- run `just respawn-astro-all` and rebuild the crosswalks first if
these tables are stale. New checks get added as new sections below.

Run interactively: `uv run marimo edit --sandbox notebooks/geomap_sanity_check.md`
Render to HTML: `just render-notebook notebooks/geomap_sanity_check.md`

## MSA coverage: GeoCorr Metro-filter fix

Sanity check for the GeoCorr Metro-filter fix in
`dags/common/pipeline/utils/crosswalk_build.py`. That code used to filter the
entire GeoCorr frame down to `cbsatype20 == 'Metro'` before any other
processing -- meant to scope just the `msa` column, but it dropped non-metro
rows from every column in the crosswalk (county, zip, hsa_dha, hsa_nci),
cutting county coverage from ~3220 to 1251 in the 2022/2025 GeoCorr-built
versions. See `Geomapping-Documentation.md` in the wiki for the full writeup.

This section confirms two things against a rebuilt crosswalk:

1. county/zip/hsa_dha/hsa_nci coverage is restored to roughly legacy levels.
2. the synthetic non-metro msa codes (`90000 + state_fips`) are unique per
   state, with no collisions against real CBSA codes or GeoCorr's `99999`
   sentinel leaking through unconverted.

```python {.marimo}
import polars as pl
import psycopg2

dsn = "host=127.0.0.1 port=5433 dbname=postgres user=postgres password=postgres"
conn = psycopg2.connect(dsn)
```

### Coverage by crosswalk version

```sql {.marimo query="versions" engine="conn"}
SELECT version_id, table_name FROM geomap.crosswalk_versions
```

```python {.marimo}
# Per-version coverage, built dynamically since table names aren't
# parameterizable in plain SQL.
rows = []
with conn.cursor() as cur:
    for version_id, table_name in versions.select("version_id", "table_name").iter_rows():
        cur.execute(f"""
            SELECT count(*), count(DISTINCT county), count(DISTINCT zip), count(DISTINCT state),
                   count(DISTINCT msa), count(DISTINCT hsa_dha), count(DISTINCT hsa_nci)
            FROM geomap.{table_name}
        """)
        total, county, zip_, state, msa, hsa_dha, hsa_nci = cur.fetchone()
        rows.append(
            {
                "version_id": version_id,
                "rows": total,
                "county": county,
                "zip": zip_,
                "state": state,
                "msa": msa,
                "hsa_dha": hsa_dha,
                "hsa_nci": hsa_nci,
            }
        )
coverage_by_version = pl.DataFrame(rows).sort("version_id")
coverage_by_version
```

**Expectation:** `county`/`zip`/`hsa_dha`/`hsa_nci` for the GeoCorr
versions (20220101, 20251017) should be close to the legacy versions
(20190101, 20200101) — roughly 3200 counties, 33000 zips, 3400
hsa_dha, 950 hsa_nci — not the ~40-60% of that which the Metro-only
filter produced (1251 counties, 20296 zips). `state` was always full
coverage either way, since every state has at least one metro county.
<!---->
### Synthetic non-metro msa codes

Counties outside any CBSA get a synthetic per-state code
(`90000 + state_fips`) instead of `NULL`, so a `county -> msa ->
state` rollup can still recover their population under the right
state -- a `NULL` msa is excluded from both sides of every msa
pairing built by `crosswalk_loading.build_crosswalk_aggregates`.

```sql {.marimo query="sample_synthetic" engine="conn"}
SELECT DISTINCT state, msa, msa_name
    FROM geomap.crosswalk_20251017
    WHERE msa::int >= 90000
    ORDER BY msa
    LIMIT 10
```

```sql {.marimo query="synthetic_collisions" engine="conn"}
SELECT
        msa,
        count(DISTINCT state) AS n_states,
        count(DISTINCT msa_name) AS n_names
    FROM geomap.crosswalk_20251017
    WHERE msa::int >= 90000
    GROUP BY msa
    HAVING count(DISTINCT state) > 1
```

**Expectation:** zero rows above -- any row would mean a synthetic msa code is shared across states.

```python {.marimo}
import marimo as mo
```