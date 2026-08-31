# FluView source-quality analysis

`tools/fluview_source_quality.py` is a standalone analysis of raw CDC FluView
archival pulls (`_local/flu_data_archive.tar.gz`), independent of any epidata-etl
pipeline. It answers: how consistent is CDC's own hierarchy (national / HHS
region / census division / state), and how complete is state-level reporting,
across the ~9 years of archived pulls.

Run with `uv run tools/fluview_source_quality.py <command>`.

## Input format

The tar contains `ilinet_{sta,nat,hhs,cen}_<issue>_<YYYYMMDD>_<HHMMSS>.zip` for
each of the four geo tiers CDC publishes separately (state, national, HHS
region, census region), one zip per archival pull. `ili_*.csv` and `gft_*`
members are legacy Google Flu Trends artifacts and are ignored. Each zip holds:

- `ILINet.csv` -- the headline % ILI series, always `REGION TYPE,REGION,YEAR,WEEK,...`.
- `*_Clinical_Labs.csv` -- clinical lab specimens/positivity, always `YEAR,WEEK`.
- `*_Public_Health_Labs.csv` -- public health lab subtyping, lower priority.

**Parsing surprises found while building this:**

- The zip member holding the lab files is named `WHO_NREVSS_*.csv` in older
  pulls and `ICL_NREVSS_*.csv` from ~2026 onward (CDC renamed the underlying
  system). The parser matches on the `NREVSS_Clinical_Labs.csv` /
  `NREVSS_Public_Health_Labs.csv` suffix, not the full name, so both are picked
  up transparently.
- Lab files don't exist at all before ~2019 (`ILINet.csv` only).
- The Public Health Labs file's 3rd column differs **by tier, not by era**: the
  `sta`-tier file always uses `SEASON_DESCRIPTION`; `nat`/`hhs`/`cen`-tier files
  for the very same issue use `YEAR,WEEK` instead. This is handled by sniffing
  header[2] per file rather than assuming one schema for the whole source.
  Because of this, `epiweek` is NULL for all sta-tier public rows (`season` is
  populated instead), and `season` is NULL for nat/hhs/cen-tier public rows.
- Public Health Labs gained an `A (H5)` column partway through 2025. The parser
  uses a fixed superset of known columns and fills anything absent from a given
  file's header with NULL, so the raw parquet schema stays constant across eras.
- Each pull's CSVs only contain roughly the trailing ~2 seasons of data (about
  90-100 weeks), not the full history back to whenever ILINet begins -- so the
  full archive is nowhere near as large as "9 years x every week" would
  suggest (see Scale below). Revisions further back than that window are only
  visible by comparing across issues that still cover a given epiweek.
- Some issues were pulled more than once (re-polled before the next issue
  rolled over) -- `pull_ts` distinguishes these; `residuals`/`participation`
  always use the latest `pull_ts` per `(tier, issue)`.
- State-tier `ILINet.csv` carries 55 State-tier regions, including
  `Commonwealth of the Northern Mariana Islands` but not `Guam` or
  `American Samoa`; Public Health Labs' state tier additionally carries
  `American Samoa` and `Guam`. None of MP/GU/AS belong to any HHS region or
  census division in CDC's own geo hierarchy (see below), so they're excluded
  from `residuals` by construction but still show up as raw States-tier rows
  wherever `participation` looks at the full raw geo list.

## Geo hierarchy

Transcribed from delphi-epidata's `fluview_locations.py` (`cdc_to_delphi`, raw
CDC region name -> 2/3-letter code) and `delphi.utils.geo.locations.Locations`
(code -> HHS region / census division membership). Both `HHS_MAP` and
`CEN_MAP` partition the exact same 54 atoms (49 states + `ny_minus_jfk` +
`jfk` + `dc` + `pr` + `vi`) -- i.e. every atom belongs to exactly one HHS
region and exactly one census division, and together they sum to the national
total. `New York` (raw CDC name) is the **rest-of-state** fragment
(`ny_minus_jfk`); `New York City` is `jfk`; the two together are what
`fluview`'s own combined "ny" location means downstream, but CDC never
publishes that combined value directly -- residuals treat them as two
independent atoms.

HHS2 = `jfk, nj, ny_minus_jfk, pr, vi` (i.e. NYC/NY split + NJ + Puerto Rico +
Virgin Islands). Guam and the Northern Mariana Islands are
**not** members of HHS9 or any other region in this hierarchy, despite the
real-world HHS Region 9 covering them administratively -- CDC's FluView feed
simply never reports ILI data for them at anything but the raw States tier, so
Delphi's geo model (and this script) leaves them out of the hierarchy.

## Commands

### `build [--limit N]`

Streams the tar (never extracts to disk), parses all matching zips in memory,
and writes `_local/fluview_source_quality/raw/{ilinet,clinical,public}.parquet`.
Writes to batch parquet files (every 500 zips) under a `_batches/` scratch dir,
then combines them with DuckDB and deletes the scratch dir. `--limit` caps the
number of zips processed (useful for testing), but note the tar is
**tier-grouped** (all `cen_*` entries first, then others in some order) rather
than issue-interleaved, so a small `--limit` will only sample one tier/era --
it's a smoke test for the parser, not a representative subset.

Every row of every pull is kept (`issue`, `tier`, `pull_ts`), including
zips that turned out to be redundant re-pulls of the same issue -- `residuals`
and `participation` filter down to the latest `pull_ts` per `(tier, issue)`.
Value columns are kept as raw text so suppression (`X`) and blanks survive
verbatim; numeric parsing happens downstream via `TRY_CAST`.

### `residuals`

For the latest pull of every `(tier, issue)`, and for every `(issue, epiweek)`,
computes how far CDC's own published aggregates are from summing their
declared members:

- `nat_vs_states`: national total minus the sum over all 54 hierarchy atoms
  (state tier).
- `nat_vs_hhs` / `nat_vs_census`: national total minus the sum of the 10 HHS
  region totals / 9 census division totals (as CDC publishes them, not
  re-derived from states).
- `hhs_<k>` / `cen_<k>`: each HHS region's or census division's own published
  total minus the sum of its member states.

Only ILINet (`ilitotal`, `total_patients`, `num_providers`, six `AGE *`
columns) and Clinical Labs (`total_specimens`, `total_a`, `total_b`,
`percent_positive`, `percent_a`, `percent_b`) are covered; Public Health Labs
is lower priority and season-keyed, which doesn't fit the epiweek residual
model cleanly.

`n_members` is the count of member rows actually **present** in the data for
that aggregate at that `(issue, epiweek)` (not a fixed constant) -- so a
region with fewer than its full member count reporting is visible directly,
without needing a separate completeness join. `n_reported` is the subset of
those with a numeric value; `n_suppressed` is the subset marked `X`.

Writes `_local/fluview_source_quality/residuals.parquet` (long format:
`issue, epiweek, source, column, aggregate, agg_value, member_sum, residual,
n_members, n_reported, n_suppressed`). Plots two PNGs per source
(`residuals_{source}_absolute.png`, `residuals_{source}_relative.png`) at the
latest issue: small multiples (one row per count column) with one line per
`nat_vs_states` + each `hhs_<k>` residual. Also prints a per-`(column,
aggregate)` summary table (weeks nonzero, mean/min/max residual) at the latest
issue, to see which HHS region carries the unattributed volume.

### `participation [--issue N]`

Builds a `reported` / `suppressed` / `absent` status grid per `(geo, epiweek,
column)` at one issue (default: latest), via a full geo x epiweek cross join
against the actual rows so genuinely missing rows are distinguishable from
rows present but blank/`X`. Heatmaps go to `_local/fluview_source_quality/plots/`,
two per column-group: one for the States tier (alphabetical, with New York /
New York City forced adjacent), one combining nation+HHS+census tiers. ILINet
groups: totals (collapsed to one panel if `ilitotal`/`total_patients`/
`num_providers` have identical status, else split), `% WEIGHTED ILI`,
`%UNWEIGHTED ILI`, and one panel per `AGE *` column. Clinical groups:
`total_specimens`, `total_a`, `total_b`, `percent_positive`.

Writes `_local/fluview_source_quality/participation.parquet` (long:
`region, epiweek, status, source, tier, column_group, issue`). Prints geos
whose last `reported` epiweek trails the max epiweek in the data ("went
dark"), and `(source, column_group, tier, geo)` combinations that are
suppressed for every week present.

### `all [--limit N]`

Runs `build`, `residuals`, `participation` in sequence.

## Scale

The whole archive is ~1.8GB compressed / ~37k matching zips. Because each pull
only carries ~2 seasons of trailing data (not full history), the combined raw
ILINet parquet is on the order of tens of millions of rows, not hundreds of
millions -- `build` runs in a few minutes end to end.
