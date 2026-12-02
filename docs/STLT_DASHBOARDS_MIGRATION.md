# Migrating 50state into `dags/delphi_stlt_dashboards/`

Working note for moving the `50state` scraping repo (state/local public-health
dashboards) into this repo as a DAG family. Triage rule: get one source running
end to end in Airflow first, record everything else here, and revisit later.

## Decisions so far

- Runner: Airflow (Astronomer). Initially one task wrapping `scripts/run_all.py`
  (`--no-fail-fast`); per-state DAGs come after the move, possibly quickly.
- Storage: DuckLake (catalog in the existing RDS Postgres, data in S3). All
  new sources are prefixed `stlt_dash` in cast-api and dispatched to the
  DuckLake backend by the existing `/snapshot/` and `/archive/` endpoints.
- Each run ends with a full materialized snapshot (filled from the previous
  snapshot if a source only gives increments), then the diffed archive layout.
- Commit history of 50state is not preserved. The old repo stays available.
  Anything that refers to a commit hash needs review and updating after the move.
- Polars stays for now. A later move to DuckDB is possible.

## Runtime spike (2026-11-18)

Built an image `FROM astrocrpublic.azurecr.io/runtime:3.4-1` (Debian 13, Python
3.14.10, same as 50state), added 50state's dependencies and Chromium, and ran
real pipelines inside it with `--memory 8g`.

- Dependencies resolve against the Airflow 3.4 constraints with no conflicts
  (`pip check` clean). Polars 2.1.0, pyarrow 26, playwright 1.65.2,
  TableauScraper 0.1.29, pdfplumber 0.11.10. The runtime already ships httpx,
  requests, typer, numpy and pandas.
- Chromium works headless. `playwright install chromium` as the `astro` user
  plus `playwright install-deps chromium` as root is enough. It pulls in about
  60 Debian packages (xvfb, fonts, libs). Image grows from 1.5 GB to 4.2 GB on disk.
- `nj/covid_cases` (54 s), `oh/hosp_disease` (12 s) and all 5 `mi` pipelines
  (355 s total, Chromium-driven) ran green through validation and canonical output.
- Peak container memory was about 820 MB, far below 8 GB. A high-memory pool
  is not needed yet. The long `mi` run is the reason to set generous task timeouts.
- Not tested: an actual Astronomer deployment (only the local container), a full
  `run_all` across every state, or the pipelines that were not run above.

Gotchas found while building:

- The Astro runtime image has ONBUILD steps that need `packages.txt` and
  `requirements.txt` in the build context.
- `pip install` as `astro` goes to the user site, which root cannot see. Install
  Playwright's browsers as `astro` into a shared path (`PLAYWRIGHT_BROWSERS_PATH=/opt/pw`).
- 50state computes `DATA_ROOT` from its own location, so data lands next to the code.

## Status (2026-12-01): CA first

Priorities changed: the CA pipeline (`ca/respiratory_dashboard`) ships first and everything else
waits. The stack is ordered so CA can merge alone:

1. `dags/common/pipeline/ducklake/`: connection, tables, snapshot and archive ingest.
2. CA port: `src/fiftystate`, `projects/ca`, `scripts/run_all.py`, the shared tests, and the DAG.
   The DAG (hourly for now, `0 * * * *`, unpaused; once a day, `0 14 * * *`, once it has settled) runs `run_all`, loads each canonical file it wrote into the
   DuckLake (`utils/lake_load.py`), then pushes state to S3. A pipeline whose data equals its newest
   stored snapshot is not loaded again, so weekly sources get a version only when they change.
3. This note and the ducklake README, which record the design, the current state and what is left.
4. Everything above that (Chromium and Playwright, the other states, notebooks) is deferred; each
   further port adds a commit on top and updates this note.

- The Polars 2.1 / DuckDB 2.0 / pytest 9.2 bump (`ds/dev-version-bumps`) sits directly above the CA
  port, not under it. The CA port itself was developed and tested on the repo's previous pins
  (Polars 1.44.2, DuckDB 1.5.6, pytest 8.3), so it does not depend on the bump; the bump touches other
  pipelines through `PostgresHookDelphi` and needs its own testing. cast-api must pin the same DuckDB
  as whatever creates the catalog.
- CA was replayed end to end from the two archived raw files (2026-08-04 and 2026-10-23) and loaded
  into a local lake. A live pull was not possible on 2026-12-01: data.chhs.ca.gov returned an HTML
  status page with HTTP 200. The pipeline failed on it with a CSV parse error; a clearer error for an
  HTML response would be a worthwhile follow-up.
- The 2026-10-23 version adds 31,847 tombstones against 2026-08-04 (the `0-17 yrs` split and newly
  suppressed small cells). That is the open tombstone question in the ducklake README.
- Validation that compares against earlier runs is not working in Airflow yet. `series_drift_check`
  (a series that vanished since the previous canonical file, which would have caught the `0-17 yrs`
  split) reads the previous canonical file from the local disk, and a scheduled run starts with an
  empty scratch directory, so it never has one to compare with. It does not affect what is loaded.
  The plan is to replace the local-filesystem validation with DuckDB/DuckLake reads of the stored
  previous snapshot and S3 files, not to copy canonical files down. Not designed yet.
- Reviewer notes deferred (Copilot review of PR 1271): the dedup skip in `Pipeline.run` is keyed by
  raw digest rather than by `as_of`, but Airflow never restores processed outputs so it cannot trigger
  there; `push_state` does not delete raw parts removed by a rerun; `last_run_rows` can union two
  batches of one run key; and semval (not run by `run_all`) has a daily-federal comparison, a history
  window that includes later runs, an ISO-week Monday bug and a `staleness` fault helper that does not
  freeze the value.
- Season totals (`SEASON_*_PED_DEATHS`) are loaded once per season, with `reference_time` set to the
  Saturday ending MMWR week 26 of the season's second year. For the season in progress that date is in
  the future, so the canonical check allows it for `time_type = "season"` only.
- Not yet tested: the DAG inside the rebuilt Astro image, with local MinIO as the lake's S3.
- Before the first production run: a catalog database and role on the RDS, a read-only role for
  cast-api, the `ducklake` schema, and (to keep history) seeding the S3 raw archive and dedup baseline
  with the existing CA raw files, then loading those versions in `report_time` order. The CSV is
  overwritten upstream, so any day not archived is lost.

## Status (2026-11-19, earlier full-port state)

Done on branch `ds/stlt-dashboards-migration`:

- Image: playwright, TableauScraper, openpyxl and pdfplumber pinned in `requirements.txt`
  (`uv.lock` relocked), Chromium installed in the `Dockerfile`. Rebuilt the real image and re-ran
  `nj`, `oh` and `mi` in it (green; polars 1.44.2, duckdb 1.5.6). Playwright is system-wide
  there, no site-packages workaround needed.
- Code copied to `dags/delphi_stlt_dashboards/` (`src/`, `projects/`, `scripts/` stay siblings;
  `notes/` and `notebooks/` keep their names because the review notebook reads `notes/`).
  `FIFTYSTATE_DATA_DIR` moves data off the code tree. Tests moved to
  `tests/delphi_stlt_dashboards/` (253 pass; 2 async tests skip, see below).
- DAG `delphi_stlt_dashboards`: one task, paused on creation, pulls validation history and dedup
  baselines from S3, runs `run_all.py --no-fail-fast`, pushes everything written back to S3, fails
  if any pipeline failed. The S3 helpers are checked against local MinIO.
- `dags/common/pipeline/ducklake/`: connection and catalog helpers, tables, snapshot and archive
  ingest with tests (tombstones, null-safe diffs, patch replay). Checked against a Postgres
  catalog with MinIO data files, including a read-only attach.

Known gaps:

- Airflow runs (local stack, 2026-11-19): a full run took 32 min, pulled 0 files and pushed 910 to
  MinIO. A narrowed manual run (`{"state":"oh","source":"hosp_disease"}`) pulled 297 and pushed 302,
  so state persists across runs. The full run failed 11 pipelines: two were Polars 2 removals (fixed);
  the rest are untriaged: `ct/hospitalizations` (Tableau response missing), `la/*` (503), `vt/flu_report`
  (no PDF links, off-season), `hi/flu_report`, `ny/nursing_home_*` (reference_time after report_time),
  `mn/ltcf` (null reference_time).
- Local dev: the Astro metadata DB is Postgres 12.6 (Astro default), which needs `CREATE EXTENSION
  pgcrypto` for Airflow 3.4's migration. Data Postgres is 18.3.
- The DuckLake load is not wired into the DAG yet.
- Polars 2.1, DuckDB 2.0 and pytest 9.2 are now pinned; pytest-asyncio added (async tests run).
  Tests don't cover every `to_canonical`, so Polars-removal breakage only shows in real runs.
- `tests/common/test_nowcast_registry.py` errors against the local database (older schema);
  unrelated to this work.
- Until a run pushes to S3 once, the first run is a cold start: validation reports
  green-with-note, not real checks.
- The shared image is now about 2.7 GB larger (Chromium and its system libraries) for every DAG.
- Ruff excludes the moved code (`src`, `projects`, `scripts`, `notebooks`) to avoid a reformat
  diff. `ty` and pre-commit were not checked.
- Notebook, 50state `AGENTS.md` and notes still describe the old repo layout and commands
  (`uv run`, `data/` paths, the old Justfile). Update after the move settles.

## NSSP scale test (2026-11-19, throwaway script, local disk, file catalog)

115 raw NSSP snapshots (2024-04 to 2026-11), normalized to the canonical long schema (numeric
signals as `value`, trend text as `value_text`, nulls dropped), loaded with `ingest_run` as one
`(state='us', source='nssp')` partition: 409M snapshot rows in 1.1 GB, 65M archive rows in 185 MB
(5 versions had no changes). Both tables ended with about 115 files.

- Ingest per snapshot grew from 3 s (2M rows) to 50 s (5M rows, 115 versions in). For the last
  version: snapshot write 2.5 s, archive diff 1.2 s, `verify_version` 47 s. Verification is almost
  all of it; it scans the whole archive partition.
- Reads on the snapshot table are fast: one version (5M rows) or one series, 0.01-0.1 s; one series
  across all 115 versions 0.12 s. Archive history of one series 0.03 s.
- The archive-only "as of" query (window function over the partition) took 20 s for the latest
  version and 7 s for the middle. The API should answer "as of D" from the snapshot table (latest
  version <= D), not from the archive.
- Patch replay of the last 6 versions: 282 s, again dominated by verification.
- Caveats: state is a constant, so there is no real partitioning; local disk, not S3; the Postgres
  catalog was not used; times include only the DuckDB work, not the CSV parse (about 3 s per file).

## TODO: minimal Airflow integration (first milestone)

1. Add the Chromium steps and the extra Python dependencies to this repo's
   `Dockerfile`, `packages.txt` and `pyproject.toml`. Check the Astronomer image
   build time and size.
2. Copy the code to `dags/delphi_stlt_dashboards/` with the package behind
   `.airflowignore` and a thin DAG file, so the scheduler never imports every pipeline.
3. One DAG, one task: run `run_all.py` with `--no-fail-fast`, then fail the task if any pipeline failed.
4. At task start pull the state a run needs from S3, and at the end push it back
   (raw archive, `_last_success.sha256` dedup baselines, validation history, goldens).
   Output paths can stay local on the worker.
5. Add the DuckLake load step after a successful run (see below): for each pipeline's
   `canonical_{as_of}.parquet`, call `ingest_run` with the file's `report_time`.
6. Move the review notebook and update the self-hosted review machine.

## TODO: DuckLake utilities (this repo, `dags/common/`)

- Catalog setup on the existing RDS: dedicated database or schema and role, read-only role for cast-api.
- Ingest helper: write a full snapshot, then update the diffed archive.
- Archive materializer: tombstones for keys that disappear, null-safe comparison
  (`stratum` and `value` are nullable), and a check at every drop that rebuilding
  the as-of snapshot from the archive matches the stored one.
- Patch handling: clip history at the patch point and replay forward from stored snapshots.
- DuckDB memory-limited runner, based on the `postgres_hook` pattern.
- Compaction and snapshot-expiry DAG, with an owner. Expiry must never delete data
  that carries `report_time` meaning.
- Pin the DuckDB and DuckLake versions here and in cast-api.

- Rename `measure` to `signal` to match the V5 versioned table schema (canonical schema, DuckLake
  tables, cast-api).
- Review tombstones (optional, or report exactly what the source gives); see the ducklake README.
- Compaction DAG for small Parquet files (owner needed), and sorted files per
  (state, source, measure, geo, stratum, reference_time, report_time).
- Test the lake on real-sized data: a DuckLake version of the NSSP DAG, using the raw snapshots in
  `_local/prod_bucket_mirror/nssp` (~180 snapshots).
- Make `verify_version` incremental or opt-in once archive materialization is trusted; on NSSP
  ingest time grew from ~3 s to 20 s+ per snapshot, probably because the as-of check scans the
  whole archive partition (time each step to confirm).
- Pre-install the DuckDB extensions (`ducklake`, `postgres`, `httpfs`) in the image.
- Dependency bumps (Polars 2.1, DuckDB 2.0, pytest 9.2) are their own early commit, so other DAGs
  get them on dev before the new pipelines.
- Triage the failing pipelines from the first full Airflow run (listed in Known gaps).
- Architecture record and physical layout: `dags/common/pipeline/ducklake/README.md`.

## TODO: cast-api (separate branch)

- Backend interface with a DuckLake executor, attached read-only. Per-query memory and thread limits.
- `stlt_dash` source prefix dispatches to it from `/snapshot/` and `/archive/`; stubs first, tested against a small local fixture lake.
- Decide the response columns early (canonical to API names, and where `stratum` lands).
- Later: parquet or redirect-based archive downloads behind a CDN, and a byte-based rate limit.

## Report time and folder dates (decision, 2026-12-01)

- **`report_time` is the UTC time of the pull**, a naive UTC timestamp, as for the other pipelines (`docs/REPORT_TIME.md`). The lake's `report_time` is a TIMESTAMP. A pipeline opts in with `report_time_is_pull_time = True` (CA does); the base class then stamps the canonical frame in `_write_canonical`. Other pipelines still write the run date, which the lake loader reads as midnight UTC.
- **`as_of`, the date that names folders and files, is the Eastern (America/New_York) date of the run.** The DAG computes it from `dag_run.run_after`.
  - *Assumption:* the team and nearly all publishing agencies are on the US East coast, and nothing is dropped late in the Eastern evening.
  - *Consequence:* a pull after about 19:00 EST has a UTC stamp on the next day. If it were stamped into a UTC-dated folder, NSSP's late-file rule (`nominal_ts_from_key`) would clamp it to 23:59:59 of the folder day. That is acceptable for a rare late patch, but it is a real edge, so revisit it if evening pulls become normal.
- **cast-api reads date bounds as whole days**: `snapshot_date=d` and `report_time_query=<=d` include every report before `d+1`, so a day's snapshot is its last report. Report times are served as stored; a value at exactly midnight is served at noon.
- **Not done yet:** the raw file is not stamped with the pull time (NSSP puts it in the S3 key). Canonical files carry their own `report_time`, so the lake can be rebuilt from them, but a rebuild from raw alone would get a new pull time.

## TODO next (other pipelines and clean-up; deliberately not part of the CA release)

- Set `report_time_is_pull_time = True` on each other STLT pipeline and update their tests; the base already supports it.
- Stamp the pull time into the raw artifact (NSSP-style S3 key) and read it back, so a rebuild from raw reproduces `report_time`.
- Rename the canonical `source` column to `pipeline_id` and revisit the canonical schema against this repo's conventions.
- API key gating for the `stlt_dash` sources in cast-api. Today they are open: `authorize_source` passes any `stlt_dash*` name, `/metadata/` reports `restricted: false`, and only the anonymous rate limit applies (3 requests a minute without a key). Decide which sources need a key, then map them to roles. Roles are keyed by exact source name (`SOURCE_TO_ALLOWED_ROLES`), and lake source names are open-ended, so this needs a prefix or pattern rule. `/metadata/`'s `restricted` and `accessible` fields should follow, and so should the access log.
- `/schema/`, `/aux_data/` and the other discovery endpoints in cast-api for lake sources (`/metadata/` is done).
- Re-check the evening-pull edge above once real publishing times are known.

## Source naming (subject to revision)

Rows land in the lake under `stlt_dash_<state>_<pipeline>` (CA: `stlt_dash_ca_respiratory_dashboard`), built by `lake_source()` in `dags/delphi_stlt_dashboards/utils/lake_load.py`. That is the `source` cast-api serves; its `stlt_dash` prefix is what routes a request to the lake. The raw and canonical files keep the pipeline's own name, so the lake can be dropped and rebuilt from the canonical files under any naming scheme. The naming and the canonical schema are expected to change as more pipelines move here.

## Later, not blocking

- Per-state DAGs; watch scheduler and UI behaviour as the DAG count grows.
- Replace local-disk paths with an S3-backed path layer.
- Review dashboard reading from cast-api instead of raw files, with a cache layer.
- Move tabular work from Polars to DuckDB.
- A high-memory worker pool for Chromium pipelines if memory ever becomes a problem.
- Review references to 50state commit hashes and the old repo's `notes/`.
