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
5. Add the DuckLake load step after a successful run (see below).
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

## TODO: cast-api (separate branch)

- Backend interface with a DuckLake executor, attached read-only. Per-query memory and thread limits.
- `stlt_dash` source prefix dispatches to it from `/snapshot/` and `/archive/`; stubs first, tested against a small local fixture lake.
- Decide the response columns early (canonical to API names, and where `stratum` lands).
- Later: parquet or redirect-based archive downloads behind a CDN, and a byte-based rate limit.

## Later, not blocking

- Per-state DAGs; watch scheduler and UI behaviour as the DAG count grows.
- Replace local-disk paths with an S3-backed path layer.
- Review dashboard reading from cast-api instead of raw files, with a cache layer.
- Move tabular work from Polars to DuckDB.
- A high-memory worker pool for Chromium pipelines if memory ever becomes a problem.
- Review references to 50state commit hashes and the old repo's `notes/`.
