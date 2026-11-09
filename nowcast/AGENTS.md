# nowcast

R image that fits nowcasting models on versioned data and writes quantile predictions to Postgres.
Human docs: the `Nowcasting` wiki page (checked out at `../epidata-etl.wiki/Nowcasting.md`).

## Files here

- `run_nowcast.R` — container entrypoint. Parses CLI flags, pulls versioned data for its geo types, registers the artifact, runs one model, replaces the rows for `(report_time, signal, geo_type)` in the prediction table, marks the registry row finished (`finish_artifact`), and logs memory use per stage.
- `delphi-api-nowcasters/` — git submodule with the `delphiNowcasters` R package (models, triangle coercion, DB helpers). Commit changes there separately, then bump the submodule pointer here.
  - `R/model_delphirf.R`, `R/model_epinowcast.R` — `run_<model>()` coerces the triangle and loops over geos; `run_<model>_for_geo()` fits one geo.
  - `R/data_munging_utils.R` — `coerce_to_weekly_triangle()` / `coerce_to_daily_triangle()`.
  - `R/db.R` — `compute_artifact_id()`, `register_artifact()` (also creates the prediction table), `prediction_exists()`.
  - `R/output.R` — epinowcast summary to output rows.
- `Dockerfile`, `install_packages.R`, `renv.lock` — image build. `run_local.sh` runs the image against the local DB with the working-tree R code mounted in.

## Used elsewhere

- `dags/common/pipeline/nowcast/dag.py` — `make_nowcast_dag()`, triggered by a versioned asset; one mapped task per config.
- `dags/common/pipeline/utils/nowcast_container.py` — builds the `run_nowcast.R` CLI and runs the image (Docker locally, KubernetesPodOperator in Astro).
- `dags/common/pipeline/versioned_asset_backfill_dag.py` — `{pipeline}_nowcast_backfill`, replays versioned asset events for past dates.
- Per-dataset DAGs: `dags/delphi_nhsn/nhsn_nowcast.py`, `dags/delphi_claims_data/claims_{inpatient,outpatient}_nowcast.py`. Model configs (`NOWCAST_CONFIGS`) and `TRAINING_EXCLUSIONS` live in each dataset's `utils/constants.py`.
- `include/sql/nowcasting/` — registry DDL (`nowcast_registry.model_artifacts`).
- `tools/migrate_model_cache.py` — one-off model cache layout migration.
- Local compose: `nowcast-docker` sidecar in `common-services.yaml`; build/push with `just build-nowcast-image`.

## Conventions

- Prediction tables are `<pipeline>_nowcasts.<nowcaster>_<artifact_id>`, key `(report_time, reference_time, geo_type, geo_value, signal, output_type, output_type_id)`.
  - `report_time`: the requested as-of date. `reference_time`: the date being predicted. Names follow the Epidata API, not hubverse (`origin_date`/`target_end_date`).
  - Every model predicts the finalized value. A model's internal "final" lag (e.g. DelphiRF `ref_lag`) is a model param, not an output column. Truth is the latest available version.
- The input triangle keeps the epinowcast names `reference_date` / `report_date`. Do not rename them.
- `fitting_date` (the date returned by triangle coercion, snapped to `preferred_dow` for weekly data) is not `report_time` (the requested date). Predictions are stored under `report_time` so that `prediction_exists()` finds them on a rerun.
- One run covers one geo group (`--geo-type`). The groups of a configuration share the prediction table, so the delete, `prediction_exists()`, and the registry row (`geo_types`) are per geo group.
- `artifact_id` = first 16 hex of `sha256(nowcaster|signal|params_json)`. The params are `probs`, `preferred_dow`, the `--params` JSON, and `exclusions`. The training data, report date, geo type, and R-function defaults are not in the hash. Details are in the wiki.
- There is no migration tooling for prediction tables. `register_artifact()` uses `CREATE TABLE IF NOT EXISTS`, so a schema change needs a manual `ALTER` on existing tables.
