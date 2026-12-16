# nowcast

DAG factories and helpers for running the nowcast R image (`nowcast/run_nowcast.R`) against versioned data.

- `dag.py` — `make_nowcast_dag`: asset-triggered DAG that runs every config for one report date.
  `split_geo_groups` makes one mapped task per config and geo group (`geo_groups` in the config; the task gets the group as `geo_type`).
  If Airflow groups several events into one run (for example, after the DAG was paused), `latest_event_for_source` keeps only the latest event for the DAG's source; the backfill DAG fills the dropped dates.
  The backfill DAG adds each event to `versioning.run_queue` (dag_id from `run_queue_dag_id`) and waits for capacity before it emits, which limits the active nowcast runs.
  `dequeue_events` removes the entries when the run ends, also if it failed.
- `registry.py` — queries on `nowcast_registry.model_artifacts`:
  - `registry_params` reproduces the params JSON that `run_nowcast.R` stores, so that configs can be matched to registry rows.
  - `missing_report_dates` is used by `../versioned_asset_backfill_dag.py` to find, for each report date, the geo groups of configs without a finished registry row (`finished_at`, set by `run_nowcast.R` when it ends without error).
    The backfill event carries them as `configs` (`config_key` values), and `select_configs` in `dag.py` runs only those.
  - `drop_nowcasts` is used by the `drop_nowcasts` DAG in `dags/delphi_utility_dags.py`.
  - Each registry row has the `geo_types` of the geo group of its run.
- `model_version.py` — `NOWCAST_MODEL_VERSION`, which every config has as `model_version` in its params, so it is in the artifact ID and the config key.
  Increase it when a change in DelphiRF or delphiNowcasters changes the predictions; the configs then write to new artifacts and the old ones stay for comparison.
  `run_nowcast.R` removes it before it calls the model; `test_nowcast_configs_have_the_current_model_version` checks every pipeline's configs.
- `recommendations.py` — the artifacts that the API serves by default, in `nowcast_registry.recommended_artifacts`.
  A config is recommended when it has a `recommended` key: `{"default": bool, "geo_types": [...]}` (both optional).
  `default` marks the artifact that the API serves when the request names no artifact; the other rows are the recommended config of each nowcaster.
  Without `geo_types`, the row has a NULL `geo_type`, which applies to the geo types that no other row of the signal names.
  `make_nowcast_dag` calls `validate_recommendations` when the DAG file is parsed.
  The `sync_recommendations` task runs after `run_nowcast` (also when runs fail) and replaces the rows of the DAG's source.
  It gets each artifact ID from the registry, so a recommended config must have run once; if one has no registry row, the task fails and the table does not change.
- `training_exclusions.py` — exclusion rules that more than one pipeline uses (the 2025 government shutdown).
  Each pipeline's nowcast and backfill DAGs must get the same `training_exclusions`, otherwise they write to different artifacts.
- `resources.py` — pod resources from the `nowcast_pod_resources` Airflow Variable (rules that match on pipeline, source, model, signal, and geo type).
  `../utils/nowcast_container.py` applies them to the KubernetesPodOperator; pods without a matching rule get the Astro default.
  The `parallel_cores` rule key is not a Kubernetes resource; the container gets it as the `NOWCAST_PARALLEL_CORES` environment variable.
- `run_nowcast` (in `dag.py`) retries only when Kubernetes refuses the pod because the namespace CPU quota is full (`is_quota_rejection`); all other failures fail at once.
  The pool size times the pod CPU equals that quota, so a pod that stays after its task stops blocks new pods.
  `run_nowcast_container` sets the `on_kill` of the outer task to that of the KubernetesPodOperator, so that a stopped task deletes its pod.

`make_nowcast_dag` takes `fill_methods` for pipelines whose geos have more than one `fill_method` (e.g. NSSP); the container passes it to `run_nowcast.R` as `--fill-methods`.
The fill methods are not part of the artifact ID.

Evaluation of the nowcasts is not in this repository; it reads the predictions from the API.

A config's identity comes from its params, `probs`, `preferred_dow`, and training exclusions (see `.artifact_params` in `delphi-api-nowcasters/R/db.R`).
If the R side changes how it serializes these, `registry_params` must change with it.
Nowcast configs and training exclusions must be ASCII, also in free text such as an exclusion `reason` (see `nowcast/delphi-api-nowcasters/AGENTS.md`).
