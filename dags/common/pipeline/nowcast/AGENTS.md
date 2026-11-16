# nowcast

DAG factories and helpers for running the nowcast R image (`nowcast/run_nowcast.R`) against versioned data.

- `dag.py` — `make_nowcast_dag`: asset-triggered DAG that runs every config for one report date.
  `split_geo_groups` makes one mapped task per config and geo group (`geo_groups` in the config; the task gets the group as `geo_type`).
  If Airflow groups several events into one run (for example, after the DAG was paused), `latest_event_for_source` keeps only the latest event for the DAG's source; the backfill DAG fills the dropped dates.
  The backfill DAG adds each event to `versioning.run_queue` (dag_id from `run_queue_dag_id`) and waits for capacity before it emits, which limits the active nowcast runs.
  `dequeue_events` removes the entries when the run ends, also if it failed.
- `registry.py` — queries on `nowcast_registry.model_artifacts`:
  - `registry_params` reproduces the params JSON that `run_nowcast.R` stores, so that configs can be matched to registry rows.
  - `resolve_artifact_id` and `annotate_artifact_ids` use it to find the artifact ID of a config; `evaluation_dag.py` and `tools/render_nowcast_eval.py` use them.
    They take the training exclusions, because these are part of the artifact ID.
    `resolve_artifact_id` raises if more than one artifact ID matches the config.
  - `missing_report_dates` is used by `../versioned_asset_backfill_dag.py` and by `build_run_grid` in `evaluation_dag.py` to find, for each report date, the geo groups of configs without a finished registry row (`finished_at`, set by `run_nowcast.R` when it ends without error).
    The backfill event carries them as `configs` (`config_key` values), and `select_configs` in `dag.py` runs only those.
  - `drop_nowcasts` is used by the `drop_nowcasts` DAG in `dags/delphi_utility_dags.py`.
  - Each registry row has the `geo_types` of the geo group of its run.
- `training_exclusions.py` — exclusion rules that more than one pipeline uses (the 2025 government shutdown).
  Each pipeline's nowcast, backfill and evaluation DAGs must get the same `training_exclusions`, otherwise they write to different artifacts.
- `eval_index.py` — the `index.html` page that lists the evaluation notebooks in a prefix; `parse_eval_filename` reads `{signal}_{start}_{end}_{dow}_{geo_type}.html`.
  `evaluation_dag.py` uploads it next to the notebooks, and `tools/render_nowcast_eval.py` writes it locally.
- `resources.py` — pod resources from the `nowcast_pod_resources` Airflow Variable (rules that match on pipeline, source, model, signal, and geo type).
  `../utils/nowcast_container.py` applies them to the KubernetesPodOperator; pods without a matching rule get the Astro default.
  The `parallel_cores` rule key is not a Kubernetes resource; the container gets it as the `NOWCAST_PARALLEL_CORES` environment variable.
- `run_nowcast` (in `dag.py`) retries only when Kubernetes refuses the pod because the namespace CPU quota is full (`is_quota_rejection`); all other failures fail at once.
  The pool size times the pod CPU equals that quota, so a pod that stays after its task stops blocks new pods.
  `run_nowcast_container` sets the `on_kill` of the outer task to that of the KubernetesPodOperator, so that a stopped task deletes its pod.

- `score_evaluation.py` — `score_nowcast_evaluation` writes the `{nowcaster}_{artifact_id}_scores` tables and the two null tables (`null_scores`, `null_fill_forward_scores`).
  The null nowcast and the truth are computed only for the geo types (and the null also only for the signals) that the models predict in the date window (`value_filter`).
  All score tables keep the rows outside the date window, so `score_models=False` or `score_null=False` keeps the earlier scores.
  The `score` task in `evaluation_dag.py` skips each kind when the run grid is empty, unless the `force_score` or `force_null_score` param is set.
  It also scores the models if an artifact has predictions but no score table (for example after the backfill DAG made all nowcasts, or after migration 0019, which copies predictions but not scores).
- `render_evaluation_notebook` in `evaluation_dag.py` runs on the `notebook-generation` Astro worker queue, which has more memory.
  Each Astro deployment must have this queue, otherwise the task stays queued.
- `assemble_evaluation.py` — `assemble_evaluation_data` reads the scores, predictions, truth and versioned context for the evaluation notebook.
  All bulk reads go through `get_polars_df` (Arrow).
  `read_null_scores` semi-joins the null tables onto the model score keys in Postgres, because all consumers inner-join null rows onto model rows.
- `scoring_exclusions.py` — `compared_rows_clause` leaves stale keys (see `data_latency` in `null_score_ddl.sql`, limit `max_data_latency_weeks`) and the training exclusion windows out of the score and prediction reads of `assemble_evaluation.py`.
  `stale_keys_sql` lists the stale keys for the notebook.
- `evaluation.py` — helpers of the evaluation notebook; `restrict_to_common_support` keeps, for each lag, the keys that every model at that lag has.

`evaluation_dag.py` takes `fill_methods` for pipelines whose geos have more than one `fill_method` (e.g. NSSP).
`fill_method_filter` turns it into one SQL clause for the truth, null nowcast, versioning summary and context reads, and the container passes it to `run_nowcast.R` as `--fill-methods`.
The fill methods are not part of the artifact ID.

A config's identity comes from its params, `probs`, `preferred_dow`, and training exclusions (see `.artifact_params` in `delphi-api-nowcasters/R/db.R`).
If the R side changes how it serializes these, `registry_params` must change with it.
Nowcast configs and training exclusions must be ASCII, also in free text such as an exclusion `reason` (see `nowcast/AGENTS.md`).
