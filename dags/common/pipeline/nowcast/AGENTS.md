# nowcast

DAG factories and helpers for running the nowcast R image (`nowcast/run_nowcast.R`) against versioned data.

- `dag.py` — `make_nowcast_dag`: asset-triggered DAG that runs every config for one report date.
  `split_geo_groups` makes one mapped task per config and geo group (`geo_groups` in the config; the task gets the group as `geo_type`).
  If Airflow groups several events into one run (for example, after the DAG was paused), `latest_event_for_source` keeps only the latest event for the DAG's source; the backfill DAG fills the dropped dates.
- `registry.py` — queries on `nowcast_registry.model_artifacts`:
  - `registry_params` reproduces the params JSON that `run_nowcast.R` stores, so that configs can be matched to registry rows.
  - `missing_report_dates` is used by `../versioned_asset_backfill_dag.py` to emit only report dates that were not attempted.
  - `drop_nowcasts` is used by the `drop_nowcasts` DAG in `dags/delphi_utility_dags.py`.
  - Registry rows have the `geo_types` of their group; rows with `NULL` are from before geo groups and count for every group.
- `resources.py` — pod resources from the `nowcast_pod_resources` Airflow Variable (rules that match on pipeline, source, model, signal, and geo type).
  `../utils/nowcast_container.py` applies them to the KubernetesPodOperator; pods without a matching rule get the Astro default.

A config's identity comes from its params, `probs`, `preferred_dow`, and training exclusions (see `.artifact_params` in `delphi-api-nowcasters/R/db.R`).
If the R side changes how it serializes these, `registry_params` must change with it.
