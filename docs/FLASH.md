# flash: anomaly ranking for indicator signals

flash (FlaSH, "Flagging Streams in public Health") ranks the streams of a source by how unusual their newest values are.
A reviewer reads the top of the ranked list in the fault-record dashboard instead of looking at every stream.
The method is from Joshi et al., [IJCAI 2023](https://arxiv.org/abs/2306.16914), and the deployed system is described in [arXiv 2506.04429](https://arxiv.org/abs/2506.04429).
The original code is `outshines_sparky/prod_run_func.py`, a cron script that read and wrote a MySQL database.
This document covers the port in this repository.

## Where the code is

| File | Role |
|---|---|
| `dags/common/pipeline/utils/flash.py` | The algorithm. Polars only, no database, no Airflow. |
| `dags/common/pipeline/utils/flash_task.py` | The Airflow task and all Postgres I/O. |
| `include/sql/common/flash/` | The queries the task runs. |
| `dags/delphi_<source>/utils/constants.py` | One `FLASH_SOURCE` declaration per scored source. |
| `tests/common/test_flash.py`, `tests/common/test_flash_task.py` | Hand-computed algorithm tests, and a Postgres test of the task. |

## How a stream gets its score

A stream is one `(signal, geo_type, geo_value)`.
A source with an extra key, such as pophive's `age_group`, folds it into the signal name (`covid_n_ed::65+`), so each combination is its own stream.

0. **Clean-up.**
   A NaN value is treated as missing.
   Dates that most streams of the same signal and geo type have not reached yet are dropped.
   Without this, the few geos that get a new period first are compared with each other only, and a flat stream can top the list.
1. **Deviation from the stream's own mean.**
   For each window length `w` and each window start, the task predicts the window from the mean of the rest of the stream's lookback and takes `observed - predicted` at each offset in the window.
   The difference is scaled by `log(#observations) * log(population)`.
   The last step of a stream is never inside a window, so a newest value that is still arriving is not scored.
2. **Comparison with sibling groups, on the same day.**
   Streams are pooled into sibling groups, for example the states of one HHS region.
   For one signal, geo type, window, offset and date, each group is reduced to its largest absolute difference.
   The score of a stream is the fraction of the *other* groups that it beats.
   The scores of a window are averaged over its observed offsets.
3. **Ranking.**
   The task keeps the best window per stream and date and keeps the streams above `score_threshold`.
   After those rows it appends one row for every other stream in `backfill_geo_types`, so that a map of those geos is never blank.
   A stream is in the list once: as flagged rows, as an insurance row or as a backfill row.

**A high score is more anomalous.**
A score of 1.0 means the stream moved more than every other sibling group did that day.
The comparison is across geos on one day, not against the stream's own history, so an effect that hits every geo at once (a holiday, a reporting delay) does not flag every stream.

Most rows in the list tie at 1.0.
`margin` breaks the tie: the stream's difference divided by the largest difference of any other group.
The flagged rows are ordered by geo, the geo with the best row first, and best row first inside a geo.
`margin` is not published; it only decides `rank`.

### Insurance rows

One row from a geo that was *not* flagged is put at a random position in each block of 10 flagged rows, up to `insurance_sample_n` rows.
The row is the best row of a stream that is below `score_threshold`.
A reviewer should mark these as unremarkable.
They check the ranking and the reviewing.

## Output tables

Each scored source gets three tables in its own schema.
A run builds them under temporary names and then replaces the rows of the published tables in one transaction, so a reader never sees an empty table or tables from two runs.
The published tables themselves are kept, so a `GRANT` or a view on them stays valid.
If the column layout of a source changes, drop its three tables by hand before the next run.
The fault-record backend reads these tables; do not change a column without changing its models.

- `{source}.flash_scores`: `signal`, `geo_type`, `geo_value`, the source's extra key columns, `time_value`, `window_days`, `value`, `score`, `reviewed`, `rank`.
  `time_value` is the start of the window and `value` is the published value on that date.
  `reviewed` is always 0, because the dashboard keeps its own review state.
- `{source}.flash_geo_avg`: `geo_type`, `geo_value`, `average_score`, the mean score of a geo's rows in `flash_scores`.
- `{source}.flash_signal_counts`: `signal`, `count`, the number of rows per signal in `flash_scores`.

The rows are replaced on every run and are not versioned.

## Adding a source

1. Add a `FLASH_SOURCE = FlashSource(...)` to the source's `constants.py`.
   - `sibling_parents` maps each geo type to score to the geo type that groups it, for example `{"state": "hhs"}`.
     Use `None` for a level with too few parents to compare, such as HHS regions; each geo is then its own group.
     Leave out geo types that must not be scored, such as the nation.
   - `extra_key_cols` lists key columns other than signal and geo.
   - `excluded_fill_methods` drops fill variants that would fake anomalies. Zero-filling does.
   - `config` holds the time grid and thresholds.
     For a weekly source use `step_days=7`; `windows` are then in weeks.
2. In the pipeline DAG, call `make_flash_task(CONST.FLASH_SOURCE)(crosswalk_table_name, config["versioning_config"])` and put it after `versioning_tasks["after"]`.
3. Add the source to the fault-record backend's flash registry.

The task reads the open rows of `{source}_versioned.main`, so it must run after versioning ingest.
It skips itself on backfill runs (those that set `emit_versioned_asset` to false).
The lookback and the scored dates of a signal are counted back from the newest date of that signal, not from today.
A source can lag real time by weeks, and the signals of one source can lag each other.
A signal whose newest date is more than `history_days` behind the newest date of the source has stopped, and is not scored.
`scoring_days` is the span of window starts that get a score.
A failure of the task fails the DAG run, after the data is versioned.

## Differences from the original

These are deliberate.

- **Time grid.**
  The original put every source on a daily grid.
  A weekly source then had six empty days per week, and a window score was diluted by the empty offsets.
  The port scores a source on its own grid (`step_days`) and averages over observed offsets only.
- **One value per sibling group.**
  The original appended the comparison value of a group once per member added, so partial groups were in the comparison set.
  The port has one value per group.
- **The stream's own group is left out.**
  With one value per group there are few values per comparison (10 HHS regions for states).
  A stream can never beat its own group, so with the original formula the best possible score would be 0.9 and nothing would pass the 0.99 threshold.
  The port divides by the number of other groups, so 1.0 is reachable at every level.
- **Levels are scored apart.**
  The original compared every geo of a signal with every group at every level.
  The port compares a state with groups of states only.
- **`margin`** is new, see above.
- **The common frontier** is new, see step 0.
  The original only left out the last day of each stream.
- **Backfill rows are at the end of the list.**
  The original mixed them into the geo blocks.
- **No carry-forward.**
  The original kept one table for all sources and carried the rows of other sources forward.
  Each source has its own tables here, so a run replaces them.
- **The whole ranked list is published.**
  The original dropped every row after the last block that received an insurance row, about 100 rows.
- **No multi-level map blend.**
  `flash_geo_avg` is a flat average per geo.
  The original blended a county with its state and the nation for a county map.
- **Population** comes from the geomap crosswalk (`{crosswalk}_geo_pop`), not a CSV.
  A geo with no population gets 2, as in the original.
- **Sibling groups** come from the geomap crosswalk (`{crosswalk}_pairs`).
  A geo that spans parents, such as an MSA in two states, goes to the parent that holds most of its population.

## What the first runs showed

The task ran on a copy of the real pophive and nssp data in November 2026.

- **Suppressed counts.**
  PopHIVE replaces a count below 10 with 5.
  In a small geo, the covid, flu and rsv percentages of an age group are then the same number, 5 over a small total, and they jump when the total changes.
  The District of Columbia led the pophive list for this reason.
  42 of the 375 flagged pophive rows had a suppressed count.
  The versioned table has no suppression flag, so the task cannot leave these rows out yet.
- **Levels where each geo is its own group.**
  With `None` as the parent, one geo wins every cell.
  All 183 pophive HHS rows were flagged.
  This is the strongest case for a floor on `margin`.

## Open questions for the method's authors

- Is leaving out the stream's own group the right correction for small comparison sets, or should levels be pooled as in the original?
- On any date, the most extreme stream of a signal and level scores 1.0, however small its move.
  `margin` orders these rows but does not remove them.
  A floor on `margin` would.
- Should a source be able to mark values as suppressed, so that the task leaves them out?
- `margin` is infinite when every other group is exactly flat.
  It has not happened in real data.
