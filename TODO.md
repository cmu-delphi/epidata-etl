# `delphi_derived` migration: open work

State of the `fill_method` to `delphi_derived` migration (rule and per-source table: [docs/DERIVED.md](docs/DERIVED.md)).
This PR and #1241 are the only parts that were pushed. The rest was done locally (jj bookmarks, not on the remote), reviewed once, and parked. This file records what is left and what the review found, so whoever picks it up does not start from zero.

## Why this is not straightforward

Mostly because fill-ave is a different operation from fill-zero, so switching forces per-source choices. We found no latent bug in the DP code.

1. **Fill-ave changes what the numbers mean, so it needs decisions fill-zero never did.**
   - Counts become estimates. Zero-fill sums what was reported (a lower bound); ave-fill scales the present children up to the target's full population. That drives the claims denominator and censor-threshold question and the nickel `k²` problem.
   - It needs a definition of "missing". Zero-fill treats missing, NULL and zero alike. Ave-fill must decide per column whether an explicit NULL means zero (censored or low) or not reported (`explicit_null`). Only the data owners can answer this for nickel and claims.
   - Ratios need a shared presence rule. With one denominator per column, a numerator and its paired denominator can be imputed over different sets of counties. Zero-fill kept them consistent by accident.
   - Presence now drops rows. Ave-fill drops groups with no present value, which is the nssp state change (a suppressed state used to get a NULL version and now gets no row).
2. **DP is affected only because ave-fill breaks an assumption the variance code made.** Nickel's `noise_var` is propagated as a plain sum, exact when all weights are 1. Ave-fill scales by `k`, so variance must scale by `k²`. Whether the scale factor matters for privacy accounting is unchecked, and the ε values are still placeholders.
3. **Some problems predate this work.**
   - Replaying a source onto an existing run ledger leaves holes in version history. It surfaced because the plan deletes zero-fill history and replays.
   - `fill_method` was never one consistent idea: quartz geomaps from zip yet is stamped `source`, nwss_wval medians are stamped FALSE although several rows go into each, and sleepcycle zero-fills undocumented. A rule-based flag exposes each and needs a per-source ruling.
4. **The migration itself is costly.** Replacing a primary-key column on billion-row tables means long locks, a dual-write period, and a deploy order that only works as one release. `2026-12-01_delphi_derived_column` leaves NULL gaps in the new column and the audit triggers. Dropping the column breaks external readers (Epidata API, notebooks).
5. **Our own bugs.** The nrevss column order (fixed here) and the weak duplicate check in 0029.

The plan is sound. Each source needs a short decision about what its NULLs and missing days mean. The two real defects to fix before any rollout are the replay holes and the nssp NULL behaviour.

## Plan

1. **Helpers and `DERIVED.md`** (#1241). Done.
2. **Additive schema change** (this PR). Adds `delphi_derived`, backfills from `fill_method`, dual-writes. Done, with the fixes below.
3. **Geomapping to `ave` only, one change per source.** Local, not pushed: nssp, pophive, nrevss, nndss, nhsn, claims. Each deletes that source's `zero` history in a migration (0018-0023) and needs a replay. nickel is not converted.
4. **Per-column fill-ave** (`explicit_null`, per-column denominators in `run_geomap`). Local. Needed before nickel.
5. **Mark smoothed and time-aggregated outputs derived**, one change per source with a history-fixing migration: nrevss, claims, quartz, sleepcycle, nickel, vha_respiratory. Local (0024-0028).
6. **Drop `fill_method`** from keys, metadata keys, SQL, tests, docs. Local, migration 0029.
7. **Nickel to `ave`.** Not started. Design problems are in `docs/NICKEL_AVE_FILL.md` (local, not on this branch): `noise_var` needs `k²` under ave-fill (add `variance_cols` to `run_geomap`), numerator and denominator can be imputed over different county sets, the 7-day window gate meets imputation, and DP accounting for the scale factor.

The local work lives in the author's jj repo as bookmarks `ds/geomap-multicol-ave`, `ds/derived-*-ave`, `ds/derived-*-smooth`, `ds/derived-nickel-doc` and `ds/derived-drop-fill-method`; the remote branches were deleted.

## Review findings (a Fable review of the full local stack)

Confirmed unless marked plausible.

### Fixed in this PR

- nrevss `insert_signal.sql` put `delphi_derived` before `time_value` in its SELECT while the INSERT column list follows `LONG_TABLE_COLUMNS`, so Postgres raised `DatatypeMismatch` on every run. The SELECT order now matches the column list. No test covers this SQL; a test that runs it against Postgres would have caught it.

### Open: this PR (migration `2026-12-01_delphi_derived_column`)

- **NULL window.** The default is dropped right away, but the header says to apply the migration before deploying the new code. Old code does not name the column, so every row ingested in between gets NULL. The re-run UPDATE only fixes non-`source` rows, and attribute-only changes are never re-versioned, so `source` rows stay NULL.
- **Audit triggers.** `versioning_setup_task` only creates triggers when absent, and the trigger functions list columns by name. The migration does not rewrite them, so audit rows written after it keep NULL `delphi_derived`.
- **Schema drift.** Fresh environments create the column `NOT NULL` in the main and audit tables; migrated ones are nullable.
- **Locks.** The whole DO block is one transaction, so the `ADD COLUMN` locks on every versioned table are held across all the large UPDATEs. The header suggests ctid batches but no script exists.

### Open: later steps (local)

1. **Replays leave holes in version history** (migrations 0021-0023, and the nrevss replay in 0020). When later runs already exist in `pipeline_runs`, a new key is inserted closed as `[t2, t2p)`, and the next replayed file with the same value is dropped by the unchanged-value filter, so the row is never extended. Reproduced with `run_versioning_ingest`. Affected: claims msa/hhs/state/census/nation, nhsn census, nndss hhs/census. Safe route: `clip_versioned_table` back to the start, then replay in order, or fix the patch path.
2. **nssp state rows with NULL/NaN values are no longer emitted.** State now goes through ave-fill, whose HAVING drops groups with no present value. A state/week revised to suppressed used to get a NULL version; now the stale value stays open and nothing deletes it. nndss state may be affected the same way (not checked). pophive is not.
3. **Migration 0029's duplicate check is weak** (plausible). It only catches rows with the same key and the same start. An open `zero` row next to an open `ave` row passes, then two open rows per key remain and the next ingest hits a PK violation. Add a check for more than one open row per key without `fill_method`, or for any remaining `fill_method='zero'` outside nickel.
4. **Deploy order.** The 0018-0023 headers say "apply after the new code is live", but the tip code cannot ingest until 0029 has run and 0018-0023 need `fill_method`. A workable order: pause ingests, `2026-12-01_delphi_derived_column`, 0018-0028, 0029, deploy, run `refresh_metadata_tables` once per table (with non-default keys for sources that have `age_group`), then replays.
5. **Sources that contradict `DERIVED.md`.**
   - quartz: every published geo is mapped from zip with zero-fill, but the raw signals are stamped `FALSE` and the doc row says all geos are source.
   - nwss_wval: state and nation medians over sites are stamped `FALSE`, against the "two or more source rows" rule. It has no row in the table.
   - sleepcycle: still zero-fills, and unlike nickel this is not documented as an exception.
   - vha_respiratory: cumulative sums over children are `FALSE` (see questions).
6. **Claims ave-fill on daily county counts** (plausible). Each day's present counties are scaled up to the full target population before the 7-day sum. If a missing county-day means zero claims, state/msa/nation denominators are inflated and the censor threshold applies to inflated counts.
7. **Three intermediate commits in the drop-`fill_method` stack are inconsistent** (constants changed before the SQL). Only matters for bisecting.
8. **Minor.** Count-like ave passthrough for source-grain state gives float drift up to 6e-11 (below the versioning tolerance). The `explicit_null='zero'` branches divide by an unguarded `SUM(crosswalk.pop)`. `SLACK_API_CURL` in nssp still sends `fill_method=source`. `NICKEL_AVE_FILL.md` reserves migration 0024, which nrevss now uses. Claims `SOURCE_GEOS` is dead code. External readers (the Epidata API, R notebooks) that select or filter on `fill_method` break when 0029 runs.

### Checked and fine

Attribute columns in versioning (update, insert and restore rows carry the right attribute; no double versioning), fill-ave SQL for existing callers, the 0029 mechanics (trigger functions, index regex, PK rebuild, metadata merges), no duplicate keys once `fill_method` is gone, and the suite at the tip (435 passed, `test_nowcast_registry.py` deselected).

## Open questions

- **Nickel.** Switch to `ave` (needs `variance_cols`, the numerator/denominator rule and a replay), or keep zero-fill as a documented exception? The code currently stays zero-filled and is stamped derived.
- **vha_respiratory.** Cumulative counts summed from children are `source`/`FALSE`, but the rule says custom row-sums are derived. Which one?
- **quartz, nwss_wval, sleepcycle.** Which geos and signals are derived, given the findings above?
- **NULL meaning in nickel's zip to county `SUM ... FILTER`.** Assumed missing (`explicit_null="ave"`); confirm with the data owner.
- **Claims.** Does a missing county-day mean zero claims or not reported? This decides whether ave-fill is right for counts.
- **Rollout.** Ship as one release or step by step? The deploy order above only works for one release. Who runs the batched migrations and the replays, and on which environment first?
- **Downstream.** Who owns the Epidata API and notebook changes for the removed column?
