# `delphi_derived`: marking Delphi-computed values

`delphi_derived` is a boolean metadata column on every long table. It is `TRUE`
when the value was computed by Delphi from other rows, and `FALSE` when it is
exactly what the source reported. It is not part of any primary key. It replaced
`fill_method`, which no longer exists (see "Migration" below).

## What counts as derived

| Operation | `delphi_derived` | Notes |
|---|---|---|
| Geo aggregation (crosswalk geomapping) | `TRUE` | Always imputes missing children with the local average (`ave`). We no longer zero-fill: imputing from local information beats assuming 0. |
| Geo the source reports directly | `FALSE` | Extracted as-is. Each source lists these in its constants (`EXTRACT_ONLY_GEOS` in most DAGs). |
| Time smoothing (moving averages) | `TRUE` | Applies to every output of `smooth_long_table.sql`, whether or not the geo was itself derived. |
| Time aggregation of counts (e.g. weekly sums of daily counts) | `TRUE` | Same rule as smoothing. |
| Custom row-sums (summing children into a parent, reconstructing a geo as `a + b - c`) | `TRUE` | Handled per source. Each source documents its own sums in the table below. |
| Single-row conversions (e.g. counts to percent) | Per-source call | Record the decision in the table below. |

Rule of thumb: if two or more source rows, or several time periods, went into
one output value, it is derived. A value derived from both geomapping and
smoothing is still just `TRUE`.

Because every geo has exactly one method (as reported if the source reports it,
otherwise `ave`), the old `fill_method` label was a function of `(signal, geo_type)`
and is not needed as a key. Nickel is the exception: its geomapping still
zero-fills (see `NICKEL_AVE_FILL.md`), but it no longer carries a label for that.

## Shared helpers

`dags/common/pipeline/utils/derived.py`:

- `is_derived_geo(geo_res, source_geos)` is the geo-level rule above.
- `sql_bool(value)` renders the flag as a SQL literal for an `INSERT ... SELECT`.

There is no SQL macro. The flag is a constant per statement (one geo, one
operation), so the SQL files take it as a plain `{{ params.delphi_derived }}`
literal rendered by `sql_bool`. SQL that stamps several operations at once
(e.g. a smoothing step) hardcodes `TRUE` and says why in a comment.

## Migration

Done one source at a time, as a stack of bookmarks:

1. Shared helpers and this document.
2. Additive schema change: add `delphi_derived`, backfill from `fill_method`
   (`source` → `FALSE`, anything else → `TRUE`), dual-write both columns.
3. Switch geomapping to `ave` only, one bookmark per source. This changes
   published values (zero-filled rows disappear), so each one needs a backfill
   or replay. It is the main thing to check in review.
4. Mark smoothed and time-aggregated outputs as derived, one bookmark per source
   where needed.
5. Drop `fill_method` from keys, metadata keys, SQL and tests, plus the
   peripheral cleanup. Done in code; migration `2026-11-17_drop_fill_method` drops the column, the primary
   keys and the metadata keys. Ingests must be paused around it (see its header),
   and the `refresh_metadata_tables` DAG runs afterwards.

## Per-source decisions

Review of each source's migration should check its row here. A source is not
done until its row is filled in.

| Source | Source-grain geos (`FALSE`) | Custom row-sums / reconstructions | Smoothing / time aggregation | Status |
|---|---|---|---|---|
| nssp | nation, county, hsa_nci, state (`SOURCE_GEOS`; state still passes through the geomapper but nothing is imputed) | none | smoothed signals (`smoothed_pct_ed_visits_*`) come from the source, not from us, so no smoothing change | geomapping done (`ave` only; migration `2026-11-17_nssp_drop_zero_fill` deletes `zero` history); `fill_method` dropped (step 5) |
| nhsn | state, nation, hhs (`SOURCE_GEOS`; census_region and census_division are geomapped from state) | none | none; `_chg_pct_` signals are not geomapped | geomapping done (`ave` only; migration `2026-11-17_nhsn_drop_zero_fill` deletes `zero` history, replay needed for census geos); `fill_method` dropped (step 5) |
| nrevss | nation, hhs, state (`SOURCE_GEOS`) | none (census pct_positive_est is recomputed from summed est counts, as before) | `positive_tests_3wav` (our 3-week average) and the weekly `tests_est`/`pct_positive_est` are derived (`DERIVED_SIGNALS`); the source's own `*_3wav`/`5wav` columns stay as reported | smoothing done (migration `2026-11-17_nrevss_smoothed_derived` fixes history); geomapping done (`ave` only; migration `2026-11-17_nrevss_drop_zero_fill` deletes `zero` history); `fill_method` dropped (step 5) |
| nndss | state (`SOURCE_GEOS`; passes through the geomapper, nothing imputed) | none | none (nation aggregation still a TODO) | geomapping done (`ave` only; migration `2026-11-17_nndss_drop_zero_fill` deletes `zero` history, replay needed for hhs and census geos); `fill_method` dropped (step 5) |
| claims | county, hrr (`SOURCE_GEOS`) | none | 7-day sum of counts, so all geomapped geos are derived; county and hrr are also summed over 7 days, so every claims row is derived (migration `2026-11-17_claims_smoothed_derived` fixes history) | smoothing done; geomapping done (`ave` only, counts too; migration `2026-11-17_claims_drop_zero_fill` deletes `zero` history, full replay needed); `fill_method` dropped (step 5) |
| nickel | none published (source reports zip; every published geo is geomapped, so `ave`/TRUE) | none | 7-day sums of noised counts, then percent: derived (every row already `TRUE`, so no migration) | not converted: geomapping still zero-fills, but the `fill_method` label is gone and every row stays `TRUE`. Multi-column ave-fill exists; the DP problems (`noise_var` needs `k²`, numerator/denominator consistency, window gate) and the plan are in [`NICKEL_AVE_FILL.md`](NICKEL_AVE_FILL.md). NULLs are treated as missing (`explicit_null="ave"`). All history is `zero`, so the switch needs a full replay; `fill_method` dropped (step 5) |
| pophive | nation, state (`SOURCE_GEOS`; state passes through the geomapper but nothing is imputed) | none | none (counts and pcts come from the source) | geomapping done (`ave` only; migration `2026-11-17_pophive_drop_zero_fill` deletes `zero` history); `fill_method` dropped (step 5) |
| quartz | all geos (`source`, FALSE for the raw signals) | none | `*_smoothed_pct_positive` pools 7 days of counts, so it is derived; raw signals are not (migration `2026-11-17_quartz_smoothed_derived` fixes history) | smoothing done; `fill_method` dropped (step 5) |
| sleepcycle | none published as source (only 7-day signals are published) | none | every published signal is a 7-day sum, so all rows are derived (migration `2026-11-17_sleepcycle_smoothed_derived` fixes history) | smoothing done; `fill_method` dropped (step 5) |
| vha_respiratory | cases: vha_catchment; vaccinations: state | cumulative counts for geomapped geos are the rounded sum of children, published only if all children reported, currently labelled `source`/FALSE (per-source decision pending) | cases rates (`*_per_100k_7dav`) are derived: the rate input is smoothed in `rate_and_ci.sql` (migration `2026-11-17_vha_respiratory_smoothed_derived` fixes history); vaccinations use the cumulative as-is | no zero-fill ever; already `source`/`ave` only, no migration needed; `fill_method` dropped (step 5) |
| fluview | _tbd_ | NY reconstructed as `nyc + ny_minus_nyc` | _tbd_ | not started; `fill_method` dropped (step 5) |
| flusurv, rvdss, nwss, nchs_mortality | all (source only) | none | _tbd_ | not started; `fill_method` dropped (step 5) |
