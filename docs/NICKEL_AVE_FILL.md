# Nickel: moving to ave-fill, and what DP noise complicates

Nickel is the one source still zero-filled. Every other source geomaps with `ave` only (see [`DERIVED.md`](DERIVED.md)). This document records why nickel was held back and what the switch needs. The code change is not made yet.

## Where the geomaps sit

Order: zip→county geomap, then DP noise on county counts, then county→other-geos geomap, then 7-day sums, then percent ([nickel README](../dags/delphi_nickel/docs/README.md)). All 15 `NOISED_SIGNALS` are noised; `UNNOISED_MEASURES` is empty today. So:

- **zip→county** has `value` and `denom` columns and no noise (wide call, `SIGNAL_ENCOUNTERTYPE_COLUMNS`).
- **county→other geos** has `value`, `denom` and `noise_var`, after noise.

Multi-column ave-fill (`ds/geomap-multicol-ave`) covers the first call. The second is where DP gets in the way.

## Decisions already made

- **Policy is `ave` everywhere.** The README's argument for fill-zero (coverage too poor, keeps numerator and denominator consistent) is superseded by the blanket rule in `DERIVED.md`.
- **NULL meaning is unknown, so it is treated as missing.** The zip→county NULLs come from `SUM ... FILTER (WHERE encountertype=...)`. We cannot tell from the code whether NULL means "no encounters" or "not reported", so the default `explicit_null="ave"` applies. If a column turns out to mean zero, set `explicit_null="zero"` for it.

## Problems to solve

### 1. `noise_var` needs `k²`, and the SQL gives `k`

Count-like ave-fill multiplies each count by `k = target_pop / present_pop`. The county→other-geos weights are 1 (nested geos), so the aggregated noise is `k` times a sum of independent draws and its variance is `k²` times the summed variance. The SQL scales `noise_var` by `k`, so the CI would be too narrow wherever children are missing. Today's zero-fill has `k = 1`, which is why the README says `noise_var` "adds exactly".

Options:

- **`variance_cols` option on `run_geomap`** (recommended). A listed column is aggregated as `SUM(var / source_pop² * crosswalk.pop²) / present_pop² * target_pop²`. About 10 lines in the count-like fill-ave SQL, one multi-column call, no loop.
- **Loop over signals and rescale `noise_var` outside the geomap.** Does not fix the scaling by itself (each call still applies `k`), needs a separate step to get `k`, and costs about 15 passes over the county table.

Either needs a test with a hand-computed variance.

### 2. Value and denominator can be imputed over different sets of counties

With per-column denominators, a county whose `value` is NULL but whose `denom` is present is imputed in `value` and counted in `denom`. The percent `value/denom` then mixes two different `k` factors. This is the reason the old README wanted numerator and denominator on one path. Fix: for a numerator and its paired denominator, use one presence rule (a county is present only if both are), or treat the numerator NULL as zero when the denominator is present. This is a per-source choice that the multicol SQL does not make for us.

### 3. The window gate meets imputation

The old county zero-fill ("no zip in this county reported that day") made every county-day present, and `min_required` on the 7-day window gated incomplete series later. With `ave`, a county-day with no reports is missing instead of zero, so the window sees fewer present days. Check that `calculate_7d_sums` and the `min_required` thresholds still mean what they did, and that imputed state totals are not published for windows the old code would have dropped.

### 4. DP accounting

Noise is drawn once per county on the daily numerator. Ave scaling is post-processing, so it spends no extra budget, but the factor `k` depends on which geos had rows, which is not noised. Confirm that revealing `k` (through the scale of published values) is acceptable under the mechanism in [`DIFFERENTIAL_PRIVACY.md`](DIFFERENTIAL_PRIVACY.md). The ε values in `DP_CONFIGS` are still placeholders, so the output is not releasable regardless.

### 5. Performance

County→other geos is the heaviest geomap in the DAG. One multi-column call keeps it a single scan; a per-signal loop multiplies it by the signal count. If we ship the loop first, mark it as a TODO and move to `variance_cols`.

### 6. Replay

All nickel history was zero-filled (the `fill_method` label is gone; see docs/DERIVED.md). The switch needs a migration (migration `2026-11-17_nrevss_smoothed_derived`) that deletes it and a full replay, followed by `refresh_metadata_tables`. Run it in batches; the tables are large.

## Order of work

1. `variance_cols` (or the loop) with a test for problem 1.
2. Pick the numerator/denominator rule for problem 2.
3. Nickel switch: drop `fill_type="zero"` and the `COALESCE(...,0)`, label every geo `ave`/TRUE, add migration `2026-11-17_nrevss_smoothed_derived`, update the README.
4. Re-check problems 3 and 4 against a replayed sample before applying anywhere real.
