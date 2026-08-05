# Differential privacy for count-proportion signals

Status: **implemented**. Sleepcycle is the reference pipeline; nickel is the
second integration. This doc gives the design overview and the checklist for
adding DP to a new pipeline; the appendix records the design decisions that
make re-noising *possible but never accidental*.

Code map:

- **Core**: `dags/common/pipeline/utils/dp_noise.py` — pure polars/numpy/stdlib
  (no Airflow), unit-testable; the docstrings are the API reference.
- **Tests**: `tests/common/test_dp_noise.py` — invariants (determinism,
  drift-stability, revision reuse) plus **golden vectors** that freeze the
  canonical-key serialization (see appendix C before touching a failing one).
- **Reference pipeline**: `dags/delphi_sleepcycle/utils/sleepcycle_tasks.py`,
  `utils/constants.py` (the `--- differential privacy ---` block), and
  `include/sql/sleepcycle/*.sql`.
- **Notebook**: `docs/short_simulations.py` (marimo) imports the core for
  spread visualization; it is not a second implementation.

## Design overview

**What we protect.** Released signals are binomial proportions (e.g.
`pct_cough_2_plus` = users with 2+ coughs / `user_count`) at daily county
grain, and the data is **revised**: a later `report_time` can change the value
and `n` of an existing `(geo, time)`, introduce never-reported `(geo, time)`
pairs, or introduce new measures. Two hard requirements follow:

1. **Spend the privacy budget once per `(geo, time, measure)`** — one noise
   draw, reused across all revisions (fresh noise per revision could be
   averaged toward the true value).
2. **Be canonical under schema drift** — new geos/times/measures get fresh,
   independent noise without disturbing existing draws and without a stateful
   central counter.

**Mechanism: PRF-keyed quantile reuse.** Back out the numerator *count*
(`k = pct/100 * n`), then add Laplace noise to the count, deriving the
randomness from a keyed hash of the row's identity:

```
u = HMAC-SHA256(secret, "geo|time|measure|ε") -> uint64 -> [0, 1)   # one quantile per key, forever
b = Δ/ε, Δ = 1          # one person shifts a daily (geo, day) count by at most 1
noised_count = k + laplace_quantile(u, b)                           # inverse Laplace CDF at fixed u
```

- Same key → same `u` forever: revisions re-derive identical noise
  (deterministic, stateless, rebuilt bit-identically from
  `(raw, secret, config)` — no stored noise table to lose).
- A new key hashes to its own independent `u`; existing keys never depend on
  which other keys are present.
- `ε` is folded into the key seed on purpose: changing it re-randomizes `u`
  automatically (appendix A).
- Δ=1 is independent of the denominator `n` — that independence is exactly why
  we noise the count, not the proportion.

**Count space until the very end.** The long table holds numerator count rows
plus an un-noised `user_count` denominator row per `(geo, time)`. Everything
after the DP step is linear in counts — geo-aggregation is a crosswalk SUM,
smoothing a windowed mean — so both are *post-processing*: no extra budget, and
aggregation averages the noise down. The single non-linear step (divide to
percent, clip to `[0,100]`) runs last, where it cannot bias an upstream sum:

```
load -> normalize (counts) -> DP noise (county counts) -> geomap (SUM)
     -> smooth (7d mean) -> post-process (percent + CI, clip) -> versioning
```

**Exact CIs by variance propagation.** The DP step stamps each noised row with
`noise_var = 2b²` (count-space Laplace variance; 0 for un-noised passthrough).
Because the pipeline is linear, the variance composes exactly: geomap SUMs it
(independent draws → variances add), smoothing emits `Σ var / m²` over the `m`
present days, and the final Wilson interval folds in `c = noise_var / n²`.
Un-noised measures get the plain Wilson interval automatically. The one
remaining approximation: `n` is treated as exact (see Guarantees).

## Writing a new DP pipeline

Copy the sleepcycle wiring (`dp_noise_sleepcycle_table` and its constants);
nickel shows the same core under a different table shape. The checklist:

1. **Secret**: add a non-secret `DP_SOURCE_KEY_BASE = "<source>"` to the DAG
   constants and call
   `derive_source_secret(f"{DP_SOURCE_KEY_BASE}-{config.key_epoch}")` with the
   resolved config. The effective PRF secret is
   `HMAC(DP_MASTER_SECRET_KEY, "<source>-<epoch>")` — one master secret for all
   sources, domain separation structural (the base is hard-coded per source, so
   two sources cannot share a PRF key even if a config is misconfigured). The
   trailing `key_epoch` is that source's targeted re-release knob, and because it
   lives in the time-varying config it can be scoped to a slice of history
   (appendix A/B).
2. **Config**: add a `DP_CONFIGS` list of
   `DpConfig(valid_from, measure_epsilons, ..., key_epoch)`; the DP task resolves
   the one in effect at the snapshot's `source_time` via `resolve_dp_config`, so
   re-running old snapshots reproduces old noise (appendix B).
3. **Noising**: pivot to a long count table, then
   `noise_long_table(..., measure_epsilons=..., passthrough_measures=...)`.
   Every measure present must be *explicitly* accounted for — noised (in
   `measure_epsilons`) or allowlisted (`passthrough_measures`, e.g. the
   denominator) — anything else raises rather than shipping un-noised.
4. **Only noise genuine counts.** Δ=1 holds only for a numerator one person can
   shift by at most 1 (a count of users). A sum-valued numerator (e.g. an
   unbounded average like `avg_cough`) has sensitivity = the per-user value
   range; the current code does not support it — do not list such a measure.
5. **Account the budget.** Measures computed over the same users compose: the
   per-user-day spend is the SUM of the listed epsilons, not the max. Overlap
   is the default assumption for a new measure; disjointness needs
   justification (see Guarantees).
6. **Freeze slugs with golden vectors.** Measure slugs are part of the
   canonical key: pick a stable slug (not a display name), add golden vectors
   for it in `test_dp_noise.py`, and never rename it in place after release —
   rename downstream of the noising step if a display change is needed.

## Guarantees and assumptions

- **Unit of protection: a `w`-day window per user (`w`-event DP), not a user.**
  Epsilons compose across overlapping measures (sleepcycle's two released
  measures are nested — a ≥10-cough user shifts both counts — so the per-day
  spend is `Σ_m ε_m`) and across days (a user present `D` days spends
  `~D · Σ_m ε_m`). Sleepcycle splits `ε_total` uniformly over the measures and
  over a `w = 7` day window, so any 7 consecutive days spend `ε_total` and a
  longer presence still grows linearly past it — full user-level DP would need
  `w → ∞`. Set the split in `DP_CONFIGS`; the unit follows from it.
- **`n` (`user_count`) is assumed public / low-sensitivity.** It is essentially
  released un-noised (can be rederived from two revisions or from CI). If that
  assumption falls, pin a conservative `n` or noise it separately.
- **The source percentage is assumed full float precision.** Δ=1 requires the
  backed-out `k = pct/100 * n` to recover the true integer count. A provider
  that rounds the pct puts the recovered statistic on a grid of `n·unit/100` —
  one person can jump it by a whole grid step, so effective sensitivity
  exceeds 1. Sanity check: backed-out counts should land ~on integers (also
  noted at the back-out in `normalize_sleepcycle_table.sql`).
- **Revision deltas are released exactly.** Reusing `u` means
  `v_t - v_s = k_t - k_s` (the shared noise cancels). Decision: these deltas
  are not sensitive, and reuse is strictly safer than fresh noise per revision.
  Recorded for the audit trail.
- **The master secret is the entire privacy guarantee.** `DP_MASTER_SECRET_KEY`
  lives in a secret manager / KMS, never logged, never committed; the
  per-source `DP_SOURCE_KEY_BASE` label and `key_epoch` are non-secret. Dev
  never needs the real master.

## Appendix: re-noising — possible, never accidental

Intent: noise every key **once** and never again. Everything here exists so
that the rare, deliberate re-noise is a small config change, while an
accidental one fails loudly.

### A. Release-epoch knobs

Each of these re-randomizes `u`; use the narrowest one that fits.

| Knob | Scope | When |
|---|---|---|
| `DpConfig` new epsilon | one source, forward from `valid_from` | epsilon change (case 2 below) |
| `DpConfig` `key_epoch` bump on a **new-dated** config | one source, forward from `valid_from` | re-noise a slice at the *same* epsilon |
| `DpConfig` `key_epoch` bump on the **earliest** config | one source, all history | targeted re-release / stream compromise (case E.1) |
| `DP_MASTER_SECRET_KEY` rotation | every source, all history | master compromised |

`key_epoch` is composed with `DP_SOURCE_KEY_BASE` into the source key
(`"sleepcycle-1"`) and resolved per `source_time`, so old configs keep old keys:
old snapshots still reproduce their released noise, and only the epoch's own time
slice gets fresh noise. That is the difference from bumping a single module-level
constant, which would silently change *all* history's noise and break
reproducibility of what was already published. To re-noise all history on
purpose (compromise), bump the epoch on the **earliest** config — a forward-dated
bump leaves old released rows on the old, possibly compromised key.

Why epsilon lives **in the key seed** (not just in `b`): releasing the same
count at two scales with the same `u` gives `v1 = k + b1·g(u)` and
`v2 = k + b2·g(u)` — two linear equations, exact recovery of `k`. Folding ε
into the key makes a new epsilon hash to an independent draw with no manual
counter to remember. The token is an **exact reduced rational** `"p/q"`
(`_epsilon_token`), which carries both halves of the guarantee for free:
distinct epsilons get distinct tokens (injective — no 1/3-onto-a-grid collision,
so no same-`u`-two-scales de-noising), and equal epsilons written differently
(`1/2` vs `2/4`, or the float `0.5`) reduce to one token (canonical — else the
same scale would draw twice under independent `u`, the averaging attack). Pass a
non-terminating split like 1/3 as `Fraction(1, 3)`, not the float `1/3` (which
has no short exact decimal); ints and nice float literals coerce losslessly.

`key_version`/`algo` (stamped per output row by `noise_counts_prf`) are
provenance labels only, deliberately NOT in the seed: the events they name
(secret rotation, hash change) re-randomize `u` on their own. `key_epoch` is the
opposite — it is not in the seed *string* either, but it changes the derived
*secret* (the HMAC key), so it re-randomizes `u` directly. That is why `key_epoch`
is a real re-noise knob and `key_version` is not.

### B. Time-varying config and re-noise scope

DP forces pipeline reproducibility, and reproducibility means versioning the
config. The one piece of accepted state is the per-source `DP_CONFIGS` list
(future: a `dp_configs` DB registry keyed by `(source, source_time)`, modeled
on `crosswalk_versions`). Default behavior is reproducibility — a snapshot's
`source_time` selects the config valid then. Editing a config, or adding a
later-dated one, is the deliberate contingency knob.

Re-noise scope is set by the pipeline window (`TIME_WINDOW_DAYS`, the
sleepcycle default for the shared `time_window_days` control param), and it is
a knob rather than a hard bound. The asset step archives the **full** source
table on every pull, so each S3 snapshot carries all of history; the window is
applied downstream in `normalize`, anchored on the snapshot's report date. A
config change therefore re-noises **every** `(geo, time)` inside the window of
subsequent runs — each such row gets a second independent release, spending
`ε_old + ε_new` — and conversely a config-edit re-release reaches exactly as far
back as the window you replay with. Widening `time_window_days` (or setting it
to `-1`) on a `sleepcycle_backfill_asset` run re-emits arbitrarily old
`time_value`s.

Note the asymmetry: this only costs budget for a **changed** config. An
unchanged config re-derives the identical `u` from the same PRF key and the same
canonical key, so re-emitting a row reproduces its already-released noised value
bit-for-bit. Window width is a compute decision; only a config edit is a privacy
decision.

A `key_epoch` bump is resolved by exactly this same `source_time` lookup and is
scoped the same way: it re-randomizes `u` (via the derived secret, not epsilon)
for the `(geo, time)`s a later config epoch covers *and* that the replayed window
carries. Because it is a second independent draw, it spends `ε_old + ε_new` just
like an epsilon change, even though the epsilon is unchanged.

### C. The canonical key is a frozen serialization

The real fragility is not the hash algorithm but the key *string*:
`field1|...|fieldN|measure|ε`, identity fields ascending by column name,
`|`-separated (a charset assert rejects `|` in values; sanitize upstream by
replacing with `_` if it ever appears). Any format drift — separator, date
formatting, FIPS zero-padding, epsilon token — silently re-randomizes every
`u` and reopens the averaging attack with **no error**. The golden-vector
tests are the tripwire: a failing golden vector means either broken
reproducibility of released noise or a knowingly-started release epoch — never
just update the expected values without deciding which.

### D. Schema drift

- **New value columns are free**: pivot long → new `measure` rows → independent
  `u`; existing keys untouched. Never a new key column for a new metric.
- **New key columns (e.g. `age_group`) hard-fail for free**: unhandled, they
  collapse to duplicate `(geo, time)` rows and violate the versioning table's
  uniqueness constraint, forcing a manual decision (aggregate the subgroups
  away, or release them as new measures with their own budget).

### E. Contingency cases

1. **Master secret leaked** — the data is fully compromised for an attacker
   who had it. Rotate the master, re-run history; every source gets fresh
   noise (global epoch, table in A). A suspicion scoped to one stream takes a
   `key_epoch` bump on that source's **earliest** config instead (all history,
   one source) — a forward-dated bump would leave the compromised slice on the
   old key.
2. **Change epsilon** — new-dated `DpConfig` applies it forward; independence
   of old/new draws is automatic (A). The one case needing *old* noise
   regenerated — boundary observations already released and still under
   revision — is exactly what the config-by-`source_time` lookup provides.
3. **Change the canonical-key algorithm** — no known reason to; handled like
   case 2 (new `DpConfig` with a new `algo`).

### F. History

- A pgcrypto SQL twin of the DP step (parity-tested against numpy) was
  prototyped and removed; search the commit log for "sql twin".
- Migration note (one-time): we moved from per-pipeline secret env vars
  (`SLEEPCYCLE_DP_SECRET_KEY`, used directly as the PRF secret) to derived
  `HMAC(master, source_key)`. The derived bytes differ from the old raw key,
  so the switch itself is a release epoch; it must land before public release
  or be treated as a deliberate re-noise of everything published.
