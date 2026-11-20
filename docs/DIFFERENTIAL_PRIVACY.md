# Differential privacy for count-proportion signals

Status: **implemented**. Sleepcycle is the reference pipeline; nickel is the
second integration. This doc gives the design overview and the checklist for
adding DP to a new pipeline; the appendix records the design decisions that
make re-noising *possible but never accidental*.

Code map:

- **Core**: `dags/common/pipeline/utils/dp_noise.py`: config/epsilon/secret
  primitives (pure stdlib) plus the noise itself as parameterized pgcrypto SQL
  (appendix F); the docstrings are the API reference.
- **Tests**: `tests/common/test_dp_noise.py`: primitive invariants plus
  **golden vectors** against a live Postgres that freeze the canonical-key
  serialization and the noise end to end (see appendix C before touching a
  failing one).
- **Reference pipeline**: `dags/delphi_sleepcycle/utils/sleepcycle_tasks.py`,
  `dags/delphi_sleepcycle/utils/constants.py` (the `--- differential privacy ---`
  block), and `include/sql/sleepcycle/*.sql`; sleepcycle's own budget ledger
  lives in `dags/delphi_sleepcycle/docs/README.md`.
- **Notebook**: `dags/delphi_sleepcycle/docs/short_simulations.py` (marimo)
  keeps a numpy reference implementation of the mechanism for spread
  visualization (epsilon token and scale still imported from the core).

## Design overview

**What we protect.** Released signals are binomial proportions (e.g.
`pct_cough_2_plus` = users with 2+ coughs / `user_count`) at daily county
grain, and the data is **revised**: a later `report_time` can change the value
and `n` of an existing `(geo, time)`, introduce never-reported `(geo, time)`
pairs, or introduce new measures. Two hard requirements follow:

1. **Spend the privacy budget once per `(geo, time, measure)`**: one noise
   draw, reused across all revisions (fresh noise per revision could be
   averaged toward the true value).
2. **Be canonical under schema drift**: new geos/times/measures get fresh,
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
  `(raw, secret, config)`, no stored noise table to lose).
- A new key hashes to its own independent `u`; existing keys never depend on
  which other keys are present.
- `ε` is folded into the key seed on purpose: changing it re-randomizes `u`
  automatically (appendix A).
- Δ=1 is independent of the denominator `n`. That independence is exactly why
  we noise the count, not the proportion.

**Count space until the very end.** Everything after the DP step is linear in
counts: geo-aggregation is a crosswalk SUM, smoothing a windowed sum. So both
are *post-processing*: no extra budget, and aggregation averages the noise down.
The single non-linear step (divide to percent, clip to `[0,100]`) runs last,
where it cannot bias an upstream sum. The full pipeline-shape rationale lives in
the reference pipeline's README (`dags/delphi_sleepcycle/docs/README.md`
"Count-space pipeline").

**Exact CIs by variance propagation.** The DP step emits each noised measure's
count-space Laplace variance `2b²` as a *plain measure row*,
`<measure>_noise_var`, on the same (time, geo) keys as the numerator itself.
Nothing downstream knows it is a variance: geomap sums it grouped by measure
(independent draws → variances add) and the smoother sums it like any other
series. That is sound precisely because every step between the DP node and the
consumer is linear: the contract is "a `_noise_var` measure is valid while it
rides the same rows as its numerator and only linear ops touch it". The
post-process closes the chain: the SUM-smoothed `Σ var` is already the
variance of the smoothed (summed) numerator, so both the raw and smoothed paths
use the measure as-is and fold `c = noise_var / n²` into Wilson. Un-noised
measures emit no variance row at all; the LEFT JOIN coalesces to 0 and they get
the plain Wilson interval. The `_noise_var` measures never reach publication,
because post-process inserts an explicit signal list. The one remaining approximation: 
`n` is treated as exact (see Guarantees).

When raw daily obs can't be assumed to be independent (e.g. `sleepcycle` is long-term digital surveillance over a fairly stable population, which means that the same people are included in every single day's aggregate estimate), we have to use two different sample size values in the CI calculation.
`c = noise_var / n_total²` where `n_total = Σ n_daily`, but all other sample sizes should use `n_effective`.
A conservative `n_effective` is just the average daily sample size, `avg(n_daily)`.
This assumes that the population included every day is exactly the same and their contributions to each day are totally dependent.
If we have more information about the correlation of an individual's contributions or about how fast the covered population changes, we may be able to make a less conservative estimate of `n_effective`.

## Writing a new DP pipeline

Copy the sleepcycle wiring (`dp_noise_sleepcycle_table` and its constants);
nickel shows the same core under a different table shape. The checklist:

1. **Secret**: add a non-secret `DP_SOURCE_KEY_BASE = "<source>"` to the DAG
   constants and call
   `derive_source_secret(f"{DP_SOURCE_KEY_BASE}-{config.key_epoch}")` with the
   resolved config. The effective PRF secret is
   `HMAC(DP_MASTER_SECRET_KEY, "<source>-<epoch>")`: one master secret for all
   sources, domain separation structural (the base is fixed per source, in code
   or in that source's deployment environment, so two sources cannot share a
   PRF key even if a config is misconfigured). The
   trailing `key_epoch` is that source's targeted re-release knob, and because it
   lives in the time-varying config it can be scoped to a slice of history
   (appendix A/B).
2. **Config**: add a `DP_CONFIGS` list of
   `DpConfig(valid_from, measure_epsilons, ..., key_epoch)`; the DP task resolves
   the one in effect at the snapshot's `source_time` via `resolve_dp_config`, so
   re-running old snapshots reproduces old noise (appendix B).
3. **Noising**: pivot to a long count table, run `raise_on_invalid_measures`,
   then execute `noise_long_table(..., measure_epsilons=...,
   passthrough_measures=...)` in-database. Every measure present must be
   *explicitly* accounted for: noised (in `measure_epsilons`) or allowlisted
   (`passthrough_measures`, e.g. the denominator). Anything else raises
   rather than shipping un-noised.
4. **Only noise genuine counts.** Δ=1 holds only for a numerator one person can
   shift by at most 1 (a count of users). A sum-valued numerator (e.g. an
   unbounded average like `avg_cough`) has sensitivity = the per-user value
   range; the current code does not support it. Do not list such a measure.
5. **Account the budget.** Measures computed over the same users compose: the
   per-user-day spend is the SUM of the listed epsilons, not the max. Overlap
   is the default assumption for a new measure; disjointness needs
   justification (see Guarantees).
6. **Freeze slugs with golden vectors.** Measure slugs are part of the
   canonical key: pick a stable slug (not a display name), add golden vectors
   for it in `test_dp_noise.py`, and never rename it in place after release.
   Rename downstream of the noising step if a display change is needed.

## Guarantees and assumptions

- **Unit of protection: a `w`-day window per user (`w`-event DP), not a user.**
  Epsilons compose across overlapping measures (sleepcycle's two released
  measures are nested: a ≥10-cough user shifts both counts, so the per-day
  spend is `Σ_m ε_m`) and across days. A user present `D` days spends a privacy
  budget of `~D · Σ_m ε_m`. Sleepcycle currently runs with `w = 1` (no window),
  splitting `ε_total = 1` uniformly over its two measures (½ each); raising `w`
  spreads the same `ε_total` over a `w`-day window instead. Full user-level DP
  would need `w → ∞`. Set the split in `DP_CONFIGS`.
- **`n` (`user_count`) is assumed public / low-sensitivity.** It is essentially
  released un-noised (can be rederived from two revisions or from CI). If that
  assumption falls, pin a conservative `n` or noise it separately (requires re-deriving the CI formula).
  It falls for nickel, whose `n` is vendor volume, so nickel publishes no CI
  (`dags/delphi_nickel/docs/README.md` § No confidence intervals).
- **The source percentage is assumed full float precision.** Δ=1 requires the
  backed-out `k = pct/100 * n` to recover the true integer count. A provider
  that rounds the pct puts the recovered statistic on a grid of `n·unit/100`:
  one person can jump it by a whole grid step, so effective sensitivity
  exceeds 1. Sanity check: backed-out counts should land ~on integers (also
  noted at the back-out in `normalize_sleepcycle_table.sql`).
- **Revision deltas are released exactly.** Reusing `u` means
  `v_t - v_s = k_t - k_s` (the shared noise cancels). Decision: these deltas
  are not sensitive, and reuse is strictly safer than fresh noise per revision.
  Recorded for the audit trail.
- **The master secret is the entire privacy guarantee.** `DP_MASTER_SECRET_KEY`
  lives in a secret manager / KMS, never logged, never committed; the
  per-source `DP_SOURCE_KEY_BASE` label (nickel reads its label from the
  `NICKEL_DP_SOURCE_KEY_BASE` environment variable) and `key_epoch` are
  non-secret. Dev never needs the real master.

## Appendix: re-noising is possible but never accidental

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
purpose (compromise), bump the epoch on the **earliest** config. A forward-dated
bump leaves old released rows on the old, possibly compromised key.

Why epsilon lives **in the key seed** (not just in `b`): releasing the same
count at two scales with the same `u` gives `v1 = k + b1·g(u)` and
`v2 = k + b2·g(u)`: two linear equations, exact recovery of `k`. Folding ε
into the key makes a new epsilon hash to an independent draw with no manual
counter to remember. The token is an **exact reduced rational** `"p/q"`
(`_epsilon_token`), which carries both halves of the guarantee for free:
distinct epsilons get distinct tokens (injective, no 1/3-onto-a-grid collision,
so no same-`u`-two-scales de-noising), and equal epsilons written differently
(`1/2` vs `2/4`, or the float `0.5`) reduce to one token (canonical, else the
same scale would draw twice under independent `u`, the averaging attack). Pass a
non-terminating split like 1/3 as `Fraction(1, 3)`, not the float `1/3` (which
has no short exact decimal); ints and nice float literals coerce losslessly.

`key_version`/`algo` (stamped per output row by `noise_counts_prf`) are
provenance labels only, deliberately NOT in the seed: the events they name
(secret rotation, hash change) re-randomize `u` on their own. `key_epoch` is the
opposite. It is not in the seed *string* either, but it changes the derived
*secret* (the HMAC key), so it re-randomizes `u` directly. That is why `key_epoch`
is a real re-noise knob and `key_version` is not.

### B. Time-varying config and re-noise scope

DP forces pipeline reproducibility, and reproducibility means versioning the
config. The one piece of accepted state is the per-source `DP_CONFIGS` list
(future: a `dp_configs` DB registry keyed by `(source, source_time)`, modeled
on `crosswalk_versions`). Default behavior is reproducibility: a snapshot's
`source_time` selects the config valid then. Editing a config, or adding a
later-dated one, is the deliberate contingency knob.

Re-noise scope is set by the pipeline window (`TIME_WINDOW_DAYS`, the
sleepcycle default for the shared `time_window_days` control param), and it is
a knob rather than a hard bound. The asset step archives the **full** source
table on every pull, so each S3 snapshot carries all of history; the window is
applied downstream in `normalize`, anchored on the snapshot's report date. A
config change therefore re-noises **every** `(geo, time)` inside the window of
subsequent runs. Each such row gets a second independent release, spending
`ε_old + ε_new`. A config-edit re-release reaches exactly as far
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
replacing with `_` if it ever appears). Any format drift, whether separator,
date formatting, FIPS zero-padding, or epsilon token, silently re-randomizes
every `u` and reopens the averaging attack with **no error**. The
golden-vector tests are the tripwire: a failing golden vector means either
broken reproducibility of released noise or a knowingly-started release epoch.
Never just update the expected values without deciding which.

### D. Schema drift

- **New value columns are free**: pivot long → new `measure` rows → independent
  `u`; existing keys untouched. Never a new key column for a new metric.
- **New key columns (e.g. `age_group`) hard-fail for free**: unhandled, they
  collapse to duplicate `(geo, time)` rows and violate the versioning table's
  uniqueness constraint, forcing a manual decision (aggregate the subgroups
  away, or release them as new measures with their own budget).

### E. Contingency cases

1. **Master secret leaked**: the data is fully compromised for an attacker
   who had it. Rotate the master, re-run history; every source gets fresh
   noise (global epoch, table in A). A suspicion scoped to one stream takes a
   `key_epoch` bump on that source's **earliest** config instead (all history,
   one source). A forward-dated bump would leave the compromised slice on the
   old key.
2. **Change epsilon**: new-dated `DpConfig` applies it forward; independence
   of old/new draws is automatic (A). Only boundary observations that were
   already released and are still under revision need *old* noise
   regenerated, and the config-by-`source_time` lookup handles exactly that
   case.
3. **Change the canonical-key algorithm**: no known reason to; handled like
   case 2 (new `DpConfig` with a new `algo`).

### F. The pgcrypto SQL implementation

The DP step runs in-database as parameterized pgcrypto SQL
(`dags/common/pipeline/utils/dp_noise.py`). The wire format is frozen by
golden vectors in `tests/common/test_dp_noise.py`, generated from an
independent hand implementation of the spec (stdlib hashlib/hmac + math). The
contract points behind those vectors:

- **Canonical key**: identity fields ascending by column name, then measure,
  then the exact-rational epsilon token, joined by `|`. The epsilon token and
  the Laplace scale are computed by the Python functions and passed as bind
  parameters, so they have one source of truth. `::text` on a `date` column
  yields `YYYY-MM-DD` (ISO DateStyle), the frozen date form. A normalized
  table whose `time_value` is not a plain `date` would silently re-key
  everything.
- **Quantile fold**: `u = (k + ½) / 2^48`, where `k` is the first 6 HMAC bytes
  as a big-endian integer. Every step is exact in float64 (a 48-bit integer
  needs no rounding, +½ and /2^48 are exact), so `u` is reproducible
  bit-for-bit in any language with no rounding footnotes. The half offset puts
  `u` on a symmetric grid that can never touch 0 or 1 (min 2^-49, max
  1 − 2^-49), so the quantile transform below needs no clipping; the grid
  spacing 2^-48 (≈3.6e-15 of quantile resolution) and the implied tail cap
  (|noise| ≤ ~33·b, truncating ~2^-48 of tail mass) are both immaterial for a
  noise quantile.
- **Noise term**: `-b · sign(u−½) · ln(1 − 2|u−½|)`, total on the grid above
  (the log argument is an exact integer/2^48, never zero). Because that
  argument is exact, Postgres `ln` and the reference's `log1p` round the same
  real number. Any difference is ~1 ulp of libm disagreement. This is why the
  golden noised *values* carry a 1e-12 absolute slack while
  `u`/`scale`/`noise_var` are asserted bit-for-bit (0 deviation observed at
  freeze time).

Requires `CREATE EXTENSION pgcrypto` on the pipeline database (migration
`2026-08-10_enable_pgcrypto.sql`).

A runnable Python implementation of the same mechanism lives in the prototype
notebook `dags/delphi_sleepcycle/docs/short_simulations.py`, for the
simulations and demos there.
