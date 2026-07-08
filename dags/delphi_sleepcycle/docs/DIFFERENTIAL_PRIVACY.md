
# Differential privacy for proportion data — design notes

Status: **implemented** for sleepcycle. The pseudo-random function (PRF) core
lives in `dags/delphi_sleepcycle/utils/dp_noise.py` (pure numpy/polars/stdlib,
no Airflow), with a pgcrypto SQL twin in `dp_noise_sql.py` and bit-for-bit
parity tests in `tests/delphi_sleepcycle/`. `short_simulations.py` (marimo) is
the simulation/visualization notebook and imports the same core rather than
re-defining it.

## Problem

The Sleepcycle measure we plan to release is `pct_cough_2_plus`, which is a
binomial measure: number of users with 2+ coughs in a session, divided by total
users and turned into a percentage. The data is **revised**: the logical key is
`(geo, time, report_time)`, and a later `report_time` can revise both the value
and `n` for an existing `(geo, time)`, or introduce `(geo, time)` pairs that
were never reported before (value drift), or introduce new measures (schema
drift). We want to add privacy noise to this signal.

Two hard requirements:

1. **Spend the privacy budget once per `(geo, time, measure)`.** A single draw
   from the noise distribution, reused across all `report_time` revisions.
2. **Be canonical under schema drift.** New geos/times must get fresh,
   independent noise *without* changing the noise already assigned to existing
   keys, and without a stateful central counter.

## Mechanism: PRF-keyed quantile reuse

We back out the numerator **count** (e.g. `pct_cough_2_plus / 100 * user_count`)
per `(geo, time)` and add Laplacian noise to that count. The pipeline then stays
in count space (the noised value remains a count) and only divides back to a
percent in the **final** post-process, after geo-aggregation and smoothing --
see README.md "Count-space pipeline". 

Derive each key's randomness from a keyed pseudo-random function (a PRF), then
map a fixed quantile through the inverse Laplace CDF at the *current* scale:

```
u(geo, time, measure, release) = HMAC-SHA256(secret_key, "geo|time|measure|release")  -> uint64 -> [0, 1)
b                     = Δ / epsilon                       # Laplace scale on the count
noised_count          = count + laplace_quantile(u, b)    # inverse CDF at fixed u

laplace_quantile(u, b) = -b * sign(u-0.5) * ln(1 - 2|u-0.5|)
```

- `u` is the single randomness source per key — drawn once, reused forever.
- `b = Δ/ε` is the noise scale on the **count**, with Δ=1: a daily count has L1
  sensitivity 1 (one person contributes at most one user-day per (geo, day)),
  **independent of the denominator `n`** — that independence is exactly why we
  noise the count.
- The noised value **stays a count**: we do *not* divide or clip here. Dividing
  back to a percent (`100 * num / denom`) and clipping to `[0,100]` — which also
  enforces non-negativity — is the single non-linear **final** post-process step,
  run after geo-aggregation and smoothing so it can't bias an upstream sum. Both
  are post-processing and don't affect the privacy guarantee.

### Why this satisfies the requirements

- One draw, budget spent once - `u` is the only randomness; every `report_time`
  is a deterministic function of the same `u`. Revisions cost no extra budget.
- Revision-stable - same `(geo, time, measure)` → same `u` forever. Reusing the
  draw blocks the averaging attack (independent-per-revision noise could be
  averaged toward zero).
- Canonical under schema drift - a new key hashes to its own independent `u`.
  Existing keys never depend on the set of keys present → untouched. Stateless,
  order-independent, reconstructible from `(raw data, secret_key)` alone.

## Implementation

`dags/delphi_sleepcycle/utils/dp_noise.py`:

- `canonical_key(geo, time, measure, release)` — builds `"geo|time|measure|release"`, **asserting**
  no field contains the `|` separator (injectivity guard).
- `prf_uniform(secret_key, keys)` — HMAC-SHA256 → uniform `[0,1)`. The only
  non-vectorized step (one hash per key, not per draw).
- `laplace_quantile(u, b)` — vectorized inverse Laplace CDF.
- `noise_counts_prf(df, *, secret_key, measure, value_col="value", ...)` —
  vectorized; `value_col` already holds the numerator **count**, and this
  **overwrites it** with the noised count (no divide, no clip) and adds `u`,
  `scale` (the count spread `Δ/ε`), and the `key_version`/`algo`/`canon_version`/
  `release_num` stamp columns. A noised count may be negative; non-negativity / `[0,100]`
  truncation is the job of the final post-process, not this function.
- `noise_long_table(df, *, measure_epsilons, ...)` — applies the above per measure
  over a long table; measures absent from `measure_epsilons` pass through untouched
  (this is how the `user_count` denominator measure rides through unperturbed).
- `get_secret_key()` — reads `SLEEPCYCLE_DP_SECRET_KEY`; production must source it
  from a secret manager (the env var is a local-dev sketch).

`dp_noise_sql.py` is the pgcrypto twin (see "SQL twin" below).
`short_simulations.py` imports `prf_uniform`/`laplace_quantile`/
`noise_counts_prf` from the util, so notebook and pipeline can't drift; its
`generate_data_over_props_vectorized` (position-seeded RNG, `draws=1000`) is a
spread-visualization artifact only — production needs **one** content-keyed draw
per `(geo, time, measure)`.

Invariants are tested in `tests/delphi_sleepcycle/test_dp_noise.py`
(determinism, schema-drift stability, revision reuse, measure independence,
separator rejection) and demoed in the notebook's "invariant demo" cell.

## Where it runs

Pure deterministic transform: `output = f(raw, secret_key)`. In the sleepcycle
pipeline (`dags/delphi_sleepcycle/sleepcycle_pipeline.py`) the order is (count
space throughout until the final divide — see README.md "Count-space pipeline"):

```
load raw -> normalize (counts) -> DP noise (county counts) -> geomap (->state, SUM)
         -> smooth (counts) -> post-process (counts -> percent, clip [0,100]) -> versioning
```

The DP step is the `dp_noise_sleepcycle_table` **Python task**: it reads the
normalized long count table, noises the county-level numerator counts, and writes
a `*_noised_*` count table that geomapping consumes. County→state aggregation
(a SUM of the already-noised counts) is **post-processing** — no extra budget, and
it averages the noise down (utility win). The `*_noised_*` table is a
materialization, not a source of truth; a lost table rebuilds bit-identically
from `(normalized rows, secret_key)`.

The Python task and the SQL twin are interchangeable; the SQL path would let the
whole step run in-database (no postgres→polars→postgres round trip) but is **not
yet wired into the DAG**.

## SQL twin (pgcrypto)

`dp_noise_sql.py::noise_counts_prf_sql(from_table, *, measure, secret_key,
...)` returns a parameterized `(sql, params)` pair (secret_key stays a bind
param, never inlined). `test_dp_noise_sql_parity.py` asserts the numpy and SQL
results are **bit-for-bit equal** against a live Postgres (data-postgres at
`127.0.0.1:5433` has pgcrypto; the test runs `CREATE EXTENSION IF NOT EXISTS
pgcrypto` and skips if no DB).

Three contract points keep them byte-identical:

1. **Canonical key bytes.** `hmac(convert_to(geo||'|'||time||'|'||measure,
   'UTF8'), secret_key, 'sha256')` — feed the key string as UTF-8 **bytea** with a
   **bytea** secret (not text). `::text` on a date column yields `YYYY-MM-DD`,
   matching polars `Date`→`Utf8`.
2. **The uint64→[0,1) fold.** Sum the top 8 HMAC bytes as an **exact numeric
   integer**, cast `::double precision` (rounds to 53 bits exactly like numpy's
   `uint64`→`float64`), **then** divide by `2^64` (exact, a power of two). Casting
   *after* the division, or dividing in `numeric`, breaks the bit-match.
3. **The quantile.** `ln(1 - 2*abs(u-0.5))` equals numpy `log1p(-2|u-0.5|)`; clip
   `u` to `[1e-12, 1-1e-12]`; mirror the Python op order for `scale`.

pgcrypto is a **contrib extension**, present in the data-postgres image and
supported on RDS/Aurora (trusted since PG13, no parameter-group change / reboot —
the same `CREATE EXTENSION` runs from local Docker to RDS). It is **not yet
provisioned by a migration**: `include/sql/migrations/` does not exist. Add the
`CREATE EXTENSION IF NOT EXISTS pgcrypto;` there before wiring the SQL path into
the DAG.

## Q&A / decisions

### Future-proofing the hash + adding keys/streams

Expect to add keys/streams over time; handle it with versioning, not a redesign.

1. **Persist `key_version`/`algo` per output row** (done — stamped by
  `noise_counts_prf`). Rotation or a hash-algorithm change doesn't break
  reproducibility of old rows; treat a rotation as a new release epoch.
2. **Derive sub-keys from one master via HMAC** (HKDF-style): a second independent
  stream is `subkey = HMAC(master_key, "purpose-label")`, then key the PRF with
  `subkey`. One master secret spawns arbitrarily many reproducible streams.
3. **New dimensions are free.** `measure` is in the hash input, so new
  measures/geo_types get independent `u` automatically.
4. **The real fragility is the canonical-key *serialization*, not the algorithm.**
  Format drift (separator, date format, FIPS padding) silently re-randomizes
  every `u` and reopens the averaging attack with no error. Defenses, all in
  place: version the spec (`canon_version`); injective key string (the `|`
  charset assert in `canonical_key`); golden vectors against both
  implementations (`test_dp_noise_sql_parity.py`). Watch `time_value::text`
  formatting and zero-padded FIPS as drift points.
5. **`secret_key` is the entire privacy guarantee.** Secret manager / KMS, never
  logged, never committed. See feedback: never read secrets files.
6. **Budget allocation across geos/measures**: if we ever *also* release
  directly-noised aggregates at a coarser geo, or protect a person across a
  multi-day window, ε must be split across those releases (the code once carried
  `days_in_window`/`n_geos` divisors for this; removed as unused — reintroduce
  deliberately if the release shape changes). County→state aggregation of
  already-noised values is post-processing (no extra budget).
7. **`RELEASE_NUM` is the release-epoch counter**, folded into the canonical key
  (`geo|time|measure|release`). It exists because changing a measure's epsilon
  is a real event that must not reuse `u`: the two releases `v1 = k + b1*g(u)`
  and `v2 = k + b2*g(u)` are two linear equations in the two unknowns `k` and
  `g(u)`, so an attacker who sees both solves for the exact true count. Bumping
  `RELEASE_NUM` re-randomizes every `u` at once, so any epsilon change requires
  a bump — this is the default, deliberate knob for re-releasing (key rotation
  is the heavier alternative, useful when the secret itself is suspect).
- Schema: long-format from day one: Key on `(geo, time, measure)` from the
  start. A new source column → pivot long → new `measure` value → **new rows,
  never a new key column**; existing `u` are untouched. A `measure` slug is
  **frozen on release** (part of the canonical key) — use a stable slug, never the
  display name, and freeze new slugs via golden vectors.
- We're fine with releasing revision deltas: Reusing `u` across revisions lets
  an attacker compute `v_t - v_s` exactly (the shared noise cancels). We've
  decided these revision deltas are not sensitive, and reuse is strictly safer
  than fresh-noise-per- revision (which would let an attacker average releases
  to shrink the noise). Recorded for the audit trail.

### Assuming `n` is low sensitivity

`n` (`user_count`) is public / low-sensitivity; otherwise pin a conservative `n` or
noise it separately. It sets the scale `b`.
