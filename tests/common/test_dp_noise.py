"""Tests for the PRF-keyed DP noise core.

These pin the two invariants from dags/delphi_sleepcycle/docs/DIFFERENTIAL_PRIVACY.md that make PRF-keyed noise safe to
release (schema-drift stability, revision reuse), plus the canonical-key
injectivity guard. The pipeline runs in count space, so `value` is a numerator
count and the noise is added to it directly. Pure functions -- no Airflow, no
postgres.
"""

from fractions import Fraction

import numpy as np
import polars as pl
import pytest

from dags.common.pipeline.utils.dp_noise import (
    DpConfig,
    _epsilon_token,
    canonical_key,
    count_noise_scale,
    derive_source_secret,
    noise_counts_prf,
    noise_long_table,
    prf_uniform,
    resolve_dp_config,
)

_KEY = b"demo-not-a-real-secret"
_KW = dict(secret_key=_KEY, measure="pct_cough_2_plus", epsilon=4.0)


def _base() -> pl.DataFrame:
    # value is the numerator count (e.g. # users with >=2 coughs), not a proportion.
    return pl.DataFrame(
        {
            "geo_value": ["06001", "06003", "36061"],
            "time_value": ["2025-07-01"] * 3,
            "value": [34.0, 1.5, 2500.0],
        }
    )


def test_deterministic_same_inputs_same_output():
    """Same (key, data) -> bit-identical u and noised value."""
    r1 = noise_counts_prf(_base(), **_KW)
    r2 = noise_counts_prf(_base(), **_KW)
    assert (r1["u"] == r2["u"]).all()
    assert (r1["value"] == r2["value"]).all()


def test_schema_drift_leaves_existing_keys_untouched():
    """Inserting a new geo must not change existing u / noise, and the new geo
    gets its own independent draw (canonical under schema drift)."""
    r1 = noise_counts_prf(_base(), **_KW)
    drifted = pl.concat(
        [
            _base(),
            pl.DataFrame({"geo_value": ["48201"], "time_value": ["2025-07-01"], "value": [120.0]}),
        ]
    )
    r2 = noise_counts_prf(drifted, **_KW)
    assert (r1["u"] == r2.head(3)["u"]).all()
    assert (r1["value"] == r2.head(3)["value"]).all()
    # new key is independent of the existing three
    assert r2["u"][3] not in set(r1["u"].to_list())


def test_revision_reuses_quantile_same_noise():
    """Revising the count reuses u and adds the *identical* noise -- in count
    space the spread b=Δ/ε is independent of the data, so revisions are
    bit-stable (blocking the averaging attack). The shrink-with-n effect now
    lives in the final divide, not here."""
    base = _base()
    r1 = noise_counts_prf(base, **_KW)
    revised = base.with_columns(value=pl.col("value") + 5.0)
    r2 = noise_counts_prf(revised, **_KW)
    assert (r1["u"] == r2["u"]).all()
    assert (r1["scale"] == r2["scale"]).all()  # b_count = Δ/ε, data-independent
    noise1 = (r1["value"] - base["value"]).to_numpy()
    noise2 = (r2["value"] - revised["value"]).to_numpy()
    # Reconstructing the noise term via subtraction from two different base
    # magnitudes (1.5 vs 6.5) isn't guaranteed bit-identical -- float addition
    # isn't perfectly invertible -- even though the *same* noise value was added
    # in both cases (already pinned above via identical u/scale). 1-ULP tolerance.
    assert np.allclose(noise1, noise2, rtol=0, atol=1e-9)


def test_noise_counts_prf_supports_arbitrary_key_cols():
    """key_cols generalizes beyond (geo, time) to any set of identity columns,
    and the draw must not depend on the order key_cols is passed in -- only on
    the column names themselves (sorted ascending inside canonical_key)."""
    df = pl.DataFrame(
        {
            "geo_value": ["06001", "06001"],
            "time_value": ["2025-07-01", "2025-07-01"],
            "age_group": ["18-34", "35-64"],
            "value": [34.0, 12.0],
        }
    )
    r1 = noise_counts_prf(df, **_KW, key_cols=("geo_value", "time_value", "age_group"))
    r2 = noise_counts_prf(df, **_KW, key_cols=("age_group", "time_value", "geo_value"))
    assert (r1["u"] == r2["u"]).all()
    # distinct age_group -> independent draws, same as any other identity field
    assert r1["u"][0] != r1["u"][1]


def test_different_measure_gives_independent_noise():
    """measure is in the canonical key, so two measures get independent u."""
    a = noise_counts_prf(_base(), **{**_KW, "measure": "avg_cough"})
    b = noise_counts_prf(_base(), **{**_KW, "measure": "pct_cough_2_plus"})
    assert not (a["u"] == b["u"]).any()


def test_different_epsilon_gives_independent_noise():
    """epsilon is folded into the canonical key, so changing it re-randomizes u --
    this blocks the two-scale averaging attack (an attacker who sees a measure at
    two epsilons can't solve for the true count because the draws are independent,
    not the same u at two scales)."""
    fields = {"geo_value": "06001", "time_value": "2025-07-01"}
    k1 = canonical_key(fields, "pct_cough_2_plus", epsilon=1.0)
    k2 = canonical_key(fields, "pct_cough_2_plus", epsilon=2.0)
    assert k1 != k2
    u = prf_uniform(_KEY, [k1, k2])
    assert u[0] != u[1]


def test_canonical_key_order_independent():
    """Fields are joined ascending by column name, not by the order the caller
    passes them in -- a future caller can't accidentally reorder columns and
    silently shift an existing key's string."""
    k1 = canonical_key({"geo_value": "06001", "time_value": "2025-07-01"}, "pct_cough_2_plus", epsilon=4.0)
    k2 = canonical_key({"time_value": "2025-07-01", "geo_value": "06001"}, "pct_cough_2_plus", epsilon=4.0)
    assert k1 == k2


def test_canonical_key_rejects_separator():
    with pytest.raises(ValueError):
        canonical_key({"geo_value": "06|01", "time_value": "2025-07-01"}, "avg_cough", epsilon=4.0)
    with pytest.raises(ValueError):
        canonical_key({"geo_value": "06001", "time_value": "2025-07-01"}, "avg|cough", epsilon=4.0)


def test_canonical_key_accepts_exact_rational_epsilon():
    """A non-terminating budget split (1/3 over three measures) is a first-class
    epsilon: passed as a Fraction it renders the exact token "1/3" and b=1/(1/3)=3
    exactly -- the payoff of the rational token."""
    key = canonical_key(
        {"geo_value": "06001", "time_value": "2025-07-01"}, "pct_cough_2_plus", epsilon=Fraction(1, 3)
    )
    assert key.endswith("|1/3")


def test_epsilon_token_reduces_equal_epsilons_to_one_token():
    """The mirror of the de-noising guard: equal epsilons written differently
    (1/2 vs 2/4) MUST reduce to one token. If they didn't, the same scale would
    draw under two independent u and releasing a count under both is the
    averaging attack. Reduction (gcd) is load-bearing, not cosmetic."""
    assert _epsilon_token(Fraction(1, 2)) == _epsilon_token(Fraction(2, 4)) == "1/2"
    # float and Fraction spellings of the same value also collapse.
    assert _epsilon_token(0.5) == _epsilon_token(Fraction(1, 2))


@pytest.mark.parametrize(
    ("epsilon", "token"),
    [(1.0, "1/1"), (0.5, "1/2"), (0.25, "1/4"), (4.0, "4/1"), (Fraction(1, 3), "1/3"), (2, "2/1")],
)
def test_canonical_key_epsilon_token_forms(epsilon, token):
    """Ints and nice float literals coerce losslessly; Fractions are exact."""
    key = canonical_key({"geo_value": "06001", "time_value": "2025-07-01"}, "pct_cough_2_plus", epsilon=epsilon)
    assert key.endswith(f"|{token}")


def test_noise_long_table_only_noises_configured_measures():
    """Measures absent from measure_epsilons pass through unchanged -- this is how
    the denominator measure rides through the DP step unperturbed."""
    df = pl.DataFrame(
        {
            "geo_value": ["06001", "06001"],
            "time_value": ["2025-07-01", "2025-07-01"],
            "measure": ["pct_cough_2_plus", "user_count"],
            "value": [34.0, 1700.0],
        }
    )
    out = noise_long_table(
        df,
        secret_key=_KEY,
        measure_epsilons={"pct_cough_2_plus": 4.0},
        passthrough_measures={"user_count"},
    )
    by_measure = {m: v for m, v in zip(out["measure"], out["value"])}
    # numerator was noised (moved off 34.0); the denominator passed through.
    assert by_measure["pct_cough_2_plus"] != 34.0
    assert by_measure["user_count"] == 1700.0


def test_noise_counts_prf_emits_count_space_noise_var():
    """noise_var is the count-space Laplace variance 2*b^2, a per-call constant
    (b = Δ/ε). It rides downstream so sums/means can propagate the exact variance
    into the Wilson CI instead of recomputing it from b and n."""
    out = noise_counts_prf(_base(), **_KW)  # epsilon=4.0 -> b=0.25
    b = count_noise_scale(4.0)
    assert (out["noise_var"] == 2.0 * b * b).all()


def test_noise_long_table_sets_noise_var_zero_for_passthrough():
    """Passthrough (un-noised) rows carry noise_var = 0.0 EXPLICITLY (not null):
    they are exact, so their variance contribution is zero and must survive the
    downstream SUM (a null would poison it). Noised rows carry 2*b^2."""
    df = pl.DataFrame(
        {
            "geo_value": ["06001", "06001"],
            "time_value": ["2025-07-01", "2025-07-01"],
            "measure": ["pct_cough_2_plus", "user_count"],
            "value": [34.0, 1700.0],
        }
    )
    out = noise_long_table(
        df,
        secret_key=_KEY,
        measure_epsilons={"pct_cough_2_plus": 4.0},
        passthrough_measures={"user_count"},
    )
    by_measure = {m: nv for m, nv in zip(out["measure"], out["noise_var"])}
    b = count_noise_scale(4.0)
    assert by_measure["pct_cough_2_plus"] == 2.0 * b * b
    assert by_measure["user_count"] == 0.0  # explicit zero, not null
    assert out["noise_var"].null_count() == 0


def test_noise_long_table_raises_on_unlisted_measure():
    """A measure that is neither noised nor allowlisted must fail loud, naming the
    offender -- otherwise a maintainer who adds a measure but forgets its DP
    config ships it published un-noised in silence."""
    df = pl.DataFrame(
        {
            "geo_value": ["06001", "06001"],
            "time_value": ["2025-07-01", "2025-07-01"],
            "measure": ["pct_cough_2_plus", "pct_cough_10_plus"],
            "value": [34.0, 12.0],
        }
    )
    with pytest.raises(ValueError, match="pct_cough_10_plus"):
        noise_long_table(
            df,
            secret_key=_KEY,
            measure_epsilons={"pct_cough_2_plus": 4.0},
            passthrough_measures={"user_count"},
        )


def test_noise_long_table_passes_allowlisted_measure_through_unchanged():
    """An allowlisted (deliberately un-noised) measure rides through with its
    value untouched and no noise metadata added to the noised rows' values."""
    df = pl.DataFrame(
        {
            "geo_value": ["06001", "06001"],
            "time_value": ["2025-07-01", "2025-07-01"],
            "measure": ["pct_cough_2_plus", "avg_cough"],
            "value": [34.0, 5.0],
        }
    )
    out = noise_long_table(
        df,
        secret_key=_KEY,
        measure_epsilons={"pct_cough_2_plus": 4.0},
        passthrough_measures={"avg_cough"},
    )
    by_measure = {m: v for m, v in zip(out["measure"], out["value"])}
    assert by_measure["pct_cough_2_plus"] != 34.0  # noised
    assert by_measure["avg_cough"] == 5.0  # allowlisted -> untouched


@pytest.mark.parametrize("epsilon", [0.0, -1.0])
def test_count_noise_scale_rejects_non_positive_epsilon(epsilon):
    with pytest.raises(ValueError):
        count_noise_scale(epsilon)


@pytest.mark.parametrize("epsilon", [0.0, -1.0])
def test_noise_counts_prf_rejects_non_positive_epsilon(epsilon):
    with pytest.raises(ValueError):
        noise_counts_prf(_base(), **{**_KW, "epsilon": epsilon})


def test_noise_long_table_raises_when_no_configured_measure_present():
    """Silent no-op noise would ship an un-noised release; refuse instead."""
    df = pl.DataFrame(
        {
            "geo_value": ["06001"],
            "time_value": ["2025-07-01"],
            "measure": ["user_count"],
            "value": [1700.0],
        }
    )
    with pytest.raises(ValueError):
        noise_long_table(
            df,
            secret_key=_KEY,
            measure_epsilons={"pct_cough_2_plus": 4.0},
            passthrough_measures={"user_count"},
        )


def test_derive_source_secret_rejects_missing_master(monkeypatch):
    monkeypatch.delenv("DP_MASTER_SECRET_KEY", raising=False)
    with pytest.raises(RuntimeError):
        derive_source_secret("sleepcycle-1")


def test_derive_source_secret_rejects_short_master(monkeypatch):
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "too-short")
    with pytest.raises(RuntimeError):
        derive_source_secret("sleepcycle-1")


def test_derive_source_secret_rejects_empty_source_key(monkeypatch):
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "a" * 32)
    with pytest.raises(ValueError):
        derive_source_secret("")


def test_derive_source_secret_is_deterministic(monkeypatch):
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "a" * 32)
    assert derive_source_secret("sleepcycle-1") == derive_source_secret("sleepcycle-1")


def test_derive_source_secret_separates_sources(monkeypatch):
    """Two source_keys under one master derive different secrets -- structural
    domain separation (no way for two sources to collide on a PRF key)."""
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "a" * 32)
    assert derive_source_secret("sleepcycle-1") != derive_source_secret("nickel-1")
    # Bumping the epoch counter is a per-source re-release: a fresh secret.
    assert derive_source_secret("sleepcycle-1") != derive_source_secret("sleepcycle-2")


def test_resolve_dp_config_picks_latest_applicable():
    """Given a source's config history, a snapshot resolves to the config whose
    valid_from is the latest at or before its source_time (reproducibility: an
    old snapshot keeps the config that was in effect then)."""
    configs = [
        DpConfig(valid_from="2000-01-01", measure_epsilons={"m": 1.0}),
        DpConfig(valid_from="2026-01-01", measure_epsilons={"m": 0.5}),
    ]
    assert resolve_dp_config(configs, "2025-12-31").measure_epsilons == {"m": 1.0}
    assert resolve_dp_config(configs, "2026-06-15").measure_epsilons == {"m": 0.5}


def test_resolve_dp_config_raises_before_first_config():
    """A snapshot older than the earliest config is a misconfiguration -- refuse
    rather than silently shipping un-noised."""
    configs = [DpConfig(valid_from="2026-01-01", measure_epsilons={"m": 1.0})]
    with pytest.raises(ValueError):
        resolve_dp_config(configs, "2025-06-01")


def test_dp_config_key_epoch_defaults_to_one():
    """The default epoch yields the source key "<base>-1", so a config with no
    explicit key_epoch has a stable, well-defined PRF key."""
    assert DpConfig(valid_from="2000-01-01", measure_epsilons={"m": 1.0}).key_epoch == 1


def test_resolve_dp_config_scopes_key_epoch_by_source_time(monkeypatch):
    """A key_epoch bump on a new-dated config re-noises only forward: earlier
    snapshots resolve the earlier epoch (same noise), later ones the new epoch.
    Composing base+epoch into the source key must then yield a different PRF
    secret, which is what actually re-randomizes u."""
    configs = [
        DpConfig(valid_from="2000-01-01", measure_epsilons={"m": 1.0}, key_epoch=1),
        DpConfig(valid_from="2026-01-01", measure_epsilons={"m": 1.0}, key_epoch=2),
    ]
    old = resolve_dp_config(configs, "2025-12-31")
    new = resolve_dp_config(configs, "2026-06-15")
    assert (old.key_epoch, new.key_epoch) == (1, 2)

    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "z" * 32)
    base = "sleepcycle"
    assert derive_source_secret(f"{base}-{old.key_epoch}") != derive_source_secret(f"{base}-{new.key_epoch}")


def test_stamps_config_generation_and_drops_legacy_meta_columns():
    """key_version/algo are stamped from the config for provenance; no
    canon_version/release_num columns are emitted (see DpConfig)."""
    out = noise_counts_prf(_base(), **_KW, key_version="v7", algo="hmac-sha256")
    assert (out["key_version"] == "v7").all()
    assert (out["algo"] == "hmac-sha256").all()
    assert "canon_version" not in out.columns
    assert "release_num" not in out.columns


def test_noise_counts_prf_rejects_unimplemented_algo():
    """Only hmac-sha256 is implemented; a config naming another algo must fail
    loud rather than silently stamp a lie."""
    with pytest.raises(NotImplementedError):
        noise_counts_prf(_base(), **_KW, algo="blake2b")


def test_derive_source_secret_master_rotation_changes_all_sources(monkeypatch):
    """Rotating the single master re-derives every source's secret at once (a
    global release epoch), unlike a source-key bump which is per-source."""
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "a" * 32)
    before = derive_source_secret("sleepcycle-1")
    monkeypatch.setenv("DP_MASTER_SECRET_KEY", "b" * 32)
    assert derive_source_secret("sleepcycle-1") != before


# ---------------------------------------------------------------------------
# Golden-vector serialization freeze
# ---------------------------------------------------------------------------
# WHY THIS SECTION EXISTS (read before "fixing" a failure here):
#
# The tests above pin *invariants* (determinism, drift-stability, order
# independence) -- every one of them would keep passing if the canonical-key
# string format silently changed (separator, field ordering, date formatting,
# epsilon token, FIPS padding) or if the HMAC->uniform mapping were altered.
# Per DIFFERENTIAL_PRIVACY.md (appendix "The canonical key is a frozen serialization"), drift
# is the #1 fragility: it re-randomizes every quantile `u` with NO error, which
# silently reopens the two-scale averaging attack against already-released noise.
#
# These vectors freeze the exact wire format by hardcoding values computed from
# the current code. If one FAILS, exactly one of two things is true, and you
# MUST decide WHICH before touching the expected constants:
#   1. You broke reproducibility of already-released noise (a bug) -- fix the
#      code, not the test.
#   2. You are KNOWINGLY starting a new release epoch (new key format/algo/key
#      version) -- update these constants deliberately and coordinate a re-noise.
# Do NOT reflexively paste in the new values to make the bar green.

# Fixed secret used only for these vectors (>=32 chars; never a real key).
_GOLDEN_SECRET = b"golden-vector-test-key-0123456789ab"


def test_golden_canonical_key_string():
    """Freeze the exact canonical_key wire format for a representative
    (geo, time) + measure + epsilon. Any format drift (separator, ISO date,
    FIPS padding, epsilon token) changes this string and re-randomizes u."""
    key = canonical_key({"geo_value": "06001", "time_value": "2025-07-01"}, "pct_cough_2_plus", epsilon=1.0)
    assert key == "06001|2025-07-01|pct_cough_2_plus|1/1"


def test_golden_canonical_key_with_extra_identity_column():
    """Freeze the sorted-field ordering with a third identity column: fields are
    joined ascending by column name, so age_group (a) precedes geo_value (g)
    precedes time_value (t), then measure, then epsilon token."""
    key = canonical_key(
        {"geo_value": "06001", "time_value": "2025-07-01", "age_group": "18-34"},
        "pct_cough_2_plus",
        epsilon=1.0,
    )
    assert key == "18-34|06001|2025-07-01|pct_cough_2_plus|1/1"


def test_golden_epsilon_token_formatting():
    """Freeze the epsilon token (exact reduced rational "p/q"). This token is part
    of the key, so its format is as load-bearing as the separator."""
    assert _epsilon_token(1.0) == "1/1"
    assert _epsilon_token(0.5) == "1/2"
    assert _epsilon_token(Fraction(1, 3)) == "1/3"


def test_golden_prf_uniform_values():
    """Freeze the exact float64 u draws for the fixed secret over three canonical
    keys. This pins the whole HMAC-SHA256 -> uint64 -> [0,1) mapping end to end;
    any change to the digest slicing or the 2**64 divisor moves these bits."""
    keys = [
        "06001|2025-07-01|pct_cough_2_plus|1/1",
        "18-34|06001|2025-07-01|pct_cough_2_plus|1/1",
        "36061|2025-07-01|pct_cough_2_plus|1/1",
    ]
    u = prf_uniform(_GOLDEN_SECRET, keys)
    expected = [0.9396837976232362, 0.10030607334843873, 0.7852620991962163]
    assert u.tolist() == expected


def test_golden_noise_counts_prf_end_to_end():
    """Freeze the full pipeline: fixed secret + fixed count + fixed epsilon ->
    exact noised value. Guards the composition of canonical_key, prf_uniform,
    count_noise_scale, and laplace_quantile together (any one drifting breaks
    this even if its own vector is not checked here)."""
    df = pl.DataFrame({"geo_value": ["06001"], "time_value": ["2025-07-01"], "value": [34.0]})
    out = noise_counts_prf(df, secret_key=_GOLDEN_SECRET, measure="pct_cough_2_plus", epsilon=1.0)
    assert out["u"][0] == 0.9396837976232362
    assert out["scale"][0] == 1.0
    assert out["value"][0] == 36.11500733464932
