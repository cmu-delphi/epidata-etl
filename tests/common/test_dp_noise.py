"""Tests for the PRF-keyed DP noise core.

These pin the two invariants from dags/delphi_sleepcycle/docs/DIFFERENTIAL_PRIVACY.md that make PRF-keyed noise safe to
release (schema-drift stability, revision reuse), plus the canonical-key
injectivity guard. The pipeline runs in count space, so `value` is a numerator
count and the noise is added to it directly. Pure functions -- no Airflow, no
postgres.
"""

import numpy as np
import polars as pl
import pytest

from dags.common.pipeline.utils.dp_noise import (
    canonical_key,
    count_noise_scale,
    get_secret_key,
    noise_counts_prf,
    noise_long_table,
    prf_uniform,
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


def test_different_release_gives_independent_noise():
    """release is in the canonical key, so bumping it (a new release epoch, e.g.
    after an epsilon change) re-randomizes u -- the whole point of RELEASE_NUM."""
    fields = {"geo_value": "06001", "time_value": "2025-07-01"}
    k1 = canonical_key(fields, "pct_cough_2_plus", release="1")
    k2 = canonical_key(fields, "pct_cough_2_plus", release="2")
    u = prf_uniform(_KEY, [k1, k2])
    assert u[0] != u[1]


def test_canonical_key_order_independent():
    """Fields are joined ascending by column name, not by the order the caller
    passes them in -- a future caller can't accidentally reorder columns and
    silently shift an existing key's string."""
    k1 = canonical_key({"geo_value": "06001", "time_value": "2025-07-01"}, "pct_cough_2_plus")
    k2 = canonical_key({"time_value": "2025-07-01", "geo_value": "06001"}, "pct_cough_2_plus")
    assert k1 == k2


def test_canonical_key_rejects_separator():
    with pytest.raises(ValueError):
        canonical_key({"geo_value": "06|01", "time_value": "2025-07-01"}, "avg_cough")
    with pytest.raises(ValueError):
        canonical_key({"geo_value": "06001", "time_value": "2025-07-01"}, "avg_cough", release="1|2")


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
    )
    by_measure = {m: v for m, v in zip(out["measure"], out["value"])}
    # numerator was noised (moved off 34.0); the denominator passed through.
    assert by_measure["pct_cough_2_plus"] != 34.0
    assert by_measure["user_count"] == 1700.0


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
        )


def test_get_secret_key_rejects_missing_env_var(monkeypatch):
    monkeypatch.delenv("SOME_PIPELINE_DP_SECRET_KEY", raising=False)
    with pytest.raises(RuntimeError):
        get_secret_key("SOME_PIPELINE_DP_SECRET_KEY")


def test_get_secret_key_rejects_short_key(monkeypatch):
    monkeypatch.setenv("SOME_PIPELINE_DP_SECRET_KEY", "too-short")
    with pytest.raises(RuntimeError):
        get_secret_key("SOME_PIPELINE_DP_SECRET_KEY")


def test_get_secret_key_accepts_long_key(monkeypatch):
    monkeypatch.setenv("SOME_PIPELINE_DP_SECRET_KEY", "a" * 32)
    assert get_secret_key("SOME_PIPELINE_DP_SECRET_KEY") == b"a" * 32


def test_get_secret_key_reads_the_named_env_var_only(monkeypatch):
    """Centralizing get_secret_key means two pipelines can pass two different
    env var names and get two independent keys -- one pipeline's env var must
    not leak into another's."""
    monkeypatch.setenv("PIPELINE_A_KEY", "a" * 32)
    monkeypatch.setenv("PIPELINE_B_KEY", "b" * 32)
    assert get_secret_key("PIPELINE_A_KEY") == b"a" * 32
    assert get_secret_key("PIPELINE_B_KEY") == b"b" * 32
