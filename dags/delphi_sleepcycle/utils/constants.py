"""module used to hold constants used by delphi_sleepcycle."""

import os
from fractions import Fraction
from importlib.resources import files

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX
from dags.common.pipeline.utils.dp_noise import DpConfig

# If True, will pull from API.
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_HOURS = 24

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("SLEEP_CYCLE_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set SCHEDULE_OVERRIDE to change).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")


PIPELINE_ID = "sleepcycle"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

# BigQuery source location for SLEEP_CYCLE.
BIGQUERY_PROJECT = "sleeplabels"
BIGQUERY_DATASET = "cmu_delphi"
# Table we pull the data from. Historically this was `delphi_cmu_county_daily`.
DATA_TABLE = "county_daily"
# Table whose `modified` timestamp we poll as a freshness signal. Same as
# DATA_TABLE now; historically this was `delphi_cmu_county_daily`.
FRESHNESS_TABLE = "county_daily"

CROSSWALK_VERSION = 20251017
LONG_TABLE_NAME = "long"

# --- raw CSV schema (asset does `SELECT *`, so columns == county_daily) ----
# date Date, county_geoid String, county_name String, user_count Int,
# total_coughs Float, total_session_hours Float, avg_cough Float,
# avg_median_respiratory_rate Float, avg_median_respiratory_rate_deviation Float,
# pct_cough_2_plus Float, pct_cough_10_plus Float (both PERCENT, 0-100).
DATE_COLUMN_NAME = "date"
GEO_COLUMN_NAME = "county_geoid"  # 5-digit county FIPS, e.g. 27127
SAMPLE_SIZE_COLUMN = "user_count"  # denominator n for the DP Laplace scale

# Every value column we *could* expand to long format (measure == column name).
ALL_MEASURES = [
    "avg_cough",
    "pct_cough_2_plus",
    "pct_cough_10_plus",
    "avg_median_respiratory_rate",
    "avg_median_respiratory_rate_deviation",
]
# pct_cough_2_plus and pct_cough_10_plus are both genuine count proportions (so the
# DP count back-out is valid), unlike avg_cough (an unbounded average). Measure
# slugs are frozen on release (part of the DP canonical key) -- never rename in
# place. (Each slug matches its source column name verbatim, which normalize
# references directly.)
#
# WARNING: adding a measure here (plus MEASURE_DENOMINATORS) requires a matching
# DP_CONFIGS epsilon entry -- or a deliberate UNNOISED_MEASURES listing. The
# pipeline hard-fails (noise_long_table / postprocess) otherwise rather than
# shipping the new measure published un-noised.
ACTIVE_MEASURES = ["pct_cough_2_plus", "pct_cough_10_plus"]

# Measures stored as a [0, 100] percentage in the source. normalize scales these
# to a [0, 1] proportion (value / 100) before backing out the count (value*n), so
# the recovered numerator is the true count. Feeding a percentage straight in
# would make the count -- and so every downstream noise/aggregation -- 100x off.
PERCENTAGE_MEASURES = {"pct_cough_2_plus", "pct_cough_10_plus"}

# --- count-space pipeline -------------------------------------------------
# This pipeline stays in *count* space (numerator counts + denominators) from
# normalize through geo-aggregation and smoothing, only dividing back to a
# percent in the final post-processing step. Counts are additive, so geo-agg and
# smoothing are exact linear sums that commute; the DP noise lands on the
# numerator (the thing with L1 sensitivity); and the single non-linear step
# (clip to [0,100]) happens last, where it can't bias an aggregate. See
# docs/README.md "Count-space pipeline" for the rationale.
#
# The denominator travels as its *own measure row* in the long table (not a
# column), so geo-agg and smoothing treat it like any other additive count and
# the geomap/smoothing SQL stays measure-agnostic (no two-column variants). The
# only place numerator and denominator are paired is the final divide. Decision
# recorded in docs; revisit if a measure needs a denominator a sibling doesn't.
DENOMINATOR_MEASURE = "user_count"  # denominator measure slug; value == user_count

# Numerator measure -> its denominator measure. The post-process divide joins on
# this; >=2 numerators may share one denominator (the denominator row is stored
# once per (geo, time), not per numerator).
MEASURE_DENOMINATORS = {
    "pct_cough_2_plus": DENOMINATOR_MEASURE,
    "pct_cough_10_plus": DENOMINATOR_MEASURE,
}

# 7-day smoothing of the count signals (in addition to the raw signals). Smoothing
# is post-processing on already-noised counts -- no extra privacy budget. Applied
# to numerator AND denominator counts alike; the ratio of the smoothed counts is
# the denominator-weighted pooled rate. SMOOTHED_SUFFIX is appended to the signal
# name.
SMOOTHING_WINDOW_DAYS = 7
SMOOTHING_MIN_REQUIRED = 5  # need >=5 of 7 days present to report a smoothed value
SMOOTHED_SUFFIX = "_7dav"

# --- time windows: ingest, warmup, publish ---------------------------------
# The BigQuery pull is unwindowed (S3 keeps a complete, replayable archive), so
# each snapshot carries all of history and the pipeline narrows it. Three filters
# do that, and they are NOT interchangeable:
#
#   1. normalize   keeps TIME_WINDOW_DAYS back from the report date. Bounds
#                  per-run compute -- everything after it (the pivot, DP noise,
#                  geomap over 7 geo levels, smoothing) scales with this.
#   2. trim        keeps PUBLISH_WINDOW_DAYS, applied AFTER smoothing. Decides
#                  what is actually published.
#   3. versioning  restricts the previous-version scan to TIME_WINDOW_DAYS
#                  (the shared `time_window_days` control param; see
#                  GLOBAL_CONST.DEFAULT_VERSIONING_CONFIG_BUNDLE, default -1).
#
# The WARMUP_DAYS gap between (1) and (2) is the point of the design. A row needs
# the SMOOTHING_WINDOW_DAYS - 1 days BEFORE it to be smoothed, so rows at the old
# edge of the normalize window have truncated smoothing windows. If those rows
# were published, each time_value would pick up spurious revisions as the window
# slid past it (6 inputs, then 5, then dropped by SMOOTHING_MIN_REQUIRED) -- and
# because versioning never touches keys absent from the source, the LAST such
# artifact would stick as that time_value's permanent final value. Trimming makes
# the warmup rows inputs only, never outputs, so a published row's smoothing
# inputs are always complete and rows leave the window by ceasing to be emitted
# (their last good value stays open) rather than by degrading.
#
# Constraint: versioning's window must be >= the trim, or ingest-enrich would
# drop rows the trim kept. Sharing TIME_WINDOW_DAYS satisfies it by construction.
#
# Provisional -- revisit once we understand how far back revisions actually reach
# (see PLAN.md).
WARMUP_DAYS = SMOOTHING_WINDOW_DAYS - 1
PUBLISH_WINDOW_DAYS = 30
TIME_WINDOW_DAYS = PUBLISH_WINDOW_DAYS + WARMUP_DAYS


def publish_window_for(time_window_days: int | None) -> int:
    """Trim width implied by an ingest window: the window minus its warmup.

    Derived rather than a second constant so an overridden `time_window_days`
    (a wider backfill replay, say) keeps the same warmup gap instead of silently
    publishing truncated smoothing. -1 (no ingest window, e.g. the bootstrap
    entry of a backfill) means publish everything -- the oldest rows in a full
    history genuinely have no earlier data to smooth against.

    None (an unset param; see the coalesce in resolve_pipeline_config) means
    "not specified", so it falls back to this source's default rather than to
    the global -1.
    """
    if time_window_days is None:
        time_window_days = TIME_WINDOW_DAYS
    if time_window_days < 0:
        return -1
    return max(time_window_days - WARMUP_DAYS, 0)

# --- geo resolution -------------------------------------------------------
# County is present in the source (county_geoid); every other geo is a direct
# county-> crosswalk join (the crosswalk carries county as a from_type for all
# of them, so there's no need to hop through state first). In count space this
# is a plain SUM of the county numerator and denominator counts (the
# population crosswalk weight is 1 for nested county->X), and
# SUM(num)/SUM(denom) IS the X-level user_count-weighted rate. County->X
# aggregation of already-noised counts is post-processing (no extra budget)
# and averages the noise down.
#
# county and msa are small enough that adding DP noise can create
# impractical or misleading indicators, due to the low signal-to-noise ratio.
# Compute them all here (for internal QA / future use) but withhold specific
# geos from publication -- see CENSORED_GEOS and its use in
# postprocess_to_percent.sql.
CENSORED_GEOS = ["county", "msa"]
UNCENSORED_GEOS = ["hrr", "state", "hhs", "census_region", "census_division", "nation"]
GEOS = CENSORED_GEOS + UNCENSORED_GEOS
EXTRACT_ONLY_GEOS = ["county"]

KEEP_GEOS_LIST_PATH = files("dags.delphi_sleepcycle.utils") / "20260722_geo_keep_list.csv"

# --- long table (post geomap) --------------------------------------------
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
LONG_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",  # the measure slug
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
    # Wilson score confidence interval bounds of the percent (asymmetric), with
    # the DP noise variance folded into the score equation (see
    # postprocess_to_percent.sql).
    "ci_lower": "DOUBLE PRECISION",
    "ci_upper": "DOUBLE PRECISION",
}

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value", "ci_lower", "ci_upper"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    # Partition is disabled for now (matches NHSN).
    "partition_values": None,
}

# --- differential privacy -------------------------------------------------
# Time-varying DP config, keyed by source_time. DP_CONFIGS is this source's
# stand-in for the future (source, source_time)-keyed `dp_configs` registry
# (modeled on crosswalk_versions; see dp_noise.DpConfig / resolve_dp_config and
# docs/DIFFERENTIAL_PRIVACY.md "Time-varying config"). The DP task resolves the
# config in effect at a snapshot's file_ts, so old snapshots reproduce their
# original noise; adding a later-dated entry (or editing a range) is the
# contingency knob to re-noise part of history.
#
# RE-NOISE SCOPE = the pipeline window (TIME_WINDOW_DAYS), which is a knob, not
# a hard bound: every snapshot in S3 carries the FULL source table, so a replay
# with time_window_days=-1 (or a wider value) can reach any time_value. So (a) a config change re-noises EVERY (geo, time) inside the
# window of subsequent runs -- those rows get a second, independent noised
# release, spending eps_old + eps_new, not just genuinely new data; and (b) a
# deliberate re-release via a config edit reaches exactly as far back as the
# window you replay with. Note (a) is only a cost for CHANGED configs: an
# unchanged config re-derives the identical noise from the same PRF key, so
# widening the window on a normal run spends nothing. See
# DIFFERENTIAL_PRIVACY.md "Time-varying config".
#
# measure_epsilons: measure slug -> epsilon; only listed measures get noised,
# others pass through. A safe epsilon is ~1; the prototype used 4 for a 1-day
# county release. Changing an epsilon re-randomizes `u` automatically (epsilon is
# folded into the canonical key), so no manual release-counter bump is needed; to
# change it only going forward, add a new DpConfig with a later valid_from rather
# than editing the existing entry.
#
# key_epoch: the source re-release counter (composed with DP_SOURCE_KEY_BASE into
# the PRF source key, e.g. "sleepcycle-1"), made time-varying so a re-noise can be
# scoped to a slice of history WITHOUT changing epsilon. Bump it on a NEW-dated
# DpConfig to re-noise only forward from that valid_from; bump it on the EARLIEST
# config to re-noise all history (the stream-compromise response -- a forward-only
# bump would leave old released rows on the old, possibly compromised key).
#
# pct_cough_2_plus and pct_cough_10_plus are genuine count proportions (# users
# with >=2 / >=10 coughs / user_count). normalize backs out that numerator count
# (PERCENTAGE_MEASURES scaling + *user_count), and dp_noise adds Laplace noise to
# the count directly (count sensitivity Δ=1: one person contributes at most one
# user-day per daily county count).
# avg_cough is intentionally NOT noised: it is an unbounded average (max ~338),
# so its numerator is a *sum* whose sensitivity is the per-user range, not 1 --
# the DP model for it and other unbounded metrics must be revisited before they
# can be released with DP noise.
#
# COMPOSITION: epsilons COMPOSE across measures. The listed measures are computed
# over the SAME users and are nested (a >=10-cough user shifts both pct_cough_2_plus
# and pct_cough_10_plus counts), so a user's per-day budget is the SUM of the
# epsilons here (currently 1.0 + 1.0 = 2.0), not the max. Default assumption when
# adding a measure: it overlaps existing ones and adds its epsilon to the daily
# total. Claiming disjointness (parallel composition, budget = max) requires
# justification. See DIFFERENTIAL_PRIVACY.md "Guarantees and assumptions".
DP_CONFIGS = [
    DpConfig(
        valid_from="2000-01-01",
        # Exact rationals: the canonical-key token is the reduced p/q, so a
        # budget split like Fraction(1, 3) stays exact. These two currently spend
        # 1 each; to divide a fixed budget over the measures, write e.g.
        # Fraction(1, 2). See dp_noise._epsilon_token.
        measure_epsilons={"pct_cough_2_plus": Fraction(1), "pct_cough_10_plus": Fraction(1)},
        key_epoch=1,
    ),
]
# Non-secret, per-source base label. The effective PRF secret is
# HMAC(DP_MASTER_SECRET_KEY, f"{DP_SOURCE_KEY_BASE}-{config.key_epoch}") --
# structural domain separation from every other source (the base is hard-coded to
# this source, so a config can never collide another source's key). The trailing
# counter is DpConfig.key_epoch, resolved per source_time: see the DP_CONFIGS
# comment above for the forward-vs-all-history re-release semantics.
DP_SOURCE_KEY_BASE = "sleepcycle"

# Measures deliberately published WITHOUT DP noise. Listing a measure here is an
# explicit decision to ship it un-noised (and it maps to noise scale 0 -> plain
# Wilson CI in post-process). Empty by default: today every numerator in
# MEASURE_DENOMINATORS is noised. This is the escape hatch that lets
# noise_long_table / postprocess allow an un-noised measure through instead of
# hard-failing -- so an omission from DP_CONFIGS still fails loud.
UNNOISED_MEASURES: set = set()

IGNORED_FILES = set()
