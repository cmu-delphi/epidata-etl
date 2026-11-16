"""Nowcast configurations tested by the nhsn_nowcast_evaluation DAG.

Kept separate from NOWCAST_CONFIGS in constants.py so candidate models can be
added and iterated on without touching the production nowcast DAG.  See
nowcast/delphi-api-nowcasters/R/model_* for available models and params.

``params`` must match the registry rows written by run_nowcast.R by value; jsonb
equality ignores key order and numeric formatting, so only the set of key/value
pairs matters.
"""

from dags.delphi_nhsn.utils.constants import AUTODELPHIRF_PARAMS

# Scaffolding shared by every candidate; not part of the tuned parameter set.
_BASE = {
    "model": "delphirf",
    "signal": "confirmed_admissions_covid_ew",
    "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
}

_UNIVERSAL = {
    "model": "delphirf",
    "signal": [
        "confirmed_admissions_covid_ew",
        "confirmed_admissions_flu_ew",
        "confirmed_admissions_rsv_ew",
    ],
    "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
}

# The evaluation leaves out keys whose as-of data has no value within this many
# weeks of the report week; no nowcast has information there.
MAX_DATA_LATENCY_WEEKS: int | None = 4
COVERAGE_HORIZONS: list[int] = [0, -2, -4, -8]

# US territories with intermittent/unreliable NHSN reporting
EXCLUDE_GEOS: list[tuple[str, str]] = [
    ("state", "as"),  # American Samoa
    ("state", "gu"),  # Guam
    ("state", "mp"),  # Northern Mariana Islands
    ("state", "vi"),  # Virgin Islands
]

EVAL_CONFIGS = [
    # --- AutoDelphiRF: weekly/daily x pools per geo type/across geo types -----
    *[
        {
            **_UNIVERSAL,
            "model": "autodelphirf",
            "params": {**params, "pool_by_geo_type": pool_by_geo_type},
        }
        for params in AUTODELPHIRF_PARAMS.values()
        for pool_by_geo_type in [True, False]
    ],
    # --- Weekly candidates ---------------------------------------------------
    {
        **_UNIVERSAL,
        "params": {
            "temporal_resol": "weekly",
            "ref_lag": 182,
            "training_days": 189,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
        },
    },
    # daily
    {
        **_BASE,
        "params": {
            "temporal_resol": "daily",
            "ref_lag": 182,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
        },
    },
    {
        **_BASE,
        "params": {
            "temporal_resol": "daily",
            "ref_lag": 60,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
        },
    },
    # daily, super short ref_lag
    {
        **_UNIVERSAL,
        "params": {
            "temporal_resol": "daily",
            "ref_lag": 28,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
        },
    },
    # daily, super short ref_lag, Wed/Fri one-hot encoding
    {
        **_UNIVERSAL,
        "params": {
            "temporal_resol": "daily",
            "ref_lag": 28,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
            "lagged_term_list": [1, 3],
            "onehot_weekdays": {
                "Wed": ["Wed"],
                "Fri": ["Fri"],
            },
        },
    },
    # daily, super short ref_lag, exogenous variables
    {
        **_UNIVERSAL,
        "params": {
            "exogenous_signals": ["inpatient_beds_ew", "inpatient_beds_occupied_pct_ew"],
            "temporal_resol": "daily",
            "ref_lag": 28,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
        },
    },
    # daily, super short ref_lag, exogenous variables, Wed/Fri one-hot encoding
    {
        **_UNIVERSAL,
        "params": {
            "exogenous_signals": ["inpatient_beds_ew", "inpatient_beds_occupied_pct_ew"],
            "temporal_resol": "daily",
            "ref_lag": 28,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
            "onehot_weekdays": {
                "Wed": ["Wed"],
                "Fri": ["Fri"],
            },
        },
    },
    {
        **_BASE,
        "params": {
            "exogenous_signals": ["inpatient_beds_occupied_pct_ew"],
            "temporal_resol": "daily",
            "ref_lag": 28,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
        },
    },
    # daily, super short ref_lag
    {
        **_BASE,
        "params": {
            "temporal_resol": "daily",
            "ref_lag": 28,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
        },
    },
    # adaptive target lag: T=60, window [56, 90], shutdown exclusion
    {
        **_UNIVERSAL,
        "params": {
            "temporal_resol": "daily",
            "ref_lag": 60,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
            "target_lag_lower_tolerance": 4,
            "target_lag_upper_tolerance": 30,
            "training_excl_start": "2025-09-27",
            "training_excl_end": "2025-11-13",
        },
    },
    # messing with gamma/lambda
    {
        **_BASE,
        "params": {
            "temporal_resol": "daily",
            "ref_lag": 28,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 1.0,
            "lp_solver": "glpk",
        },
    },
    {
        **_BASE,
        "params": {
            "temporal_resol": "daily",
            "ref_lag": 28,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.01,
            "lp_solver": "glpk",
        },
    },
]
# EVAL_CONFIGS = [
#     # 1/3 the ref_lag
#     {
#         **_BASE,
#         "params": {
#             "temporal_resol": "weekly",
#             "ref_lag": 63,
#             "training_days": 189,
#             "lambda": 0.1,
#             "lag_pad": 0,
#             "smoothed_target": True,
#             "gamma": 0.1,
#             "lp_solver": "glpk",
#         },
#     },
#     # increase lambda
#     {
#         **_BASE,
#         "params": {
#             "temporal_resol": "weekly",
#             "ref_lag": 63,
#             "training_days": 189,
#             "lambda": 0.5,
#             "lag_pad": 0,
#             "smoothed_target": True,
#             "gamma": 0.1,
#             "lp_solver": "glpk",
#         },
#     },
#     # frankly shockingly small ref_lag
#     {
#         **_BASE,
#         "params": {
#             "temporal_resol": "weekly",
#             "ref_lag": 28,
#             "training_days": 189,
#             "lambda": 0.1,
#             "lag_pad": 0,
#             "smoothed_target": True,
#             "gamma": 0.1,
#             "lp_solver": "glpk",
#         },
#     },
#     # daily
#     {
#         **_BASE,
#         "params": {
#             "temporal_resol": "daily",
#             "ref_lag": 182,
#             "training_days": 189,
#             "smoothed": True,
#             "lambda": 0.1,
#             "lag_pad": 0,
#             "smoothed_target": True,
#             "gamma": 0.1,
#             "lp_solver": "glpk",
#         },
#     },
#     {
#         **_BASE,
#         "params": {
#             "temporal_resol": "daily",
#             "ref_lag": 60,
#             "training_days": 189,
#             "smoothed": True,
#             "lambda": 0.1,
#             "lag_pad": 0,
#             "smoothed_target": True,
#             "gamma": 0.1,
#             "lp_solver": "glpk",
#         },
#     },
# ]
