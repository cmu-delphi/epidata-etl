"""Nowcast configurations tested by the claims_data_inpatient_nowcast_evaluation DAG.

Kept separate from INPATIENT_NOWCAST_CONFIGS in constants.py so candidate models
can be added and iterated on without touching the production nowcast DAG.  See
nowcast/delphi-api-nowcasters/R/model_* for available models and params.

``params`` must match the registry rows written by run_nowcast.R by value; jsonb
equality ignores key order and numeric formatting, so only the set of key/value
pairs matters.
"""

_BASE = {
    "model": "delphirf",
    "signal": [
        "claims_inpatient_adm_pct_claims_covid",
        "claims_inpatient_adm_pct_claims_flu",
        "claims_inpatient_adm_pct_ari_other",
    ],
    "geo_type": ["nation", "state"],
}

_BASE_PARAMS = {
    "temporal_resol": "daily",
    "snap_output_to_preferred_dow": False,
}

EXCLUDE_GEOS: list[tuple[str, str]] = []

EVAL_CONFIGS = [
    {
        **_BASE,
        "params": {
            **_BASE_PARAMS,
            "ref_lag": 60,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": False,
            "gamma": 0.1,
            "lp_solver": "glpk",
            "time_limit": 1800,
        },
    },
    {
        **_BASE,
        "params": {
            **_BASE_PARAMS,
            "ref_lag": 90,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": False,
            "gamma": 0.1,
            "lp_solver": "glpk",
            "time_limit": 1800,
        },
    },
    {
        **_BASE,
        "params": {
            **_BASE_PARAMS,
            "ref_lag": 182,
            "training_days": 189,
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": False,
            "gamma": 0.1,
            "lp_solver": "glpk",
            "time_limit": 1800,
        },
    },
]
