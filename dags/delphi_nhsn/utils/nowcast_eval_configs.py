"""Nowcast configurations tested by the nhsn_nowcast_evaluation DAG.

Kept separate from NOWCAST_CONFIGS in constants.py so candidate models can be
added and iterated on without touching the production nowcast DAG.  See
nowcast/delphi-api-nowcasters/R/model_* for available models and params.
"""

EVAL_CONFIGS = [
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
        "params": {
            "ref_lag": 182,
            "lp_solver": "glpk",
            "training_days": 189,
            "lag_pad": 1,
            "smoothed_target": False,
            "lambda": 0.1,
            "gamma": 0.1,
        },
    },
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
        "params": {
            "ref_lag": 182,
            "lp_solver": "glpk",
            "training_days": 189,
            "lag_pad": 1,
            "smoothed_target": False,
            "lambda": 1,
            "gamma": 0.1,
        },
    },
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
        "params": {
            "ref_lag": 91,
            "lp_solver": "glpk",
            "training_days": 91,
            "lag_pad": 1,
            "smoothed_target": True,
            "lambda": 0.1,
            "gamma": 0.1,
        },
    },
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
        "params": {
            "ref_lag": 91,
            "lp_solver": "glpk",
            "training_days": 91,
            "lag_pad": 1,
            "smoothed_target": True,
            "lambda": 0.5,
            "gamma": 0.1,
        },
    },
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
        "params": {
            "ref_lag": 91,
            "lp_solver": "glpk",
            "training_days": 91,
            "lag_pad": 1,
            "smoothed_target": True,
            "lambda": 0.01,
            "gamma": 0.1,
        },
    },
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
        "params": {
            "ref_lag": 63,
            "lp_solver": "glpk",
            "training_days": 365,
            "lag_pad": 1,
            "smoothed_target": True,
            "lambda": 0.5,
            "gamma": 0.1,
        },
    },
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
        "params": {
            "ref_lag": 63,
            "lp_solver": "glpk",
            "training_days": 365,
            "lag_pad": 1,
            "smoothed_target": False,
            "lambda": 0.5,
            "gamma": 0.1,
        },
    },
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
        "params": {
            "ref_lag": 63,
            "lp_solver": "glpk",
            "training_days": 365,
            "lag_pad": 0,
            "smoothed_target": False,
            "lambda": 0.5,
            "gamma": 0.1,
        },
    },
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
        "params": {
            "ref_lag": 28,
            "lp_solver": "glpk",
            "training_days": 365,
            "lag_pad": 0,
            "smoothed_target": False,
            "lambda": 0.5,
            "gamma": 0.1,
        },
    },
]
