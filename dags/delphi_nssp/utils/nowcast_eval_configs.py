"""Nowcast configurations tested by the nssp_nowcast_evaluation DAG.

The AutoDelphiRF settings come from the controlled NSSP experiment in
nowcast/autodelphirf_nhsn_nssp/EXPERIMENT_SETTINGS.md: target lag 28, 365
training days, lag terms 7 and 14, and Wed/Fri report-day groups. That
experiment diagnosed a 14-day target lag, so a ref_lag 14 variant also runs.
See nowcast/delphi-api-nowcasters/R/model_* for available models and params.

``params`` must match the registry rows written by run_nowcast.R by value; jsonb
equality ignores key order and numeric formatting, so only the set of key/value
pairs matters.
"""

_UNIVERSAL = {
    "model": "delphirf",
    "signal": [
        "pct_ed_visits_covid",
        "pct_ed_visits_influenza",
        "pct_ed_visits_rsv",
    ],
    "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
}

_AUTODELPHIRF_DAILY = {
    "temporal_resol": "daily",
    "ref_lag": 28,
    "training_days": 365,
    "lagged_term_list": [7, 14],
    "smoothed": True,
    "weekday_groups": {"wed": ["Wed"], "fri": ["Fri"]},
    "pool_by_geo_type": True,
    "min_pool_rows": 200,
    "genuine_training": "fallback",
}

# Signals are percentages, so values above 100 are invalid.
MAX_PREDICTION_VALUE: float | None = 100
# The evaluation leaves out keys whose as-of data has no value within this many
# weeks of the report week; no nowcast has information there.
MAX_DATA_LATENCY_WEEKS: int | None = 4
COVERAGE_HORIZONS: list[int] = [0, -2, -4, -8]

# genuine_training "fallback" nowcasts horizon 0: it trains the never-reported
# lag of the placeholder for the current week. See DelphiRF::DelphiRF() and
# run_autodelphirf() in nowcast/delphi-api-nowcasters.
EVAL_CONFIGS = [
    # --- AutoDelphiRF ----------------------------------------------------------
    {**_UNIVERSAL, "model": "autodelphirf", "params": _AUTODELPHIRF_DAILY},
    {**_UNIVERSAL, "model": "autodelphirf", "params": {**_AUTODELPHIRF_DAILY, "ref_lag": 14}},
    {**_UNIVERSAL, "model": "autodelphirf", "params": {**_AUTODELPHIRF_DAILY, "pool_by_geo_type": False}},
    # RevRoute pools the never-reported horizon-0 lags instead of one pool per lag.
    {**_UNIVERSAL, "model": "autodelphirf", "params": {**_AUTODELPHIRF_DAILY, "unreported_pooling": "revroute"}},
    {
        **_UNIVERSAL,
        "model": "autodelphirf",
        "params": {
            "temporal_resol": "weekly",
            "ref_lag": 28,
            "training_days": 365,
            "lagged_term_list": [7, 14],
            "pool_by_geo_type": True,
            "min_pool_rows": 200,
            "genuine_training": "fallback",
        },
    },
    # --- Unpooled DelphiRF comparators ----------------------------------------
    # Daily: the shared settings of the first AutoDelphiRF config, with the
    # DelphiRF settings of the weekly comparator. DelphiRF has no weekday_groups
    # or pool_by_geo_type.
    {
        **_UNIVERSAL,
        "params": {
            "temporal_resol": "daily",
            "ref_lag": 28,
            "training_days": 365,
            "lagged_term_list": [7, 14],
            "smoothed": True,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
            "genuine_training": "fallback",
        },
    },
    {
        **_UNIVERSAL,
        "params": {
            "temporal_resol": "weekly",
            "ref_lag": 28,
            "training_days": 365,
            "lambda": 0.1,
            "lag_pad": 0,
            "smoothed_target": True,
            "gamma": 0.1,
            "lp_solver": "glpk",
            "genuine_training": "fallback",
        },
    },
]
