"""Version of the nowcast model code, a member of the params of every nowcast config."""

# The version is in the params, so it is in the artifact ID, the registry params, and the config key.
# Increase it when a change in DelphiRF or delphiNowcasters changes the predictions.
# The configs then write to new artifacts, which the backfill DAG fills, and the
# artifacts of the previous version stay available for comparison until they are dropped.
#
# Configs without the key are version 1.
# 2: DelphiRF main (December 2026) and placeholder rows for reference dates that are not reported yet.
NOWCAST_MODEL_VERSION = 2
