# laundry list of all of the options available for each nowcaster, so we can
# actually pass arguments through from airflow to the models
library(optparse)

option_list <- list(
  make_option("--model", type = "character", help = "Nowcasting model: epinowcast or delphirf"),
  make_option("--signal", type = "character", default = "confirmed_admissions_covid_ew"),
  make_option("--report-date", type = "character", default = "2025-09-24"),
  make_option("--lookback-weeks",
    type = "integer", default = 26L,
    help = "Training window size in weeks, for models without their own windowing logic"
  ),
  make_option("--pipeline",
    type = "character", default = "nhsn",
    help = "Pipeline identifier; predictions land in <pipeline>_nowcasts schema"
  ),
  make_option("--source",
    type = "character", default = NULL,
    help = "Source label stored in the registry (defaults to --pipeline if omitted)"
  ),
  make_option("--probs",
    type = "character", default = "0.05,0.10,0.20,0.50,0.80,0.90,0.95",
    help = "Comma-separated quantile probabilities"
  ),
  make_option("--skip-existing",
    action = "store_true", default = FALSE,
    help = "Exit successfully without fitting when predictions for this configuration and report date already exist"
  ),
  make_option("--geo-type",
    type = "character", default = "state",
    help = "Geo type to filter on (e.g. state, nation); must match geo_type column in versioned data"
  ),
  make_option("--params",
    type = "character", default = "{}",
    help = paste(
      "JSON object of model-specific keyword arguments, passed straight",
      "through to the model's run_<model>() function. See that function's",
      "docs for available parameters and defaults:",
      "\n    epinowcast: nowcast/delphi-api-nowcasters/R/model_epinowcast.R",
      "\n    delphirf:   nowcast/delphi-api-nowcasters/R/model_delphirf.R"
    )
  ),
  make_option("--versioned-schema",
    type = "character", default = "nhsn_versioned",
    help = "Schema containing the versioned signal table. Default 'nhsn_versioned'."
  ),
  make_option("--versioned-table",
    type = "character", default = "main",
    help = "Versioned signal table name. Default 'main'."
  ),
  make_option("--preferred-dow",
    type = "integer", default = 3L,
    help = paste(
      "Day of week (0=Sun ... 6=Sat) to prefer when resolving duplicate",
      "(reference_date, report_date, geo) cells in the reporting triangle.",
      "Default 3 (Wednesday), matching the NHSN preliminary release cadence."
    )
  ),
  make_option("--verbose",
    action = "store_true", default = FALSE,
    help = "Emit per-geo diagnostic messages (crossed quantiles, out-of-range predictions, etc.)"
  ),
  make_option("--exclude-dates",
    type = "character", default = "[]",
    help = paste(
      "JSON array of exclusion rules applied to time_value before model fitting.",
      "Each rule: {start, end, geo_type, geo_values} where start/end are inclusive",
      "ISO date strings and geo_type/geo_values are optional (null = all geos)."
    )
  )
)

opts <- parse_args(OptionParser(
  option_list = option_list,
  usage = "Rscript run_nowcast.R --model <model> [options]",
  description = paste(
    "Run a nowcasting model against the NHSN versioned table and write",
    "hubverse-format output to Postgres.",
    "\n\nDB connection (PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD) is",
    "read from environment variables."
  )
))
