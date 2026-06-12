library(optparse)
library(delphiNowcasters)

option_list <- list(
  make_option("--model", type = "character", help = "Nowcasting model: epinowcast or delphirf"),
  make_option("--signal", type = "character", default = "confirmed_admissions_covid_ew"),
  make_option("--report-date", type = "character", default = "2025-09-24"),
  make_option("--lookback-weeks", type = "integer", default = 26L),
  make_option("--pipeline",
    type = "character", default = "nhsn",
    help = "Pipeline identifier; predictions land in <pipeline>_nowcasts schema"
  ),
  make_option("--probs",
    type = "character", default = "0.05,0.10,0.20,0.50,0.80,0.90,0.95",
    help = "Comma-separated quantile probabilities"
  ),
  # epinowcast-specific
  make_option("--chains", type = "integer", default = 2L),
  make_option("--iter-warmup", type = "integer", default = 500L),
  make_option("--iter-sampling", type = "integer", default = 500L),
  # delphirf-specific
  make_option("--ref-lag", type = "integer", default = 182L),
  make_option("--training-days", type = "integer", default = 365L),
  make_option("--lp-solver", type = "character", default = "glpk")
)

opts <- parse_args(OptionParser(
  option_list = option_list,
  usage = "Rscript run_nowcast.R --model <model> [options]",
  description = paste(
    "Run a nowcasting model against the NHSN versioned table and write",
    "hubverse-format output to Postgres.",
    "\n\nDB connection (PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD) is",
    "read from environment variables.",
    "\n\nModel-specific options:",
    "\n  epinowcast: --chains, --iter-warmup, --iter-sampling",
    "              (set NOWCAST_FAST_MODE=1 to override with minimal settings)",
    "\n  delphirf:   --ref-lag, --training-days, --lp-solver"
  )
))

model <- opts$model
signal <- opts$signal
report_date <- as.Date(opts$`report-date`)
pipeline <- opts$pipeline
probs <- as.numeric(strsplit(opts$probs, ",")[[1]])
fast_mode <- nzchar(Sys.getenv("NOWCAST_FAST_MODE"))

if (is.null(model)) stop("--model is required (epinowcast or delphirf)")

start_date <- if (model == "delphirf") {
  report_date - (opts$`training-days` + opts$`ref-lag`)
} else {
  report_date - opts$`lookback-weeks` * 7L
}

chains <- if (fast_mode) 1L else opts$chains
iter_warmup <- if (fast_mode) 200L else opts$`iter-warmup`
iter_sampling <- if (fast_mode) 200L else opts$`iter-sampling`

params <- if (model == "epinowcast") {
  list(
    chains        = chains,
    fast_mode     = fast_mode,
    iter_sampling = iter_sampling,
    iter_warmup   = iter_warmup,
    probs         = probs
  )
} else if (model == "delphirf") {
  list(
    fast_mode     = fast_mode,
    lp_solver     = opts$`lp-solver`,
    probs         = probs,
    ref_lag       = opts$`ref-lag`,
    training_days = opts$`training-days`
  )
} else {
  stop(sprintf("Unknown model: %s", model))
}

con <- pg_connect()
on.exit(DBI::dbDisconnect(con))

triangle <- build_reporting_triangle(con, signal, report_date, start_date)

artifact <- register_artifact(
  con, pipeline, model, signal, params, triangle,
  train_data_start = start_date,
  train_data_end = report_date
)

results <- if (model == "epinowcast") {
  run_epinowcast(
    data          = triangle,
    report_date   = report_date,
    signal        = signal,
    probs         = probs,
    fast_mode     = fast_mode,
    chains        = chains,
    iter_warmup   = iter_warmup,
    iter_sampling = iter_sampling
  )
} else {
  run_delphirf(
    data          = triangle,
    report_date   = report_date,
    signal        = signal,
    probs         = probs,
    ref_lag       = opts$`ref-lag`,
    training_days = opts$`training-days`,
    lp_solver     = opts$`lp-solver`
  )
}

DBI::dbExecute(con, sprintf(
  "DELETE FROM %s.%s WHERE origin_date = '%s' AND target = '%s'",
  artifact$schema, artifact$table, report_date, signal
))
DBI::dbWriteTable(
  con,
  name      = DBI::Id(schema = artifact$schema, table = artifact$table),
  value     = as.data.frame(results),
  append    = TRUE,
  overwrite = FALSE
)

cat(sprintf(
  "Wrote %d rows for %d geos as of %s [model=%s signal=%s artifact=%s]\n",
  nrow(results), length(unique(results$location)),
  report_date, model, signal, artifact$artifact_id
))
