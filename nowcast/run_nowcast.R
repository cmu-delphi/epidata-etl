library(optparse)
# Loaded from source rather than library(delphiNowcasters) so a bind-mounted
# nowcast/ directory (see common-services.yaml's nowcast-docker service) is
# picked up without rebuilding the image; falls back to the image's baked-in
# copy when nothing is mounted over /app/delphi-api-nowcasters.
pkgload::load_all("/app/delphi-api-nowcasters", quiet = TRUE, export_all = FALSE)

option_list <- list(
  make_option("--model", type = "character", help = "Nowcasting model: epinowcast, delphirf, or autodelphirf"),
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
      "\n    delphirf:   nowcast/delphi-api-nowcasters/R/model_delphirf.R",
      "\n    autodelphirf: nowcast/delphi-api-nowcasters/R/model_autodelphirf.R"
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
  make_option("--fill-methods",
    type = "character", default = NULL,
    help = paste(
      "Comma-separated fill_method values to import (e.g. source,ave).",
      "Default: all rows. Use when a geo has more than one fill method."
    )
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

# Log container memory use and limit from the cgroup (v2, then v1). Peak includes
# forked workers and the page cache of files the container reads, which is what the
# OOM killer compares to the limit. Use it to size the pod; the last line before an
# OOM kill shows the stage.
log_memory <- function(stage) {
  cgroup_files <- list(
    c(
      current = "/sys/fs/cgroup/memory.current",
      peak = "/sys/fs/cgroup/memory.peak",
      limit = "/sys/fs/cgroup/memory.max"
    ),
    c(
      current = "/sys/fs/cgroup/memory/memory.usage_in_bytes",
      peak = "/sys/fs/cgroup/memory/memory.max_usage_in_bytes",
      limit = "/sys/fs/cgroup/memory/memory.limit_in_bytes"
    )
  )
  # cgroup v2 writes "max" for no limit; cgroup v1 writes a value near 2^63.
  read_mib <- function(path) {
    value <- readLines(path, n = 1L)
    if (value == "max" || as.numeric(value) >= 2^62) NA_real_ else as.numeric(value) / 2^20
  }
  for (paths in cgroup_files) {
    if (all(file.exists(paths))) {
      mib <- vapply(paths, read_mib, numeric(1))
      limit <- if (is.na(mib[["limit"]])) "unlimited" else sprintf("%.0f", mib[["limit"]])
      message(sprintf(
        "memory stage=%s current_mib=%.0f peak_mib=%.0f limit_mib=%s",
        stage, mib[["current"]], mib[["peak"]], limit
      ))
      return(invisible())
    }
  }
}

# Log container CPU use from the cgroup (v2 only) since the previous call: average
# cores used, the CPU limit, and the percent of wall time in which the limit stopped
# the container. A high throttled_pct means more CPU makes the stage faster; a low
# one means more CPU is not used.
log_cpu <- local({
  read_cpu_stat <- function() {
    path <- "/sys/fs/cgroup/cpu.stat"
    if (!file.exists(path)) {
      return(NULL)
    }
    fields <- strsplit(readLines(path), " ", fixed = TRUE)
    stats <- stats::setNames(
      as.numeric(vapply(fields, `[`, character(1), 2L)),
      vapply(fields, `[`, character(1), 1L)
    )
    c(stats[c("usage_usec", "throttled_usec")], wall_usec = as.numeric(Sys.time()) * 1e6)
  }
  previous <- read_cpu_stat()

  function(stage) {
    current <- read_cpu_stat()
    if (is.null(current)) {
      return(invisible())
    }
    delta <- current - previous
    previous <<- current
    # cpu.max is "<quota> <period>" in microseconds, with quota "max" for no limit.
    cpu_max <- strsplit(readLines("/sys/fs/cgroup/cpu.max", n = 1L), " ", fixed = TRUE)[[1]]
    limit <- if (cpu_max[1] == "max") "unlimited" else sprintf("%.2f", as.numeric(cpu_max[1]) / as.numeric(cpu_max[2]))
    message(sprintf(
      "cpu stage=%s cores_avg=%.2f limit=%s throttled_pct=%.0f",
      stage, delta[["usage_usec"]] / delta[["wall_usec"]], limit,
      100 * delta[["throttled_usec"]] / delta[["wall_usec"]]
    ))
  }
})

model <- opts$model
signal <- opts$signal
report_date <- as.Date(opts$`report-date`)
pipeline <- opts$pipeline
source <- opts$source %||% pipeline
probs <- as.numeric(strsplit(opts$probs, ",")[[1]])
model_params <- jsonlite::fromJSON(opts$params, simplifyVector = TRUE)
if (length(model_params) == 0) model_params <- list()

if (is.null(model)) stop("--model is required (epinowcast, delphirf, or autodelphirf)")

geo_types <- strsplit(opts$`geo-type`, ",")[[1]]
fill_methods <- if (is.null(opts$`fill-methods`)) NULL else strsplit(opts$`fill-methods`, ",")[[1]]

model_fn <- switch(model,
  epinowcast = run_epinowcast,
  delphirf   = run_delphirf,
  autodelphirf = run_autodelphirf,
  stop(sprintf("Unknown model: %s", model))
)

start_date <- if (model %in% c("delphirf", "autodelphirf")) {
  training_days <- model_params$training_days %||% 365L
  ref_lag <- model_params$ref_lag %||% 182L
  report_date - (training_days + ref_lag)
} else {
  report_date - opts$`lookback-weeks` * 7L
}

model_args <- utils::modifyList(
  list(probs = probs, preferred_dow = opts$`preferred-dow`),
  model_params
)

exogenous_signal_names <- model_params$exogenous_signals

exclusions <- jsonlite::fromJSON(opts$`exclude-dates`, simplifyVector = FALSE)

con <- pg_connect()
on.exit(DBI::dbDisconnect(con))

if (opts$`skip-existing` &&
    prediction_exists(con, pipeline, model, signal, model_args, exclusions, report_date, geo_types)) {
  cat(sprintf(
    "Predictions already exist [model=%s signal=%s report_date=%s]; skipping\n",
    model, signal, format(report_date)
  ))
  quit(save = "no", status = 0)
}

raw_data <- import_versioned_signal(
  con, signal, report_date, start_date, geo_types,
  versioned_schema = opts$`versioned-schema`,
  versioned_table = opts$`versioned-table`,
  exclusions = exclusions,
  fill_methods = fill_methods
)

aux_triangles <- if (!is.null(exogenous_signal_names)) {
  stats::setNames(
    lapply(exogenous_signal_names, function(sig) {
      import_versioned_signal(
        con, sig, report_date, start_date, geo_types,
        versioned_schema = opts$`versioned-schema`,
        versioned_table = opts$`versioned-table`,
        exclusions = exclusions,
        fill_methods = fill_methods
      )
    }),
    exogenous_signal_names
  )
} else {
  NULL
}
log_memory("import")
log_cpu("import")

artifact <- register_artifact(
  con, pipeline, model, signal, model_args, exclusions, raw_data,
  train_data_start = start_date,
  train_data_end = report_date,
  geo_types = geo_types,
  source = source,
  aux_data = aux_triangles
)
cat(sprintf("artifact_id=%s run_id=%s table=%s.%s\n",
            artifact$artifact_id, artifact$run_id, artifact$schema, artifact$table))

same_fit <- find_same_fit(con, artifact$run_id, model_args, report_date)
if (!is.null(same_fit)) {
  copied <- copy_predictions(con, artifact, same_fit, report_date, signal, geo_types)
  cat(sprintf(
    "Same training data and fit date as run_id=%g (report_date=%s); copied %d predictions instead of fitting\n",
    same_fit$run_id, format(same_fit$train_data_end), copied
  ))
  finish_artifact(con, artifact$run_id)
  quit(save = "no", status = 0)
}

results <- do.call(model_fn, c(
  list(data = raw_data, report_date = report_date, start_date = start_date,
       signal = signal, aux_triangles = aux_triangles, verbose = opts$verbose),
  model_args[names(model_args) != "exogenous_signals"]
))
log_memory("fit")
log_cpu("fit")
if (nrow(results) == 0) {
  message(sprintf(
    paste(
      "No predictions produced for any geo [model=%s signal=%s report_date=%s];",
      "skipping. The report date likely predates sufficient training history",
      "(versioned data starts %s; delphirf needs reference dates that are",
      "final, i.e. observed at least ref_lag days, within the training window)."
    ),
    model, signal, format(report_date), format(min(raw_data$report_ts_nominal_start))
  ))
  finish_artifact(con, artifact$run_id)
  quit(save = "no", status = 0)
}
results$run_id <- artifact$run_id

# Other geo groups of this configuration write to the same table, so delete
# only the rows of this group.
for (od in as.character(unique(results$report_time))) {
  DBI::dbExecute(con, sprintf(
    "DELETE FROM %s.%s WHERE report_time = $1 AND signal = $2 AND geo_type IN (%s)",
    artifact$schema, artifact$table, paste(DBI::dbQuoteString(con, geo_types), collapse = ", ")
  ), params = list(od, signal))
}
DBI::dbWriteTable(
  con,
  name      = DBI::Id(schema = artifact$schema, table = artifact$table),
  value     = as.data.frame(results),
  append    = TRUE,
  overwrite = FALSE
)

cat(sprintf(
  "Wrote %d rows for %d geos covering report_times [%s] [model=%s signal=%s artifact=%s]\n",
  nrow(results), length(unique(results$geo_value)),
  paste(sort(unique(as.character(results$report_time))), collapse = ", "),
  model, signal, artifact$artifact_id
))
finish_artifact(con, artifact$run_id)
log_memory("write")
log_cpu("write")
