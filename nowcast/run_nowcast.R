source("options.R")
# Loaded from source rather than library(delphiNowcasters) so a bind-mounted
# nowcast/ directory (see common-services.yaml's nowcast-docker service) is
# picked up without rebuilding the image; falls back to the image's baked-in
# copy when nothing is mounted over /app/delphi-api-nowcasters.
pkgload::load_all("/app/delphi-api-nowcasters", quiet = TRUE, export_all = FALSE)

model <- opts$model
signal <- opts$signal
report_date <- as.Date(opts$`report-date`)
pipeline <- opts$pipeline
source   <- opts$source %||% pipeline
probs <- as.numeric(strsplit(opts$probs, ",")[[1]])
model_params <- jsonlite::fromJSON(opts$params, simplifyVector = TRUE)
if (length(model_params) == 0) model_params <- list()

if (is.null(model)) stop("--model is required (epinowcast or delphirf)")

geo_types <- strsplit(opts$`geo-type`, ",")[[1]]

model_fn <- switch(model,
  epinowcast = run_epinowcast,
  delphirf   = run_delphirf,
  stop(sprintf("Unknown model: %s", model))
)

start_date <- if (model == "delphirf") {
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

load_training_data <- function(con, signal, report_date, start_date,
                              versioned_schema, versioned_table,
                              geo_types, exclusions, exogenous_signal_names) {
  raw_data <- import_versioned_signal(
    con, signal, report_date, start_date,
    versioned_schema = versioned_schema,
    versioned_table  = versioned_table,
    exclusions       = exclusions
  )
  raw_data <- raw_data[raw_data$geo_type %in% geo_types, ]

  aux_triangles <- if (!is.null(exogenous_signal_names)) {
    stats::setNames(
      lapply(exogenous_signal_names, function(sig) {
        aux_raw <- import_versioned_signal(
          con, sig, report_date, start_date,
          versioned_schema = versioned_schema,
          versioned_table  = versioned_table,
          exclusions       = exclusions
        )
        aux_raw[aux_raw$geo_type %in% geo_types, ]
      }),
      exogenous_signal_names
    )
  } else {
    NULL
  }

  list(raw_data = raw_data, aux_triangles = aux_triangles)
}

con <- pg_connect()
on.exit(DBI::dbDisconnect(con))

if (opts$`skip-existing` && prediction_exists(con, pipeline, model, signal, model_args, report_date)) {
  cat(sprintf(
    "Predictions already exist [model=%s signal=%s report_date=%s]; skipping\n",
    model, signal, format(report_date)
  ))
  quit(save = "no", status = 0)
}

exclusions <- jsonlite::fromJSON(opts$`exclude-dates`, simplifyVector = FALSE)

training_data <- load_training_data(
  con, signal, report_date, start_date,
  versioned_schema       = opts$`versioned-schema`,
  versioned_table        = opts$`versioned-table`,
  geo_types              = geo_types,
  exclusions             = exclusions,
  exogenous_signal_names = exogenous_signal_names
)
raw_data      <- training_data$raw_data
aux_triangles <- training_data$aux_triangles

artifact <- register_artifact(
  con, pipeline, model, signal, model_args, raw_data,
  train_data_start = start_date,
  train_data_end = report_date,
  exclusions = exclusions,
  source = source
)
cat(sprintf(
  "artifact_id=%s run_id=%s table=%s.%s\n",
  artifact$artifact_id, artifact$run_id, artifact$schema, artifact$table
))

refit_interval_days <- as.integer(Sys.getenv("NOWCAST_REFIT_INTERVAL_DAYS", unset = "28"))
cache <- resolve_model_cache(con, artifact, model, signal, source, report_date, refit_interval_days)
model_dir    <- cache$model_dir
train_models <- cache$train_models

delphirf_extra <- if (model == "delphirf") {
  # When using a cached model, pass the fitting run's date as training_end_date
  # so generate_filename constructs the exact existing filename rather than the
  # caching run's report_date (which no file will match).
  fitting_date <- if (!train_models && grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", basename(model_dir))) {
    basename(model_dir)
  } else {
    ""
  }
  list(model_save_dir = model_dir, train_models = train_models, training_end_date = fitting_date)
} else {
  list()
}

# Disconnect before model fitting: mclapply forks the process, and forked
# children inherit the open Postgres socket. When children exit, R's GC runs
# the RPostgres finalizer on the inherited connection, closing the shared
# socket and leaving the parent blocked on a dead connection.
on.exit(NULL)
DBI::dbDisconnect(con)
rm(con)

results <- do.call(model_fn, c(
  list(
    data = raw_data, report_date = report_date, start_date = start_date,
    signal = signal, aux_triangles = aux_triangles, verbose = opts$verbose
  ),
  delphirf_extra,
  model_args[names(model_args) != "exogenous_signals"]
))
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
  quit(save = "no", status = 0)
}
results$run_id <- artifact$run_id

con <- pg_connect()
on.exit(DBI::dbDisconnect(con))
DBI::dbBegin(con)
tryCatch({
  for (od in as.character(unique(results$origin_date))) {
    DBI::dbExecute(con, sprintf(
      "DELETE FROM %s.%s WHERE origin_date = '%s' AND target = '%s'",
      artifact$schema, artifact$table, od, signal
    ))
  }
  DBI::dbWriteTable(
    con,
    name      = DBI::Id(schema = artifact$schema, table = artifact$table),
    value     = as.data.frame(results),
    append    = TRUE,
    overwrite = FALSE
  )
  DBI::dbCommit(con)
}, error = function(err) {
  DBI::dbRollback(con)
  stop(err)
})

cat(sprintf(
  "Wrote %d rows for %d geos covering origin_dates [%s] [model=%s signal=%s artifact=%s]\n",
  nrow(results), length(unique(results$geo_value)),
  paste(sort(unique(as.character(results$origin_date))), collapse = ", "),
  model, signal, artifact$artifact_id
))

save_model_cache(con, artifact, pipeline, model, report_date, model_dir, train_models)
