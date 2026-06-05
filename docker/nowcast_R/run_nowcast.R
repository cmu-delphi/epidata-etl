library(DBI)
library(RPostgres)
library(epinowcast)
library(data.table)

report_date <- as.Date(Sys.getenv("REPORT_DATE"))
signal <- Sys.getenv("SIGNAL")
nowcast_schema <- Sys.getenv("NOWCAST_SCHEMA")
nowcast_table <- Sys.getenv("NOWCAST_TABLE")

con <- dbConnect(
  Postgres(),
  host = Sys.getenv("PGHOST"),
  port = as.integer(Sys.getenv("PGPORT", "5432")),
  dbname = Sys.getenv("PGDATABASE"),
  user = Sys.getenv("PGUSER"),
  password = Sys.getenv("PGPASSWORD")
)
on.exit(dbDisconnect(con))

# Build the reporting triangle: one row per (reference_date, report_date, geo)
# showing the value as known at each historical reporting vintage.
triangle_query <- "
  SELECT
    time_value::date            AS reference_date,
    report_ts_nominal_start::date AS report_date,
    geo_value,
    geo_type,
    value                       AS confirm
  FROM nhsn_versioned.main
  WHERE signal = $1
    AND geo_type = 'state'
    AND is_deleted = FALSE
    AND report_ts_nominal_start::date <= $2
  ORDER BY geo_value, reference_date, report_date
"
triangle <- setDT(dbGetQuery(con, triangle_query, params = list(signal, report_date)))

# epinowcast expects reference_date and report_date as Date columns
triangle[, reference_date := as.Date(reference_date)]
triangle[, report_date := as.Date(report_date)]

run_nowcast_for_geo <- function(geo, data) {
  preprocessed <- enw_preprocess_data(
    data[, .(reference_date, report_date, confirm)],
    max_delay = as.integer(report_date - min(data$reference_date))
  )

  fit <- epinowcast(
    data = preprocessed,
    expectation = enw_expectation(~1, data = preprocessed),
    report = enw_report(~1, data = preprocessed),
    reference = enw_reference(~1, data = preprocessed),
    obs = enw_obs(family = "negbin", data = preprocessed),
    fit = enw_fit_opts(
      save_warmup = FALSE,
      pp = TRUE,
      chains = 2,
      iter_warmup = 500,
      iter_sampling = 500,
      show_messages = FALSE
    )
  )

  nowcast_summary <- summary(fit, probs = c(0.05, 0.20, 0.50, 0.80, 0.95))

  result <- data.table(
    reference_date = nowcast_summary$reference_date,
    report_date = report_date,
    geo_value = geo,
    geo_type = "state",
    signal = signal,
    mean = nowcast_summary$mean,
    sd = nowcast_summary$sd,
    q05 = nowcast_summary$q5,
    q20 = nowcast_summary$q20,
    q50 = nowcast_summary$q50,
    q80 = nowcast_summary$q80,
    q95 = nowcast_summary$q95
  )
  result
}

geos <- unique(triangle$geo_value)
results <- rbindlist(lapply(geos, function(geo) {
  run_nowcast_for_geo(geo, triangle[geo_value == geo])
}))

dbExecute(con, sprintf(
  "CREATE SCHEMA IF NOT EXISTS %s",
  nowcast_schema
))

dbExecute(con, sprintf(
  "CREATE TABLE IF NOT EXISTS %s.%s (
    reference_date  DATE             NOT NULL,
    report_date     DATE             NOT NULL,
    geo_value       VARCHAR(255)     NOT NULL,
    geo_type        VARCHAR(255)     NOT NULL,
    signal          VARCHAR(255)     NOT NULL,
    mean            DOUBLE PRECISION,
    sd              DOUBLE PRECISION,
    q05             DOUBLE PRECISION,
    q20             DOUBLE PRECISION,
    q50             DOUBLE PRECISION,
    q80             DOUBLE PRECISION,
    q95             DOUBLE PRECISION,
    PRIMARY KEY (reference_date, report_date, geo_value, geo_type, signal)
  )",
  nowcast_schema, nowcast_table
))

dbWriteTable(
  con,
  name = Id(schema = nowcast_schema, table = nowcast_table),
  value = as.data.frame(results),
  append = TRUE,
  overwrite = FALSE
)

cat(sprintf(
  "Wrote %d nowcast rows for %d geos as of %s\n",
  nrow(results), length(geos), report_date
))
