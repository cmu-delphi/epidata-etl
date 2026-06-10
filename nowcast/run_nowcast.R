library(DBI)
library(RPostgres)
library(delphiNowcasters)

report_date    <- as.Date(Sys.getenv("REPORT_DATE",     unset = "2025-09-24"))
signal         <- Sys.getenv("SIGNAL",         unset = "confirmed_admissions_covid_ew")
nowcast_schema <- Sys.getenv("NOWCAST_SCHEMA", unset = "nhsn_nowcast")
nowcast_table  <- Sys.getenv("NOWCAST_TABLE",  unset = "epinowcast")
lookback_weeks <- as.integer(Sys.getenv("LOOKBACK_WEEKS", unset = "26"))
fast_mode      <- nzchar(Sys.getenv("NOWCAST_FAST_MODE"))
start_date     <- report_date - lookback_weeks * 7

con <- dbConnect(
  Postgres(),
  host     = Sys.getenv("PGHOST",     unset = "data-postgres"),
  port     = as.integer(Sys.getenv("PGPORT", unset = "5432")),
  dbname   = Sys.getenv("PGDATABASE", unset = "postgres"),
  user     = Sys.getenv("PGUSER",     unset = "postgres"),
  password = Sys.getenv("PGPASSWORD", unset = "postgres")
)
on.exit(dbDisconnect(con))

triangle <- build_reporting_triangle(con, signal, report_date, start_date)

geos    <- unique(triangle$geo_value)
results <- data.table::rbindlist(lapply(geos, function(geo) {
  run_nowcast_for_geo(
    geo        = geo,
    data       = dplyr::filter(triangle, geo_value == geo),
    report_date = report_date,
    signal     = signal,
    fast_mode  = fast_mode
  )
}))

dbExecute(con, sprintf("CREATE SCHEMA IF NOT EXISTS %s", nowcast_schema))

dbExecute(con, sprintf(
  "CREATE TABLE IF NOT EXISTS %s.%s (
    origin_date     DATE             NOT NULL,
    target_end_date DATE             NOT NULL,
    horizon         INTEGER          NOT NULL,
    location        VARCHAR(255)     NOT NULL,
    target          VARCHAR(255)     NOT NULL,
    output_type     VARCHAR(50)      NOT NULL,
    output_type_id  VARCHAR(50),
    value           DOUBLE PRECISION,
    PRIMARY KEY (origin_date, target_end_date, location, target, output_type, output_type_id)
  )",
  nowcast_schema, nowcast_table
))

dbWriteTable(
  con,
  name  = Id(schema = nowcast_schema, table = nowcast_table),
  value = as.data.frame(results),
  append    = TRUE,
  overwrite = FALSE
)

cat(sprintf(
  "Wrote %d rows for %d geos as of %s\n",
  nrow(results), length(geos), report_date
))
