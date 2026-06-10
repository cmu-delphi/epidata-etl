library(DBI)
library(RPostgres)
library(data.table)

report_date <- as.Date("2025-09-24")
start_date  <- report_date - 26 * 7

con <- dbConnect(
  Postgres(),
  host = "data-postgres", port = 5432,
  dbname = "postgres", user = "postgres", password = "postgres"
)

q <- sprintf("
  WITH expanded AS (
    SELECT
      (time_value::date - ((EXTRACT(DOW FROM time_value)::int - 3 + 7) %% 7)) AS reference_date,
      geo_value,
      geo_type,
      value AS confirm,
      generate_series(
        report_ts_nominal_start::date
          + ((3 - EXTRACT(DOW FROM report_ts_nominal_start)::int + 7) %% 7),
        COALESCE(report_ts_nominal_end::date, '%s'::date)
          - ((EXTRACT(DOW FROM COALESCE(report_ts_nominal_end::date, '%s'::date))::int - 3 + 7) %% 7),
        INTERVAL '7 days'
      )::date AS report_date
    FROM nhsn_versioned.main
    WHERE signal = 'confirmed_admissions_covid_ew'
      AND geo_type = 'state'
      AND is_deleted = FALSE
      AND report_ts_nominal_start::date <= '%s'::date
      AND time_value::date BETWEEN '%s'::date AND '%s'::date
  )
  SELECT reference_date, report_date, geo_value, geo_type, confirm
  FROM expanded
  WHERE report_date BETWEEN '%s'::date AND '%s'::date
  ORDER BY geo_value, reference_date, report_date
",
  format(report_date), format(report_date),
  format(report_date),
  format(start_date), format(report_date),
  format(start_date), format(report_date)
)
tri <- setDT(dbGetQuery(con, q))
tri[, reference_date := as.Date(reference_date)]
tri[, report_date    := as.Date(report_date)]

for (g in c("al", "tx")) {
  geo <- tri[geo_value == g]
  ref_steps <- unique(as.integer(diff(sort(unique(geo$reference_date)))))
  rep_steps <- unique(as.integer(diff(sort(unique(geo$report_date)))))
  cat(sprintf(
    "%s: rows=%d  ref_steps=%s  rep_steps=%s\n  ref=[%s..%s]\n  rep=[%s..%s]\n",
    g, nrow(geo),
    paste(ref_steps, collapse = ","), paste(rep_steps, collapse = ","),
    min(geo$reference_date), max(geo$reference_date),
    min(geo$report_date),    max(geo$report_date)
  ))
}
