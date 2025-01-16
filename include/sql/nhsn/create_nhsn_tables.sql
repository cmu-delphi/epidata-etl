CREATE SCHEMA if not exists nssp;


create table if not exists {{ params.table_name }}_{{ ds_nodash }}(
    week_end date,
    geography varchar(24),
    county varchar(54),
    ed_trends_covid text,
    ed_trends_influenza text,
    ed_trends_rsv text,
    hsa text,
    hsa_counties text,
    hsa_nci_id text,
    fips int,
    trend_source text,
    buildnumber text,
    percent_visits_combined float,
    percent_visits_covid float,
    percent_visits_influenza float,
    percent_visits_rsv float,
    percent_visits_smoothed float,
    percent_visits_smoothed_covid float,
    percent_visits_smoothed_1 float,
    percent_visits_smoothed_rsv float
);
