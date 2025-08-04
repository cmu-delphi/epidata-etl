select
    case
        when coalesce(sub_region_2_code, "") = "" then sub_region_1_code
        when coalesce(sub_region_2_code, "") != "" then concat(sub_region_1_code, "-", sub_region_2_code)
    end as open_covid_region_code,
    date,
    {{ params.symptom_cols }}
from `bigquery-public-data.covid19_symptom_search.{{ params.table_suffix }}`
-- need the ti.xcom as taskflow api with query dates return as [XCOMArgs] and operator can't unwrap into the actual values
where timestamp(date) between timestamp("{{ ti.xcom_pull(task_ids="query_dates")['start_date'] }}")
      and timestamp("{{ ti.xcom_pull(task_ids="query_dates")['end_date'] }}") and
    country_region_code = "US"
