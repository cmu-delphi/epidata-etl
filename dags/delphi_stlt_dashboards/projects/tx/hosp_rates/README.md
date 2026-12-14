# tx/hosp_rates

Texas DSHS, hospital admission rates by Public Health Region: an Excel file published as an ArcGIS
Online item on DSHS's `txdshsea` account. One pull downloads the current file
([`2fc09745…`](https://txdshsea.maps.arcgis.com/sharing/rest/content/items/2fc09745b2494178ae490f752f7c2dfb/data))
over plain HTTP and archives it unmodified. The weeks before it come from a frozen historical file kept
in this folder (below).

| Frame | File, sheet | Geography, period | Canonical measures |
|---|---|---|---|
| `hosp_rates` | current file, `Data`; plus the historical file's `Data` appended | `state` `tx` and 8 `state_region`s, week, 2022-11-26 to 2024-05-04 and from 2024-11-02 | `covid_`, `flu_hosp_admission_rate`; `rsv_hosp_admission_rate` from 2024-11-02 only |

`geo` `Statewide` becomes `tx` at `state`; the regions keep DSHS's labels (`PHR 1`, `PHR 2/3`,
`PHR 4/5N`, `PHR 6/5S`, `PHR 7`, `PHR 8`, `PHR 9/10`, `PHR 11`) at `state_region`. `week_ending` is the
Saturday ending the MMWR week and is used as is.

What DSHS says (the file's `Data Notes` sheet, the same in both files apart from RSV):

- Each `*_rate` is the week's total new hospital admissions of patients with COVID-19, influenza or RSV
  per 100,000 population.
- Modeled on CDC's severe viral respiratory illness dashboard, from facilities' reports to NHSN. Not
  every Texas facility must report; psychiatric, rehabilitation and religious non-medical hospitals are
  excluded. These are NHSN data re-served, not an independent measurement.

## The historical file

DSHS's current file starts 2024-11-02. The earlier weeks are in a separate item on the same account,
"COVID19_and_Influenza_Hospitalization_Rates"
([`3456b2c6…`](https://txdshsea.maps.arcgis.com/sharing/rest/content/items/3456b2c6e77a49d8a84634bbc5206fc5/data)),
last modified 2024-05-16: 77 weeks, 2022-11-26 to 2024-05-11, same columns without `rsv_rate`.

- **It is kept in this folder** (`history_2022-11-26_2024-05-11.xlsx`, byte for byte as downloaded on
  2026-12-14) and read on every run, not downloaded. Every canonical file is a full snapshot, so the
  history has to be in each one; reading it from here keeps a pull at one request. If DSHS ever edits
  that item, replace the file by hand.
- **The week ending 2024-05-11 is dropped**: it is incomplete (7 of 9 rows, every value zero).
- **RSV has no rows before 2024-11-02**; nothing is filled in.
- **There is a gap** from 2024-05-18 to 2024-10-26: neither file has those weeks.
- Geo labels and measure names come out identical to the current file's, so the series join. The run
  fails if the current file ever reaches back into the historical weeks or the historical columns change.

## Decisions and open questions

- **`report_time` is the run date**, not the pull time (`report_time_is_pull_time` is not set).
- **No `dashboard_urls`** yet: the public dashboard page that shows these files has not been recorded.
- The `Data Notes` text is carried in the processed frame as `data_notes` but not loaded.
