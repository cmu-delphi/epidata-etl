# tx/bed_occupancy

Texas DSHS, hospital bed occupancy by Public Health Region: an Excel file published as an ArcGIS Online
item on DSHS's `txdshsea` account. One pull downloads the current file
([`a03802fa…`](https://txdshsea.maps.arcgis.com/sharing/rest/content/items/a03802fa906e4ebca163ae9bd217d686/data))
over plain HTTP and archives it unmodified. The weeks before it come from a frozen historical file kept
in this folder (below).

| Frame | File, sheet | Geography, period | Canonical measures |
|---|---|---|---|
| `bed_occupancy` | current file, `Data`; plus the historical file's `Data` appended | `state` `tx` and 8 `state_region`s, week, 2022-11-26 to 2024-05-04 and from 2024-11-02 | `icu_`, `inpatient_bed_occupancy_pct` (all patients); `covid_`, `flu_icu_`/`_inpatient_bed_occupancy_pct`; `rsv_icu_`/`_inpatient_bed_occupancy_pct` from 2024-11-02 only |

`bed_type` (`ICU`, `Inpatient`) is part of the measure name. `geo` `Statewide` becomes `tx` at `state`;
the regions keep DSHS's labels (`PHR 1`, `PHR 2/3`, `PHR 4/5N`, `PHR 6/5S`, `PHR 7`, `PHR 8`, `PHR 9/10`,
`PHR 11`) at `state_region`. `week_ending` is the Saturday ending the MMWR week and is used as is.

What DSHS says (the file's `Data Notes` sheet, the same in both files apart from RSV):

- Each `*_occ` is a percent of inpatient or ICU beds: the week's average number of patients (all
  patients, or those with laboratory-confirmed COVID-19, influenza or RSV, adult and pediatric) divided
  by the week's average number of beds.
- Modeled on CDC's hospital bed occupancy dashboard, from facilities' reports to NHSN. Not every Texas
  facility must report; psychiatric, rehabilitation and religious non-medical hospitals are excluded.
  These are NHSN data re-served, not an independent measurement.

## The historical file

DSHS's current file starts 2024-11-02. The earlier weeks are in a separate item on the same account,
"Hospital_Bed_Occupancy"
([`744cd865…`](https://txdshsea.maps.arcgis.com/sharing/rest/content/items/744cd86500b547d28c8a5cf0c7c38ba8/data)),
last modified 2025-02-11: 77 weeks, 2022-11-26 to 2024-05-11, same columns without `rsv_occ`.

- **It is kept in this folder** (`history_2022-11-26_2024-05-11.xlsx`, byte for byte as downloaded on
  2026-12-14) and read on every run, not downloaded. Every canonical file is a full snapshot, so the
  history has to be in each one; reading it from here keeps a pull at one request. If DSHS ever edits
  that item, replace the file by hand.
- **The week ending 2024-05-11 is dropped**: it is incomplete (14 of 18 rows, 22 of 42 values zero).
- **RSV has no rows before 2024-11-02**; nothing is filled in.
- **There is a gap** from 2024-05-18 to 2024-10-26: neither file has those weeks.
- Geo labels and measure names come out identical to the current file's, so the series join. The run
  fails if the current file ever reaches back into the historical weeks or the historical columns change.

## Decisions and open questions

- **`report_time` is the run date**, not the pull time (`report_time_is_pull_time` is not set).
- **No `dashboard_urls`** yet: the public dashboard page that shows these files has not been recorded.
- The `Data Notes` text is carried in the processed frame as `data_notes` but not loaded.
