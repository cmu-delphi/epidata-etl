# ca/san_bernardino_ili

San Bernardino County Department of Public Health, influenza-like illness (ILI) surveillance
dashboard: https://sbcph.maps.arcgis.com/apps/dashboards/2ebca2289c3e422db7d17559f5479933

The dashboard's charts read public ArcGIS feature services under
`https://services7.arcgis.com/zaLZMEOGUnUT78nG/arcgis/rest/services/`. The pipeline queries layer 0
of each and archives every page of JSON unmodified.

| Frame | Service | Published as | Canonical measures |
|---|---|---|---|
| `hospital_daily` | `ReddiNet_Overall` | one row per hospital and day, 2022 on (18 hospitals) | `ed_visit_count`, `ili_ed_visit_count`, `ili_hosp_admission_count`; `facility`, `day` |
| `weekly_ed_pct` | `ReddiNet_PercSympto` | MMWR week by year columns, 2020 week 53 on | `ili_ed_visits_pct`; county `06071`, `week` |
| `weekly_hosp_pct` | `ReddiNet_PercHospital` | same shape | `ili_hosp_admission_ed_visits_pct`; county, `week` |
| `deaths_by_cause` | `ILIDeaths_ICDCodes` | month by cause of death, 2020 on | `covid_death_count`, `flu_death_count`, `pneumonia_death_count`, `other_cause_death_count`; county, `month` |
| `deaths_by_age` | `ILIDeaths_AgeCat` | month by cause and age group | the same measures with `stratum` `age=...` |

## Decisions and open questions

- **Weekly percentages are fractions upstream** (0.052); they are multiplied by 100.
- **Hospital counts are not summed to the county.** The hospitals reporting vary by day, so a sum
  would not be comparable from day to day. The county's own weekly percentages are loaded as published.
- **More than one poll on a hospital-day** (378 of 17,893 hospital-days on 2026-12-08, usually a
  07:30 and a 23:59 local poll with different counts): the latest poll is kept. Not confirmed with
  the county which one the dashboard uses.
- **`ili_hosp_admission_ed_visits_pct`** is assumed to be ILI hospitalizations as a share of ED
  visits (`Percent_Hosp` in the daily layer equals `Num_ILI_Hospitalizations / TotalNum_of_EDVisits`).
- **`Age_Cat = "0"`** in the deaths-by-age layer is not a labelled age group; those rows are left out.
- **Not loaded:** `CalREDIE` (one row per reported case, with age, race and sex: individual-level
  records, which we do not republish), `ILIDeaths_Sex2`, and the `PERCENT_` columns of the death layers.
- The week and month in progress are dropped (partial counts).
- `report_time` is the time of the pull; the layers carry no publication date.
