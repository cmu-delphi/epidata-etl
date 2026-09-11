# CDC NHSN Dataset Columns (ua7e-t2fy)

Source: https://data.cdc.gov/api/views/ua7e-t2fy.json
Total: 322 columns

---

## 1. Identifiers / Geography (2)

| fieldName        | name                   | description                       |
|------------------+------------------------+-----------------------------------|
| `weekendingdate` | Week Ending Date       | MMWR week end date                |
| `jurisdiction`   | Geographic aggregation | Name of country, region, or state |

---

## 2. Bed Capacity — Counts (6)

| fieldName          | name                               |
|--------------------+------------------------------------|
| `numinptbeds`      | Number of Inpatient Beds           |
| `numinptbedsadult` | Number of Adult Inpatient Beds     |
| `numinptbedsped`   | Number of Pediatric Inpatient Beds |
| `numicubeds`       | Number of ICU Beds                 |
| `numicubedsadult`  | Number of Adult ICU Beds           |
| `numicubedsped`    | Number of Pediatric ICU Beds       |

Captured for Wednesday of the reporting week.

---

## 3. Bed Occupancy — Counts (6)

| fieldName             | name                                        |
|-----------------------+---------------------------------------------|
| `numinptbedsocc`      | Number of Inpatient Beds Occupied           |
| `numinptbedsoccadult` | Number of Adult Inpatient Beds Occupied     |
| `numinptbedsoccped`   | Number of Pediatric Inpatient Beds Occupied |
| `numicubedsocc`       | Number of ICU Beds Occupied                 |
| `numicubedsoccadult`  | Number of Adult ICU Beds Occupied           |
| `numicubedsoccped`    | Number of Pediatric ICU Beds Occupied       |

Captured for Wednesday of the reporting week.

---

## 4. COVID-19 Current Census — Inpatient + ICU (9)

| fieldName                    | name                                                             |
|------------------------------+------------------------------------------------------------------|
| `numconfc19hosppatsadult`    | Number of Adult Patients Hospitalized with COVID-19              |
| `numconfc19hosppatsped`      | Number of Pediatric Patients Hospitalized with COVID-19          |
| `totalconfc19hosppats`       | Total Patients Hospitalized with COVID-19                        |
| `numconfc19icupatsadult`     | Number of Adult ICU Patients Hospitalized with COVID-19          |
| `numconfc19icupatsped`       | Number of Pediatric ICU Patients Hospitalized with COVID-19      |
| `totalconfc19icupats`        | Total ICU Patients Hospitalized with COVID-19                    |
| `pctconfc19hosppatsicu`      | Percent Hospitalized Patients with COVID-19 in the ICU           |
| `pctconfc19hosppatsicuadult` | Percent Hospitalized Adult Patients with COVID-19 in the ICU     |
| `pctconfc19hosppatsicuped`   | Percent Hospitalized Pediatric Patients with COVID-19 in the ICU |

Snapshot for Wednesday of the reporting week.

---

## 5. Influenza Current Census — Inpatient + ICU (9)

| fieldName                    | name                                                              |
|------------------------------+-------------------------------------------------------------------|
| `numconffluhosppatsadult`    | Number of Adult Patients Hospitalized with Influenza              |
| `numconffluhosppatsped`      | Number of Pediatric Patients Hospitalized with Influenza          |
| `totalconffluhosppats`       | Total Patients Hospitalized with Influenza                        |
| `numconffluicupatsadult`     | Number of Adult ICU Patients Hospitalized with Influenza          |
| `numconffluicupatsped`       | Number of Pediatric ICU Patients Hospitalized with Influenza      |
| `totalconffluicupats`        | Total ICU Patients Hospitalized with Influenza                    |
| `pctconffluhosppatsicu`      | Percent Hospitalized Patients with Influenza in the ICU           |
| `pctconffluhosppatsicuadult` | Percent Hospitalized Adult Patients with Influenza in the ICU     |
| `pctconffluhosppatsicuped`   | Percent Hospitalized Pediatric Patients with Influenza in the ICU |

Snapshot for Wednesday of the reporting week.

---

## 6. RSV Current Census — Inpatient + ICU (9)

| fieldName                    | name                                                        |
|------------------------------+-------------------------------------------------------------|
| `numconfrsvhosppatsadult`    | Number of Adult Patients Hospitalized with RSV              |
| `numconfrsvhosppatsped`      | Number of Pediatric Patients Hospitalized with RSV          |
| `totalconfrsvhosppats`       | Total Patients Hospitalized with RSV                        |
| `numconfrsvicupatsadult`     | Number of Adult ICU Patients Hospitalized with RSV          |
| `numconfrsvicupatsped`       | Number of Pediatric ICU Patients Hospitalized with RSV      |
| `totalconfrsvicupats`        | Total ICU Patients Hospitalized with RSV                    |
| `pctconfrsvhosppatsicu`      | Percent Hospitalized Patients with RSV in the ICU           |
| `pctconfrsvhosppatsicuadult` | Percent Hospitalized Adult Patients with RSV in the ICU     |
| `pctconfrsvhosppatsicuped`   | Percent Hospitalized Pediatric Patients with RSV in the ICU |

Snapshot for Wednesday of the reporting week.

---

## 7. COVID-19 New Admissions by Age (10)

Weekly counts (Sun–Sat).

| fieldName                     | name                                                |
|-------------------------------+-----------------------------------------------------|
| `numconfc19newadmped0to4`     | Number of Pediatric COVID-19 Admissions, 0–4 years  |
| `numconfc19newadmped5to17`    | Number of Pediatric COVID-19 Admissions, 5–17 years |
| `totalconfc19newadmped`       | Total Pediatric COVID-19 Admissions                 |
| `numconfc19newadmadult18to49` | Number of Adult COVID-19 Admissions, 18–49 years    |
| `numconfc19newadmadult50to64` | Number of Adult COVID-19 Admissions, 50–64 years    |
| `numconfc19newadmadult65to74` | Number of Adult COVID-19 Admissions, 65–74 years    |
| `numconfc19newadmadult75plus` | Number of Adult COVID-19 Admissions, 75+ years      |
| `totalconfc19newadmadult`     | Total Adult COVID-19 Admissions                     |
| `numconfc19newadmunk`         | Number of COVID-19 Admissions, Unknown Age          |
| `totalconfc19newadm`          | Total COVID-19 Admissions                           |

---

## 8. Influenza New Admissions by Age (10)

Weekly counts (Sun–Sat).

| fieldName                     | name                                                 |
|-------------------------------+------------------------------------------------------|
| `numconfflunewadmped0to4`     | Number of Pediatric Influenza Admissions, 0–4 years  |
| `numconfflunewadmped5to17`    | Number of Pediatric Influenza Admissions, 5–17 years |
| `totalconfflunewadmped`       | Total Pediatric Influenza Admissions                 |
| `numconfflunewadmadult18to49` | Number of Adult Influenza Admissions, 18–49 years    |
| `numconfflunewadmadult50to64` | Number of Adult Influenza Admissions, 50–64 years    |
| `numconfflunewadmadult65to74` | Number of Adult Influenza Admissions, 65–74 years    |
| `numconfflunewadmadult75plus` | Number of Adult Influenza Admissions, 75+ years      |
| `totalconfflunewadmadult`     | Total Adult Influenza Admissions                     |
| `numconfflunewadmunk`         | Number of Influenza Admissions, Unknown Age          |
| `totalconfflunewadm`          | Total Influenza Admissions                           |

---

## 9. RSV New Admissions by Age (10)

Weekly counts (Sun–Sat).

| fieldName                     | name                                           |
|-------------------------------+------------------------------------------------|
| `numconfrsvnewadmped0to4`     | Number of Pediatric RSV Admissions, 0–4 years  |
| `numconfrsvnewadmped5to17`    | Number of Pediatric RSV Admissions, 5–17 years |
| `totalconfrsvnewadmped`       | Total Pediatric RSV Admissions                 |
| `numconfrsvnewadmadult18to49` | Number of Adult RSV Admissions, 18–49 years    |
| `numconfrsvnewadmadult50to64` | Number of Adult RSV Admissions, 50–64 years    |
| `numconfrsvnewadmadult65to74` | Number of Adult RSV Admissions, 65–74 years    |
| `numconfrsvnewadmadult75plus` | Number of Adult RSV Admissions, 75+ years      |
| `totalconfrsvnewadmadult`     | Total Adult RSV Admissions                     |
| `numconfrsvnewadmunk`         | Number of RSV Admissions, Unknown Age          |
| `totalconfrsvnewadm`          | Total RSV Admissions                           |

---

## 10. Bed Occupancy — Percentage Rates (24)

| fieldName                 | name                                                            |
|---------------------------+-----------------------------------------------------------------|
| `pctinptbedsocc`          | Percent Inpatient Beds Occupied                                 |
| `pctinptbedsoccadult`     | Percent Adult Inpatient Beds Occupied                           |
| `pctinptbedsoccped`       | Percent Pediatric Inpatient Beds Occupied                       |
| `pcticubedsocc`           | Percent ICU Beds Occupied                                       |
| `pcticubedsoccadult`      | Percent Adult ICU Beds Occupied                                 |
| `pcticubedsoccped`        | Percent Pediatric ICU Beds Occupied                             |
| `pctconfc19inptbeds`      | Percent Inpatient Beds Occupied by COVID-19 Patients            |
| `pctconfc19inptbedsadult` | Percent Adult Inpatient Beds Occupied by COVID-19 Patients      |
| `pctconfc19inptbedsped`   | Percent Pediatric Inpatient Beds Occupied by COVID-19 Patients  |
| `pctconfc19icubeds`       | Percent ICU Beds Occupied by COVID-19 Patients                  |
| `pctconfc19icubedsadult`  | Percent Adult ICU Beds Occupied by COVID-19 Patients            |
| `pctconfc19icubedsped`    | Percent Pediatric ICU Beds Occupied by COVID-19 Patients        |
| `pctconffluinptbeds`      | Percent Inpatient Beds Occupied by Influenza Patients           |
| `pctconffluinptbedsadult` | Percent Adult Inpatient Beds Occupied by Influenza Patients     |
| `pctconffluinptbedsped`   | Percent Pediatric Inpatient Beds Occupied by Influenza Patients |
| `pctconffluicubeds`       | Percent ICU Beds Occupied by Influenza Patients                 |
| `pctconffluicubedsadult`  | Percent Adult ICU Beds Occupied by Influenza Patients           |
| `pctconffluicubedsped`    | Percent Pediatric ICU Beds Occupied by Influenza Patients       |
| `pctconfrsvinptbeds`      | Percent Inpatient Beds Occupied by RSV Patients                 |
| `pctconfrsvinptbedsadult` | Percent Adult Inpatient Beds Occupied by RSV Patients           |
| `pctconfrsvinptbedsped`   | Percent Pediatric Inpatient Beds Occupied by RSV Patients       |
| `pctconfrsvicubeds`       | Percent ICU Beds Occupied by RSV Patients                       |
| `pctconfrsvicubedsadult`  | Percent Adult ICU Beds Occupied by RSV Patients                 |
| `pctconfrsvicubedsped`    | Percent Pediatric ICU Beds Occupied by RSV Patients             |

---

## 11. Admissions Age-Mix Percentages (6)

| fieldName               | name                                   |
|-------------------------+----------------------------------------|
| `pctconfc19newadmadult` | Percent Adult COVID-19 Admissions      |
| `pctconfc19newadmped`   | Percent Pediatric COVID-19 Admissions  |
| `pctconfflunewadmadult` | Percent Adult Influenza Admissions     |
| `pctconfflunewadmped`   | Percent Pediatric Influenza Admissions |
| `pctconfrsvnewadmadult` | Percent Adult RSV Admissions           |
| `pctconfrsvnewadmped`   | Percent Pediatric RSV Admissions       |

---

## 12. Admissions per 100k Population (27)

| fieldName                            | name                                               |
|--------------------------------------+----------------------------------------------------|
| `numconfc19newadmped0to4per100k`     | Pediatric COVID-19 Admissions, 0–4 yrs, per 100k   |
| `numconfc19newadmped5to17per100k`    | Pediatric COVID-19 Admissions, 5–17 yrs, per 100k  |
| `totalconfc19newadmpedper100k`       | Total Pediatric COVID-19 Admissions per 100k       |
| `numconfc19newadmadult18to49per100k` | Adult COVID-19 Admissions, 18–49 yrs, per 100k     |
| `numconfc19newadmadult50to64per100k` | Adult COVID-19 Admissions, 50–64 yrs, per 100k     |
| `numconfc19newadmadult65to74per100k` | Adult COVID-19 Admissions, 65–74 yrs, per 100k     |
| `numconfc19newadmadult75plusper100k` | Adult COVID-19 Admissions, 75+ yrs, per 100k       |
| `totalconfc19newadmadultper100k`     | Total Adult COVID-19 Admissions per 100k           |
| `totalconfc19newadmper100k`          | Total COVID-19 Admissions per 100k                 |
| `numconfflunewadmped0to4per100k`     | Pediatric Influenza Admissions, 0–4 yrs, per 100k  |
| `numconfflunewadmped5to17per100k`    | Pediatric Influenza Admissions, 5–17 yrs, per 100k |
| `totalconfflunewadmpedper100k`       | Total Pediatric Influenza Admissions per 100k      |
| `numconfflunewadmadult18to49per100k` | Adult Influenza Admissions, 18–49 yrs, per 100k    |
| `numconfflunewadmadult50to64per100k` | Adult Influenza Admissions, 50–64 yrs, per 100k    |
| `numconfflunewadmadult65to74per100k` | Adult Influenza Admissions, 65–74 yrs, per 100k    |
| `numconfflunewadmadult75plusper100k` | Adult Influenza Admissions, 75+ yrs, per 100k      |
| `totalconfflunewadmadultper100k`     | Total Adult Influenza Admissions per 100k          |
| `totalconfflunewadmper100k`          | Total Influenza Admissions per 100k                |
| `numconfrsvnewadmped0to4per100k`     | Pediatric RSV Admissions, 0–4 yrs, per 100k        |
| `numconfrsvnewadmped5to17per100k`    | Pediatric RSV Admissions, 5–17 yrs, per 100k       |
| `totalconfrsvnewadmpedper100k`       | Total Pediatric RSV Admissions per 100k            |
| `numconfrsvnewadmadult18to49per100k` | Adult RSV Admissions, 18–49 yrs, per 100k          |
| `numconfrsvnewadmadult50to64per100k` | Adult RSV Admissions, 50–64 yrs, per 100k          |
| `numconfrsvnewadmadult65to74per100k` | Adult RSV Admissions, 65–74 yrs, per 100k          |
| `numconfrsvnewadmadult75plusper100k` | Adult RSV Admissions, 75+ yrs, per 100k            |
| `totalconfrsvnewadmadultper100k`     | Total Adult RSV Admissions per 100k                |
| `totalconfrsvnewadmper100k`          | Total RSV Admissions per 100k                      |

---

## 13. Week-over-Week Percent Change in Admissions (27)

| fieldName                           | name                                                               |
|-------------------------------------+--------------------------------------------------------------------|
| `numconfc19newadmped0to4pctchg`     | % Change Pediatric COVID-19 Admissions, 0–4 yrs, from Prior Week   |
| `numconfc19newadmped5to17pctchg`    | % Change Pediatric COVID-19 Admissions, 5–17 yrs, from Prior Week  |
| `totalconfc19newadmpedpctchg`       | % Change Total Pediatric COVID-19 Admissions from Prior Week       |
| `numconfc19newadmadult18to49pctchg` | % Change Adult COVID-19 Admissions, 18–49 yrs, from Prior Week     |
| `numconfc19newadmadult50to64pctchg` | % Change Adult COVID-19 Admissions, 50–64 yrs, from Prior Week     |
| `numconfc19newadmadult65to74pctchg` | % Change Adult COVID-19 Admissions, 65–74 yrs, from Prior Week     |
| `numconfc19newadmadult75pluspctchg` | % Change Adult COVID-19 Admissions, 75+ yrs, from Prior Week       |
| `totalconfc19newadmadultpctchg`     | % Change Total Adult COVID-19 Admissions from Prior Week           |
| `totalconfc19newadmpctchg`          | % Change Total COVID-19 Admissions from Prior Week                 |
| `numconfflunewadmped0to4pctchg`     | % Change Pediatric Influenza Admissions, 0–4 yrs, from Prior Week  |
| `numconfflunewadmped5to17pctchg`    | % Change Pediatric Influenza Admissions, 5–17 yrs, from Prior Week |
| `totalconfflunewadmpedpctchg`       | % Change Total Pediatric Influenza Admissions from Prior Week      |
| `numconfflunewadmadult18to49pctchg` | % Change Adult Influenza Admissions, 18–49 yrs, from Prior Week    |
| `numconfflunewadmadult50to64pctchg` | % Change Adult Influenza Admissions, 50–64 yrs, from Prior Week    |
| `numconfflunewadmadult65to74pctchg` | % Change Adult Influenza Admissions, 65–74 yrs, from Prior Week    |
| `numconfflunewadmadult75pluspctchg` | % Change Adult Influenza Admissions, 75+ yrs, from Prior Week      |
| `totalconfflunewadmadultpctchg`     | % Change Total Adult Influenza Admissions from Prior Week          |
| `totalconfflunewadmpctchg`          | % Change Total Influenza Admissions from Prior Week                |
| `numconfrsvnewadmped0to4pctchg`     | % Change Pediatric RSV Admissions, 0–4 yrs, from Prior Week        |
| `numconfrsvnewadmped5to17pctchg`    | % Change Pediatric RSV Admissions, 5–17 yrs, from Prior Week       |
| `totalconfrsvnewadmpedpctchg`       | % Change Total Pediatric RSV Admissions from Prior Week            |
| `numconfrsvnewadmadult18to49pctchg` | % Change Adult RSV Admissions, 18–49 yrs, from Prior Week          |
| `numconfrsvnewadmadult50to64pctchg` | % Change Adult RSV Admissions, 50–64 yrs, from Prior Week          |
| `numconfrsvnewadmadult65to74pctchg` | % Change Adult RSV Admissions, 65–74 yrs, from Prior Week          |
| `numconfrsvnewadmadult75pluspctchg` | % Change Adult RSV Admissions, 75+ yrs, from Prior Week            |
| `totalconfrsvnewadmadultpctchg`     | % Change Total Adult RSV Admissions from Prior Week                |
| `totalconfrsvnewadmpctchg`          | % Change Total RSV Admissions from Prior Week                      |

---

## 14. Hospital Reporting — N Hospitals Submitting (51)

Count of hospitals that submitted data for each metric.

| fieldName                           | name                                                               |
|-------------------------------------+--------------------------------------------------------------------|
| `numinptbedshosprep`                | N Hospitals Reporting Inpatient Beds                               |
| `numinptbedsocchosprep`             | N Hospitals Reporting Inpatient Beds Occupied                      |
| `numicubedshosprep`                 | N Hospitals Reporting ICU Beds                                     |
| `numicubedsocchosprep`              | N Hospitals Reporting ICU Beds Occupied                            |
| `totalconfc19hosppatshosprep`       | N Hospitals Reporting Total COVID-19 Inpatients                    |
| `totalconffluhosppatshosprep`       | N Hospitals Reporting Total Influenza Inpatients                   |
| `totalconfrsvhosppatshosprep`       | N Hospitals Reporting Total RSV Inpatients                         |
| `totalconfc19icupatshosprep`        | N Hospitals Reporting COVID-19 ICU Patients                        |
| `totalconffluicupatshosprep`        | N Hospitals Reporting Influenza ICU Patients                       |
| `totalconfrsvicupatshosprep`        | N Hospitals Reporting RSV ICU Patients                             |
| `totalconfc19newadmpedhosprep`      | N Hospitals Reporting Pediatric COVID-19 Admissions                |
| `totalconfc19newadmadulthosprep`    | N Hospitals Reporting Adult COVID-19 Admissions                    |
| `totalconfc19newadmhosprep`         | N Hospitals Reporting COVID-19 Admissions                          |
| `totalconfflunewadmpedhosprep`      | N Hospitals Reporting Pediatric Influenza Admissions               |
| `totalconfflunewadmadulthosprep`    | N Hospitals Reporting Adult Influenza Admissions                   |
| `totalconfflunewadmhosprep`         | N Hospitals Reporting Influenza Admissions                         |
| `totalconfrsvnewadmpedhosprep`      | N Hospitals Reporting Pediatric RSV Admissions                     |
| `totalconfrsvnewadmadulthosprep`    | N Hospitals Reporting Adult RSV Admissions                         |
| `totalconfrsvnewadmhosprep`         | N Hospitals Reporting RSV Admissions                               |
| `pctinptbedsocchosprep`             | N Hospitals Reporting % Inpatient Beds Occupied                    |
| `pcticubedsocchosprep`              | N Hospitals Reporting % ICU Beds Occupied                          |
| `pctconfc19inptbedshosprep`         | N Hospitals Reporting % Inpatient Beds Occ. by COVID-19            |
| `pctconffluinptbedshosprep`         | N Hospitals Reporting % Inpatient Beds Occ. by Influenza           |
| `pctconfrsvinptbedshosprep`         | N Hospitals Reporting % Inpatient Beds Occ. by RSV                 |
| `pctconfc19icubedshosprep`          | N Hospitals Reporting % ICU Beds Occ. by COVID-19                  |
| `pctconffluicubedshosprep`          | N Hospitals Reporting % ICU Beds Occ. by Influenza                 |
| `pctconfrsvicubedshosprep`          | N Hospitals Reporting % ICU Beds Occ. by RSV                       |
| `pctinptbedsoccadulthosprep`        | N Hospitals Reporting % Adult Inpatient Beds Occupied              |
| `pctinptbedsoccpedhosprep`          | N Hospitals Reporting % Pediatric Inpatient Beds Occupied          |
| `pcticubedsoccadulthosprep`         | N Hospitals Reporting % Adult ICU Beds Occupied                    |
| `pcticubedsoccpedhosprep`           | N Hospitals Reporting % Pediatric ICU Beds Occupied                |
| `pctconfc19inptbedsadulthosprep`    | N Hospitals Reporting % Adult Inpatient Beds Occ. by COVID-19      |
| `pctconfc19inptbedspedhosprep`      | N Hospitals Reporting % Pediatric Inpatient Beds Occ. by COVID-19  |
| `pctconfc19icubedsadulthosprep`     | N Hospitals Reporting % Adult ICU Beds Occ. by COVID-19            |
| `pctconfc19icubedspedhosprep`       | N Hospitals Reporting % Pediatric ICU Beds Occ. by COVID-19        |
| `pctconffluinptbedsadulthosprep`    | N Hospitals Reporting % Adult Inpatient Beds Occ. by Influenza     |
| `pctconffluinptbedspedhosprep`      | N Hospitals Reporting % Pediatric Inpatient Beds Occ. by Influenza |
| `pctconffluicubedsadulthosprep`     | N Hospitals Reporting % Adult ICU Beds Occ. by Influenza           |
| `pctconffluicubedspedhosprep`       | N Hospitals Reporting % Pediatric ICU Beds Occ. by Influenza       |
| `pctconfrsvinptbedsadulthosprep`    | N Hospitals Reporting % Adult Inpatient Beds Occ. by RSV           |
| `pctconfrsvinptbedspedhosprep`      | N Hospitals Reporting % Pediatric Inpatient Beds Occ. by RSV       |
| `pctconfrsvicubedsadulthosprep`     | N Hospitals Reporting % Adult ICU Beds Occ. by RSV                 |
| `pctconfrsvicubedspedhosprep`       | N Hospitals Reporting % Pediatric ICU Beds Occ. by RSV             |
| `pctconfc19hosppatsicuhosprep`      | N Hospitals Reporting % COVID-19 Inpatients in ICU                 |
| `pctconfc19hosppatsicuadulthosprep` | N Hospitals Reporting % Adult COVID-19 Inpatients in ICU           |
| `pctconfc19hosppatsicupedhosprep`   | N Hospitals Reporting % Pediatric COVID-19 Inpatients in ICU       |
| `pctconffluhosppatsicuhosprep`      | N Hospitals Reporting % Influenza Inpatients in ICU                |
| `pctconffluhosppatsicuadulthosprep` | N Hospitals Reporting % Adult Influenza Inpatients in ICU          |
| `pctconffluhosppatsicupedhosprep`   | N Hospitals Reporting % Pediatric Influenza Inpatients in ICU      |
| `pctconfrsvhosppatsicuhosprep`      | N Hospitals Reporting % RSV Inpatients in ICU                      |
| `pctconfrsvhosppatsicuadulthosprep` | N Hospitals Reporting % Adult RSV Inpatients in ICU                |
| `pctconfrsvhosppatsicupedhosprep`   | N Hospitals Reporting % Pediatric RSV Inpatients in ICU            |

---

## 15. Hospital Reporting Coverage — % of Total Hospitals (51)

| fieldName                               | name                                                               |
|-----------------------------------------+--------------------------------------------------------------------|
| `numinptbedsperchosprep`                | % Hospitals Reporting Inpatient Beds                               |
| `numinptbedsoccperchosprep`             | % Hospitals Reporting Inpatient Beds Occupied                      |
| `numicubedsperchosprep`                 | % Hospitals Reporting ICU Beds                                     |
| `numicubedsoccperchosprep`              | % Hospitals Reporting ICU Beds Occupied                            |
| `totalconfc19hosppatsperc`              | % Hospitals Reporting COVID-19 Inpatients                          |
| `totalconffluhosppatsperc`              | % Hospitals Reporting Influenza Inpatients                         |
| `totalconfrsvhosppatsperc`              | % Hospitals Reporting RSV Inpatients                               |
| `totalconfc19icupatsperchosprep`        | % Hospitals Reporting COVID-19 ICU Patients                        |
| `totalconffluicupatsperchosprep`        | % Hospitals Reporting Influenza ICU Patients                       |
| `totalconfrsvicupatsperchosprep`        | % Hospitals Reporting RSV ICU Patients                             |
| `totalconfc19newadmpedper`              | % Hospitals Reporting Pediatric COVID-19 Admissions                |
| `totalconfc19newadmadultp`              | % Hospitals Reporting Adult COVID-19 Admissions                    |
| `totalconfc19newadmperchosprep`         | % Hospitals Reporting COVID-19 Admissions                          |
| `totalconfflunewadmpedper`              | % Hospitals Reporting Pediatric Influenza Admissions               |
| `totalconfflunewadmadultp`              | % Hospitals Reporting Adult Influenza Admissions                   |
| `totalconfflunewadmperchosprep`         | % Hospitals Reporting Influenza Admissions                         |
| `totalconfrsvnewadmpedper`              | % Hospitals Reporting Pediatric RSV Admissions                     |
| `totalconfrsvnewadmadultp`              | % Hospitals Reporting Adult RSV Admissions                         |
| `totalconfrsvnewadmperchosprep`         | % Hospitals Reporting RSV Admissions                               |
| `pctinptbedsoccperchosprep`             | % Hospitals Reporting % Inpatient Beds Occupied                    |
| `pcticubedsoccperchosprep`              | % Hospitals Reporting % ICU Beds Occupied                          |
| `pctconfc19inptbedsperchosprep`         | % Hospitals Reporting % Inpatient Beds Occ. by COVID-19            |
| `pctconffluinptbedsperchosprep`         | % Hospitals Reporting % Inpatient Beds Occ. by Influenza           |
| `pctconfrsvinptbedsperchosprep`         | % Hospitals Reporting % Inpatient Beds Occ. by RSV                 |
| `pctconfc19icubedsperchosprep`          | % Hospitals Reporting % ICU Beds Occ. by COVID-19                  |
| `pctconffluicubedsperchosprep`          | % Hospitals Reporting % ICU Beds Occ. by Influenza                 |
| `pctconfrsvicubedsperchosprep`          | % Hospitals Reporting % ICU Beds Occ. by RSV                       |
| `pctinptbedsoccadultperchosprep`        | % Hospitals Reporting % Adult Inpatient Beds Occupied              |
| `pctinptbedsoccpedperchosprep`          | % Hospitals Reporting % Pediatric Inpatient Beds Occupied          |
| `pcticubedsoccadultperchosprep`         | % Hospitals Reporting % Adult ICU Beds Occupied                    |
| `pcticubedsoccpedperchosprep`           | % Hospitals Reporting % Pediatric ICU Beds Occupied                |
| `pctconfc19inptbedsadultperchosprep`    | % Hospitals Reporting % Adult Inpatient Beds Occ. by COVID-19      |
| `pctconfc19inptbedspedperchosprep`      | % Hospitals Reporting % Pediatric Inpatient Beds Occ. by COVID-19  |
| `pctconfc19icubedsadultperchosprep`     | % Hospitals Reporting % Adult ICU Beds Occ. by COVID-19            |
| `pctconfc19icubedspedperchosprep`       | % Hospitals Reporting % Pediatric ICU Beds Occ. by COVID-19        |
| `pctconffluinptbedsadultperchosprep`    | % Hospitals Reporting % Adult Inpatient Beds Occ. by Influenza     |
| `pctconffluinptbedspedperchosprep`      | % Hospitals Reporting % Pediatric Inpatient Beds Occ. by Influenza |
| `pctconffluicubedsadultperchosprep`     | % Hospitals Reporting % Adult ICU Beds Occ. by Influenza           |
| `pctconffluicubedspedperchosprep`       | % Hospitals Reporting % Pediatric ICU Beds Occ. by Influenza       |
| `pctconfrsvinptbedsadultperchosprep`    | % Hospitals Reporting % Adult Inpatient Beds Occ. by RSV           |
| `pctconfrsvinptbedspedperchosprep`      | % Hospitals Reporting % Pediatric Inpatient Beds Occ. by RSV       |
| `pctconfrsvicubedsadultperchosprep`     | % Hospitals Reporting % Adult ICU Beds Occ. by RSV                 |
| `pctconfrsvicubedspedperchosprep`       | % Hospitals Reporting % Pediatric ICU Beds Occ. by RSV             |
| `pctconfc19hosppatsicuperchosprep`      | % Hospitals Reporting % COVID-19 Inpatients in ICU                 |
| `pctconfc19hosppatsicuadultperchosprep` | % Hospitals Reporting % Adult COVID-19 Inpatients in ICU           |
| `pctconfc19hosppatsicupedperchosprep`   | % Hospitals Reporting % Pediatric COVID-19 Inpatients in ICU       |
| `pctconffluhosppatsicuperchosprep`      | % Hospitals Reporting % Influenza Inpatients in ICU                |
| `pctconffluhosppatsicuadultperchosprep` | % Hospitals Reporting % Adult Influenza Inpatients in ICU          |
| `pctconffluhosppatsicupedperchosprep`   | % Hospitals Reporting % Pediatric Influenza Inpatients in ICU      |
| `pctconfrsvhosppatsicuperchosprep`      | % Hospitals Reporting % RSV Inpatients in ICU                      |
| `pctconfrsvhosppatsicuadultperchosprep` | % Hospitals Reporting % Adult RSV Inpatients in ICU                |
| `pctconfrsvhosppatsicupedperchosprep`   | % Hospitals Reporting % Pediatric RSV Inpatients in ICU            |

---

## 16. Week-over-Week Absolute Change in % Hospitals Reporting — Aggregate (27)

| fieldName                        | name                                                                                    |
|----------------------------------+-----------------------------------------------------------------------------------------|
| `numinptbedsperchosprepabschg`   | Abs. Change in % Hospitals Reporting Inpatient Beds from Prior Week                     |
| `numinptbedsoccperchospre`       | Abs. Change in % Hospitals Reporting Inpatient Beds Occupied from Prior Week            |
| `numicubedsperchosprepabschg`    | Abs. Change in % Hospitals Reporting ICU Beds from Prior Week                           |
| `numicubedsoccperchosprepabschg` | Abs. Change in % Hospitals Reporting ICU Beds Occupied from Prior Week                  |
| `totalconfc19hosppatsperc_1`     | Abs. Change in % Hospitals Reporting COVID-19 Inpatients from Prior Week                |
| `totalconffluhosppatsperc_1`     | Abs. Change in % Hospitals Reporting Influenza Inpatients from Prior Week               |
| `totalconfrsvhosppatsperc_1`     | Abs. Change in % Hospitals Reporting RSV Inpatients from Prior Week                     |
| `totalconfc19icupatsperch`       | Abs. Change in % Hospitals Reporting COVID-19 ICU Patients from Prior Week              |
| `totalconffluicupatsperch`       | Abs. Change in % Hospitals Reporting Influenza ICU Patients from Prior Week             |
| `totalconfrsvicupatsperch`       | Abs. Change in % Hospitals Reporting RSV ICU Patients from Prior Week                   |
| `totalconfc19newadmpedper_1`     | Abs. Change in % Hospitals Reporting Pediatric COVID-19 Admissions from Prior Week      |
| `totalconfc19newadmadultp_1`     | Abs. Change in % Hospitals Reporting Adult COVID-19 Admissions from Prior Week          |
| `totalconfc19newadmpercho`       | Abs. Change in % Hospitals Reporting COVID-19 Admissions from Prior Week                |
| `totalconfflunewadmpedper_1`     | Abs. Change in % Hospitals Reporting Pediatric Influenza Admissions from Prior Week     |
| `totalconfflunewadmadultp_1`     | Abs. Change in % Hospitals Reporting Adult Influenza Admissions from Prior Week         |
| `totalconfflunewadmpercho`       | Abs. Change in % Hospitals Reporting Influenza Admissions from Prior Week               |
| `totalconfrsvnewadmpedper_1`     | Abs. Change in % Hospitals Reporting Pediatric RSV Admissions from Prior Week           |
| `totalconfrsvnewadmadultp_1`     | Abs. Change in % Hospitals Reporting Adult RSV Admissions from Prior Week               |
| `totalconfrsvnewadmpercho`       | Abs. Change in % Hospitals Reporting RSV Admissions from Prior Week                     |
| `pctinptbedsoccperchospre`       | Abs. Change in % Hospitals Reporting % Inpatient Beds Occupied from Prior Week          |
| `pcticubedsoccperchosprepabschg` | Abs. Change in % Hospitals Reporting % ICU Beds Occupied from Prior Week                |
| `pctconfc19inptbedspercho`       | Abs. Change in % Hospitals Reporting % Inpatient Beds Occ. by COVID-19 from Prior Week  |
| `pctconffluinptbedspercho`       | Abs. Change in % Hospitals Reporting % Inpatient Beds Occ. by Influenza from Prior Week |
| `pctconfrsvinptbedspercho`       | Abs. Change in % Hospitals Reporting % Inpatient Beds Occ. by RSV from Prior Week       |
| `pctconfc19icubedsperchos`       | Abs. Change in % Hospitals Reporting % ICU Beds Occ. by COVID-19 from Prior Week        |
| `pctconffluicubedsperchos`       | Abs. Change in % Hospitals Reporting % ICU Beds Occ. by Influenza from Prior Week       |
| `pctconfrsvicubedsperchos`       | Abs. Change in % Hospitals Reporting % ICU Beds Occ. by RSV from Prior Week             |

---

## 17. Week-over-Week Absolute Change in % Hospitals Reporting — Age-Stratified Bed Metrics (25)

| fieldName                                     | name                                                                                              |
|-----------------------------------------------+---------------------------------------------------------------------------------------------------|
| `pctinptbedsoccadultperchosprepabschg`        | Abs. Change in % Hospitals Reporting % Adult Inpatient Beds Occupied from Prior Week              |
| `pctinptbedsoccpedperchosprepabschg`          | Abs. Change in % Hospitals Reporting % Pediatric Inpatient Beds Occupied from Prior Week          |
| `pcticubedsoccadultperchosprepabschg`         | Abs. Change in % Hospitals Reporting % Adult ICU Beds Occupied from Prior Week                    |
| `pcticubedsoccpedperchosprepabschg`           | Abs. Change in % Hospitals Reporting % Pediatric ICU Beds Occupied from Prior Week                |
| `pctconfc19inptbedsadultperchosprepabschg`    | Abs. Change in % Hospitals Reporting % Adult Inpatient Beds Occ. by COVID-19 from Prior Week      |
| `pctconfc19inptbedspedperchosprepabschg`      | Abs. Change in % Hospitals Reporting % Pediatric Inpatient Beds Occ. by COVID-19 from Prior Week  |
| `pctconfc19icubedsadultperchosprepabschg`     | Abs. Change in % Hospitals Reporting % Adult ICU Beds Occ. by COVID-19 from Prior Week            |
| `pctconfc19icubedspedperchosprepabschg`       | Abs. Change in % Hospitals Reporting % Pediatric ICU Beds Occ. by COVID-19 from Prior Week        |
| `pctconffluinptbedsadultperchosprepabschg`    | Abs. Change in % Hospitals Reporting % Adult Inpatient Beds Occ. by Influenza from Prior Week     |
| `pctconffluinptbedspedperchosprepabschg`      | Abs. Change in % Hospitals Reporting % Pediatric Inpatient Beds Occ. by Influenza from Prior Week |
| `pctconffluicubedsadultperchosprepabschg`     | Abs. Change in % Hospitals Reporting % Adult ICU Beds Occ. by Influenza from Prior Week           |
| `pctconffluicubedspedperchosprepabschg`       | Abs. Change in % Hospitals Reporting % Pediatric ICU Beds Occ. by Influenza from Prior Week       |
| `pctconfrsvinptbedsadultperchosprepabschg`    | Abs. Change in % Hospitals Reporting % Adult Inpatient Beds Occ. by RSV from Prior Week           |
| `pctconfrsvinptbedspedperchosprepabschg`      | Abs. Change in % Hospitals Reporting % Pediatric Inpatient Beds Occ. by RSV from Prior Week       |
| `pctconfrsvicubedsadultperchosprepabschg`     | Abs. Change in % Hospitals Reporting % Adult ICU Beds Occ. by RSV from Prior Week                 |
| `pctconfrsvicubedspedperchosprepabschg`       | Abs. Change in % Hospitals Reporting % Pediatric ICU Beds Occ. by RSV from Prior Week             |
| `pctconfc19hosppatsicuperchosprepabschg`      | Abs. Change in % Hospitals Reporting % COVID-19 Inpatients in ICU from Prior Week                 |
| `pctconfc19hosppatsicuadultperchosprepabschg` | Abs. Change in % Hospitals Reporting % Adult COVID-19 Inpatients in ICU from Prior Week           |
| `pctconfc19hosppatsicupedperchosprepabschg`   | Abs. Change in % Hospitals Reporting % Pediatric COVID-19 Inpatients in ICU from Prior Week       |
| `pctconffluhosppatsicuperchosprepabschg`      | Abs. Change in % Hospitals Reporting % Influenza Inpatients in ICU from Prior Week                |
| `pctconffluhosppatsicuadultperchosprepabschg` | Abs. Change in % Hospitals Reporting % Adult Influenza Inpatients in ICU from Prior Week          |
| `pctconffluhosppatsicupedperchosprepabschg`   | Abs. Change in % Hospitals Reporting % Pediatric Influenza Inpatients in ICU from Prior Week      |
| `pctconfrsvhosppatsicuperchosprepabschg`      | Abs. Change in % Hospitals Reporting % RSV Inpatients in ICU from Prior Week                      |
| `pctconfrsvhosppatsicuadultperchosprepabschg` | Abs. Change in % Hospitals Reporting % Adult RSV Inpatients in ICU from Prior Week                |
| `pctconfrsvhosppatsicupedperchosprepabschg`   | Abs. Change in % Hospitals Reporting % Pediatric RSV Inpatients in ICU from Prior Week            |

---

## 18. Reporting Threshold Binary Flags (6)

Binary indicator: 1 if the jurisdiction meets the threshold, 0 otherwise.

| fieldName                                 | name                                                           |
|-------------------------------------------+----------------------------------------------------------------|
| `totalconfc19newadmperchosprepabove80pct` | % Hospitals Reporting Total New COVID-19 Admissions Above 80%  |
| `totalconfc19newadmperchosprepabove90pct` | % Hospitals Reporting Total New COVID-19 Admissions Above 90%  |
| `totalconfflunewadmperchosprepabove80pct` | % Hospitals Reporting Total New Influenza Admissions Above 80% |
| `totalconfflunewadmperchosprepabove90pct` | % Hospitals Reporting Total New Influenza Admissions Above 90% |
| `totalconfrsvnewadmperchosprepabove80pct` | % Hospitals Reporting Total New RSV Admissions Above 80%       |
| `totalconfrsvnewadmperchosprepabove90pct` | % Hospitals Reporting Total New RSV Admissions Above 90%       |

---

## 19. Season / Cumulative Totals (5)

| fieldName                                 | name                                                                                      | description                                                 |
|-------------------------------------------+-------------------------------------------------------------------------------------------+-------------------------------------------------------------|
| `respseason`                              | Respiratory Virus Season                                                                  | Season label (epi week 40 of year N to week 39 of year N+1) |
| `totalconfc19newadmcumulativeseasonalsum` | Cumulative Seasonal Total Confirmed New COVID-19 Admissions                               | Season-to-date sum                                          |
| `totalconfflunewadmcumulativeseasonalsum` | Cumulative Seasonal Total Confirmed New Influenza Admissions                              | Season-to-date sum                                          |
| `totalconfrsvnewadmcumulativeseasonalsum` | Cumulative Seasonal Total Confirmed New RSV Admissions                                    | Season-to-date sum                                          |
| `totalconfnewadmcumulativeseasonalsum`    | Cumulative Seasonal Total Confirmed New Respiratory Admissions (COVID-19, Influenza, RSV) | Season-to-date sum across all three pathogens               |

---

## Group Summary

| #  | Group                                                 | Count   |
|----|-------------------------------------------------------|---------|
| 1  | Identifiers / Geography                               | 2       |
| 2  | Bed Capacity — Counts                                 | 6       |
| 3  | Bed Occupancy — Counts                                | 6       |
| 4  | COVID-19 Current Census                               | 9       |
| 5  | Influenza Current Census                              | 9       |
| 6  | RSV Current Census                                    | 9       |
| 7  | COVID-19 New Admissions by Age                        | 10      |
| 8  | Influenza New Admissions by Age                       | 10      |
| 9  | RSV New Admissions by Age                             | 10      |
| 10 | Bed Occupancy — Percentage Rates                      | 24      |
| 11 | Admissions Age-Mix Percentages                        | 6       |
| 12 | Admissions per 100k Population                        | 27      |
| 13 | Week-over-Week % Change in Admissions                 | 27      |
| 14 | Hospital Reporting — N Hospitals Submitting           | 51      |
| 15 | Hospital Reporting Coverage — % of Total Hospitals    | 51      |
| 16 | WoW Abs. Change in % Hosp. Reporting — Aggregate      | 27      |
| 17 | WoW Abs. Change in % Hosp. Reporting — Age-Stratified | 25      |
| 18 | Reporting Threshold Binary Flags                      | 6       |
| 19 | Season / Cumulative Totals                            | 5       |
|    | **Total**                                             | **322** |
