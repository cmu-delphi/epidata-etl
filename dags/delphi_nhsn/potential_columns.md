# CDC NHSN Dataset Columns (ua7e-t2fy)

Source: https://data.cdc.gov/api/views/ua7e-t2fy.json
Total: 322 columns

---

## 1. Identifiers / Geography (2)

| fieldName        | name                   | description                       | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|------------------+------------------------+-----------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `weekendingdate` | Week Ending Date       | MMWR week end date                |       |        |           |           |           |           |       |        |           |           |           |           |
| `jurisdiction`   | Geographic aggregation | Name of country, region, or state |       |        |           |           |           |           |       |        |           |           |           |           |

---

## 2. Bed Capacity — Counts (6)

| fieldName          | name                               | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|--------------------+------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numinptbeds`      | Number of Inpatient Beds           | 7     | 2947   | 1.038e+04 | 3.126e+04 | 2.503e+04 | 8.33e+05  | 7     | 2947   | 1.038e+04 | 3.126e+04 | 2.503e+04 | 8.33e+05  |
| `numinptbedsadult` | Number of Adult Inpatient Beds     | 3     | 2620   | 9318      | 2.798e+04 | 21879     | 7.449e+05 | 3     | 2620   | 9318      | 2.798e+04 | 21879     | 7.449e+05 |
| `numinptbedsped`   | Number of Pediatric Inpatient Beds | 0     | 262    | 708.6     | 2349      | 1957      | 86735     | 0     | 262    | 708.6     | 2349      | 1957      | 86735     |
| `numicubeds`       | Number of ICU Beds                 | 0     | 495    | 1571      | 4698      | 3776      | 1.282e+05 | 0     | 495    | 1571      | 4698      | 3776      | 1.282e+05 |
| `numicubedsadult`  | Number of Adult ICU Beds           | 0     | 322.4  | 1193      | 3507      | 2754      | 9.972e+04 | 0     | 322.4  | 1193      | 3507      | 2754      | 9.972e+04 |
| `numicubedsped`    | Number of Pediatric ICU Beds       | 0     | 61     | 179.9     | 793.7     | 598       | 32220     | 0     | 61     | 179.9     | 793.7     | 598       | 32220     |

Captured for Wednesday of the reporting week.

---

## 3. Bed Occupancy — Counts (6)

| fieldName             | name                                        | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-----------------------+---------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numinptbedsocc`      | Number of Inpatient Beds Occupied           | 0.29  | 2225   | 7849      | 2.317e+04 | 1.79e+04  | 5.884e+05 | 0.29  | 2225   | 7849      | 2.317e+04 | 1.79e+04  | 5.884e+05 |
| `numinptbedsoccadult` | Number of Adult Inpatient Beds Occupied     | 0.29  | 1957   | 7186      | 2.11e+04  | 1.626e+04 | 6.045e+05 | 0.29  | 1957   | 7186      | 2.11e+04  | 1.626e+04 | 6.045e+05 |
| `numinptbedsoccped`   | Number of Pediatric Inpatient Beds Occupied | 0     | 159.3  | 416.9     | 1481      | 1240      | 54418     | 0     | 159.3  | 416.9     | 1481      | 1240      | 54418     |
| `numicubedsocc`       | Number of ICU Beds Occupied                 | 0     | 321.5  | 1106      | 3333      | 2560      | 9.586e+04 | 0     | 321.5  | 1106      | 3333      | 2560      | 9.586e+04 |
| `numicubedsoccadult`  | Number of Adult ICU Beds Occupied           | 0     | 240.2  | 838.8     | 2560      | 1973      | 7.862e+04 | 0     | 240.2  | 838.8     | 2560      | 1973      | 7.862e+04 |
| `numicubedsoccped`    | Number of Pediatric ICU Beds Occupied       | 0     | 35     | 116.3     | 521.1     | 404       | 21091     | 0     | 35     | 116.3     | 521.1     | 404       | 21091     |

Captured for Wednesday of the reporting week.

---

## 4. COVID-19 Current Census — Inpatient + ICU (9)

| fieldName                    | name                                                             | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|------------------------------+------------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numconfc19hosppatsadult`    | Number of Adult Patients Hospitalized with COVID-19              | 0     | 45     | 173.3     | 1171      | 656.7     | 1.486e+05 | 0     | 45     | 173.3     | 1171      | 656.7     | 1.486e+05 |
| `numconfc19hosppatsped`      | Number of Pediatric Patients Hospitalized with COVID-19          | 0     | 1.14   | 5         | 25.07     | 17        | 3652      | 0     | 1.14   | 5         | 25.07     | 17        | 3652      |
| `totalconfc19hosppats`       | Total Patients Hospitalized with COVID-19                        | 0     | 47     | 180       | 1196      | 675.3     | 1.523e+05 | 0     | 47     | 180       | 1196      | 675.3     | 1.523e+05 |
| `numconfc19icupatsadult`     | Number of Adult ICU Patients Hospitalized with COVID-19          | 0     | 5.86   | 26.71     | 249.9     | 117.1     | 3.231e+04 | 0     | 5.86   | 26.71     | 249.9     | 117.1     | 3.231e+04 |
| `numconfc19icupatsped`       | Number of Pediatric ICU Patients Hospitalized with COVID-19      | -1    | 0      | 1         | 5.061     | 3.57      | 561       | -1    | 0      | 1         | 5.061     | 3.57      | 561       |
| `totalconfc19icupats`        | Total ICU Patients Hospitalized with COVID-19                    | 0     | 6      | 28.14     | 254       | 121.9     | 3.231e+04 | 0     | 6      | 28.14     | 254       | 121.9     | 3.231e+04 |
| `pctconfc19hosppatsicu`      | Percent Hospitalized Patients with COVID-19 in the ICU           | 0     | 11.11  | 15.05     | 17.09     | 22.2      | 450       | 0     | 11.11  | 15.05     | 17.09     | 22.2      | 450       |
| `pctconfc19hosppatsicuadult` | Percent Hospitalized Adult Patients with COVID-19 in the ICU     | 0     | 10.72  | 14.57     | 16.84     | 22.13     | 450       | 0     | 10.72  | 14.57     | 16.84     | 22.13     | 450       |
| `pctconfc19hosppatsicuped`   | Percent Hospitalized Pediatric Patients with COVID-19 in the ICU | -700  | 2.33   | 19.51     | 27.92     | 33.33     | 5809      | -700  | 2.33   | 19.51     | 27.92     | 33.33     | 5809      |

Snapshot for Wednesday of the reporting week.

---

## 5. Influenza Current Census — Inpatient + ICU (9)

| fieldName                    | name                                                              | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|------------------------------+-------------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numconffluhosppatsadult`    | Number of Adult Patients Hospitalized with Influenza              | 0     | 1      | 13        | 214.7     | 87        | 34684     | 0     | 1      | 13        | 214.7     | 87        | 34684     |
| `numconffluhosppatsped`      | Number of Pediatric Patients Hospitalized with Influenza          | 0     | 0      | 1         | 17.82     | 9         | 2327      | 0     | 0      | 1         | 17.82     | 9         | 2327      |
| `totalconffluhosppats`       | Total Patients Hospitalized with Influenza                        | 0     | 2.14   | 14        | 158.9     | 68        | 37011     | 0     | 2.14   | 14        | 158.9     | 68        | 37011     |
| `numconffluicupatsadult`     | Number of Adult ICU Patients Hospitalized with Influenza          | 0     | 0      | 2         | 33.83     | 13        | 5431      | 0     | 0      | 2         | 33.83     | 13        | 5431      |
| `numconffluicupatsped`       | Number of Pediatric ICU Patients Hospitalized with Influenza      | 0     | 0      | 0         | 4.145     | 2         | 526       | 0     | 0      | 0         | 4.145     | 2         | 526       |
| `totalconffluicupats`        | Total ICU Patients Hospitalized with Influenza                    | 0     | 0      | 2         | 25.66     | 10        | 5939      | 0     | 0      | 2         | 25.66     | 10        | 5939      |
| `pctconffluhosppatsicu`      | Percent Hospitalized Patients with Influenza in the ICU           | 0     | 6.25   | 13.73     | 15.53     | 19.9      | 400       | 0     | 6.25   | 13.73     | 15.53     | 19.9      | 400       |
| `pctconffluhosppatsicuadult` | Percent Hospitalized Adult Patients with Influenza in the ICU     | 0     | 5.165  | 13.7      | 14.6      | 19.22     | 177.8     | 0     | 5.165  | 13.7      | 14.6      | 19.22     | 177.8     |
| `pctconffluhosppatsicuped`   | Percent Hospitalized Pediatric Patients with Influenza in the ICU | 0     | 0      | 20        | 24.24     | 33.33     | 1000      | 0     | 0      | 20        | 24.24     | 33.33     | 1000      |

Snapshot for Wednesday of the reporting week.

---

## 6. RSV Current Census — Inpatient + ICU (9)

| fieldName                    | name                                                        | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|------------------------------+-------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numconfrsvhosppatsadult`    | Number of Adult Patients Hospitalized with RSV              | 0     | 0      | 4         | 57.61     | 28        | 6263      | 0     | 0      | 4         | 57.61     | 28        | 6263      |
| `numconfrsvhosppatsped`      | Number of Pediatric Patients Hospitalized with RSV          | 0     | 0      | 2         | 26.26     | 14        | 2830      | 0     | 0      | 2         | 26.26     | 14        | 2830      |
| `totalconfrsvhosppats`       | Total Patients Hospitalized with RSV                        | 0     | 0.29   | 6.965     | 83.94     | 44.6      | 8592      | 0     | 0.29   | 6.965     | 83.94     | 44.6      | 8592      |
| `numconfrsvicupatsadult`     | Number of Adult ICU Patients Hospitalized with RSV          | 0     | 0      | 0.14      | 9.173     | 5         | 1011      | 0     | 0      | 0.14      | 9.173     | 5         | 1011      |
| `numconfrsvicupatsped`       | Number of Pediatric ICU Patients Hospitalized with RSV      | 0     | 0      | 0         | 7.41      | 4         | 765       | 0     | 0      | 0         | 7.41      | 4         | 765       |
| `totalconfrsvicupats`        | Total ICU Patients Hospitalized with RSV                    | 0     | 0      | 1         | 16.58     | 9         | 1673      | 0     | 0      | 1         | 16.58     | 9         | 1673      |
| `pctconfrsvhosppatsicu`      | Percent Hospitalized Patients with RSV in the ICU           | 0     | 4.17   | 17.24     | 18.6      | 25        | 800       | 0     | 4.17   | 17.24     | 18.6      | 25        | 800       |
| `pctconfrsvhosppatsicuadult` | Percent Hospitalized Adult Patients with RSV in the ICU     | 0     | 0      | 13.24     | 15.23     | 20        | 500       | 0     | 0      | 13.24     | 15.23     | 20        | 500       |
| `pctconfrsvhosppatsicuped`   | Percent Hospitalized Pediatric Patients with RSV in the ICU | 0     | 0      | 25        | 26.68     | 37.5      | 900       | 0     | 0      | 25        | 26.68     | 37.5      | 900       |

Snapshot for Wednesday of the reporting week.

---

## 7. COVID-19 New Admissions by Age (10)

Weekly counts (Sun–Sat).

| fieldName                     | name                                                | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-------------------------------+-----------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numconfc19newadmped0to4`     | Number of Pediatric COVID-19 Admissions, 0–4 years  | 0     | 1      | 4         | 18.89     | 14        | 1449      | 0     | 1      | 4         | 18.89     | 14        | 1449      |
| `numconfc19newadmped5to17`    | Number of Pediatric COVID-19 Admissions, 5–17 years | 0     | 0      | 2         | 11.87     | 8         | 1496      | 0     | 0      | 2         | 11.87     | 8         | 1496      |
| `totalconfc19newadmped`       | Total Pediatric COVID-19 Admissions                 | 0     | 2      | 8         | 41.95     | 27        | 6449      | 0     | 2      | 8         | 41.95     | 27        | 6449      |
| `numconfc19newadmadult18to49` | Number of Adult COVID-19 Admissions, 18–49 years    | 0     | 7      | 31        | 241.7     | 132       | 37591     | 0     | 7      | 31        | 241.7     | 132       | 37591     |
| `numconfc19newadmadult50to64` | Number of Adult COVID-19 Admissions, 50–64 years    | 0     | 3      | 10        | 42.87     | 31        | 2578      | 0     | 3      | 10        | 42.87     | 31        | 2578      |
| `numconfc19newadmadult65to74` | Number of Adult COVID-19 Admissions, 65–74 years    | 0     | 4      | 14        | 60.46     | 45        | 4025      | 0     | 4      | 14        | 60.46     | 45        | 4025      |
| `numconfc19newadmadult75plus` | Number of Adult COVID-19 Admissions, 75+ years      | 0     | 9      | 32        | 135       | 98        | 9473      | 0     | 9      | 32        | 135       | 98        | 9473      |
| `totalconfc19newadmadult`     | Total Adult COVID-19 Admissions                     | 0     | 50     | 194       | 1177      | 717       | 149887    | 0     | 50     | 194       | 1177      | 717       | 149887    |
| `numconfc19newadmunk`         | Number of COVID-19 Admissions, Unknown Age          | -69   | 0      | 2         | 102.1     | 13        | 328782    | -69   | 0      | 2         | 102.1     | 13        | 328782    |
| `totalconfc19newadm`          | Total COVID-19 Admissions                           | 0     | 54     | 204       | 1219      | 745       | 156336    | 0     | 54     | 204       | 1219      | 745       | 156336    |

---

## 8. Influenza New Admissions by Age (10)

Weekly counts (Sun–Sat).

| fieldName                     | name                                                 | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-------------------------------+------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numconfflunewadmped0to4`     | Number of Pediatric Influenza Admissions, 0–4 years  | 0     | 0      | 3         | 24.01     | 14        | 2374      | 0     | 0      | 3         | 24.01     | 14        | 2374      |
| `numconfflunewadmped5to17`    | Number of Pediatric Influenza Admissions, 5–17 years | 0     | 0      | 3         | 26.4      | 15        | 2694      | 0     | 0      | 3         | 26.4      | 15        | 2694      |
| `totalconfflunewadmped`       | Total Pediatric Influenza Admissions                 | 0     | 0      | 2         | 37.03     | 17        | 5068      | 0     | 0      | 2         | 37.03     | 17        | 5068      |
| `numconfflunewadmadult18to49` | Number of Adult Influenza Admissions, 18–49 years    | 0     | 1      | 7         | 77.74     | 40        | 8876      | 0     | 1      | 7         | 77.74     | 40        | 8876      |
| `numconfflunewadmadult50to64` | Number of Adult Influenza Admissions, 50–64 years    | 0     | 1      | 8         | 83.89     | 39        | 11349     | 0     | 1      | 8         | 83.89     | 39        | 11349     |
| `numconfflunewadmadult65to74` | Number of Adult Influenza Admissions, 65–74 years    | 0     | 1      | 8.5       | 95.26     | 45        | 12240     | 0     | 1      | 8.5       | 95.26     | 45        | 12240     |
| `numconfflunewadmadult75plus` | Number of Adult Influenza Admissions, 75+ years      | 0     | 2      | 12        | 152.6     | 70        | 18038     | 0     | 2      | 12        | 152.6     | 70        | 18038     |
| `totalconfflunewadmadult`     | Total Adult Influenza Admissions                     | 0     | 1      | 14        | 300.1     | 112       | 50395     | 0     | 1      | 14        | 300.1     | 112       | 50395     |
| `numconfflunewadmunk`         | Number of Influenza Admissions, Unknown Age          | 0     | 0      | 0         | 2.874     | 0         | 381       | 0     | 0      | 0         | 2.874     | 0         | 381       |
| `totalconfflunewadm`          | Total Influenza Admissions                           | 0     | 3      | 17        | 225.2     | 87        | 55741     | 0     | 3      | 17        | 225.2     | 87        | 55741     |

---

## 9. RSV New Admissions by Age (10)

Weekly counts (Sun–Sat).

| fieldName                     | name                                           | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-------------------------------+------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numconfrsvnewadmped0to4`     | Number of Pediatric RSV Admissions, 0–4 years  | 0     | 1      | 8         | 63.38     | 39        | 6407      | 0     | 1      | 8         | 63.38     | 39        | 6407      |
| `numconfrsvnewadmped5to17`    | Number of Pediatric RSV Admissions, 5–17 years | 0     | 0      | 1         | 8.004     | 5         | 768       | 0     | 0      | 1         | 8.004     | 5         | 768       |
| `totalconfrsvnewadmped`       | Total Pediatric RSV Admissions                 | 0     | 0      | 3         | 51.85     | 25        | 7076      | 0     | 0      | 3         | 51.85     | 25        | 7076      |
| `numconfrsvnewadmadult18to49` | Number of Adult RSV Admissions, 18–49 years    | 0     | 0      | 2         | 13.65     | 8         | 1324      | 0     | 0      | 2         | 13.65     | 8         | 1324      |
| `numconfrsvnewadmadult50to64` | Number of Adult RSV Admissions, 50–64 years    | 0     | 0      | 2         | 19.24     | 12        | 1852      | 0     | 0      | 2         | 19.24     | 12        | 1852      |
| `numconfrsvnewadmadult65to74` | Number of Adult RSV Admissions, 65–74 years    | 0     | 0      | 3         | 22.41     | 14        | 2119      | 0     | 0      | 3         | 22.41     | 14        | 2119      |
| `numconfrsvnewadmadult75plus` | Number of Adult RSV Admissions, 75+ years      | 0     | 0      | 5         | 39.39     | 24        | 3531      | 0     | 0      | 5         | 39.39     | 24        | 3531      |
| `totalconfrsvnewadmadult`     | Total Adult RSV Admissions                     | 0     | 0      | 4         | 69.01     | 33        | 8826      | 0     | 0      | 4         | 69.01     | 33        | 8826      |
| `numconfrsvnewadmunk`         | Number of RSV Admissions, Unknown Age          | 0     | 0      | 0         | 0.9316    | 0         | 195       | 0     | 0      | 0         | 0.9316    | 0         | 195       |
| `totalconfrsvnewadm`          | Total RSV Admissions                           | 0     | 0      | 8         | 121.5     | 61        | 15982     | 0     | 0      | 8         | 121.5     | 61        | 15982     |

---

## 10. Bed Occupancy — Percentage Rates (24)

| fieldName                 | name                                                            | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|---------------------------+-----------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `pctinptbedsocc`          | Percent Inpatient Beds Occupied                                 | 3.57  | 67.35  | 73.32     | 72.06     | 78.04     | 210.5     | 3.57  | 67.35  | 73.32     | 72.06     | 78.04     | 210.5     |
| `pctinptbedsoccadult`     | Percent Adult Inpatient Beds Occupied                           | 3.57  | 68.44  | 74.85     | 73.58     | 79.41     | 920.9     | 3.57  | 68.44  | 74.85     | 73.58     | 79.41     | 920.9     |
| `pctinptbedsoccped`       | Percent Pediatric Inpatient Beds Occupied                       | 0     | 54.44  | 63.44     | 66.7      | 71.28     | 10900     | 0     | 54.44  | 63.44     | 66.7      | 71.28     | 10900     |
| `pcticubedsocc`           | Percent ICU Beds Occupied                                       | 0     | 63.78  | 70.38     | 68.62     | 75.56     | 160       | 0     | 63.78  | 70.38     | 68.62     | 75.56     | 160       |
| `pcticubedsoccadult`      | Percent Adult ICU Beds Occupied                                 | 0     | 66.01  | 72.27     | 70.61     | 77.16     | 761.7     | 0     | 66.01  | 72.27     | 70.61     | 77.16     | 761.7     |
| `pcticubedsoccped`        | Percent Pediatric ICU Beds Occupied                             | 0     | 56.42  | 65.95     | 64.55     | 74.74     | 857.1     | 0     | 56.42  | 65.95     | 64.55     | 74.74     | 857.1     |
| `pctconfc19inptbeds`      | Percent Inpatient Beds Occupied by COVID-19 Patients            | 0     | 0.76   | 1.84      | 3.306     | 3.94      | 39.63     | 0     | 0.76   | 1.84      | 3.306     | 3.94      | 39.63     |
| `pctconfc19inptbedsadult` | Percent Adult Inpatient Beds Occupied by COVID-19 Patients      | 0     | 0.82   | 1.99      | 3.658     | 4.34      | 95.94     | 0     | 0.82   | 1.99      | 3.658     | 4.34      | 95.94     |
| `pctconfc19inptbedsped`   | Percent Pediatric Inpatient Beds Occupied by COVID-19 Patients  | 0     | 0.23   | 0.7       | 4.301     | 1.68      | 7700      | 0     | 0.23   | 0.7       | 4.301     | 1.68      | 7700      |
| `pctconfc19icubeds`       | Percent ICU Beds Occupied by COVID-19 Patients                  | 0     | 0.67   | 1.82      | 4.515     | 4.76      | 67.86     | 0     | 0.67   | 1.82      | 4.515     | 4.76      | 67.86     |
| `pctconfc19icubedsadult`  | Percent Adult ICU Beds Occupied by COVID-19 Patients            | 0     | 0.85   | 2.32      | 5.991     | 6.15      | 157.1     | 0     | 0.85   | 2.32      | 5.991     | 6.15      | 157.1     |
| `pctconfc19icubedsped`    | Percent Pediatric ICU Beds Occupied by COVID-19 Patients        | -0.08 | 0      | 0.37      | 1.291     | 1.35      | 310.7     | -0.08 | 0      | 0.37      | 1.291     | 1.35      | 310.7     |
| `pctconffluinptbeds`      | Percent Inpatient Beds Occupied by Influenza Patients           | 0     | 0.04   | 0.12      | 0.4758    | 0.42      | 9.93      | 0     | 0.04   | 0.12      | 0.4758    | 0.42      | 9.93      |
| `pctconffluinptbedsadult` | Percent Adult Inpatient Beds Occupied by Influenza Patients     | 0     | 0.02   | 0.13      | 0.7052    | 0.69      | 10.48     | 0     | 0.02   | 0.13      | 0.7052    | 0.69      | 10.48     |
| `pctconffluinptbedsped`   | Percent Pediatric Inpatient Beds Occupied by Influenza Patients | 0     | 0      | 0.09      | 0.5104    | 0.61      | 40        | 0     | 0      | 0.09      | 0.5104    | 0.61      | 40        |
| `pctconffluicubeds`       | Percent ICU Beds Occupied by Influenza Patients                 | 0     | 0      | 0.1       | 0.5138    | 0.42      | 25        | 0     | 0      | 0.1       | 0.5138    | 0.42      | 25        |
| `pctconffluicubedsadult`  | Percent Adult ICU Beds Occupied by Influenza Patients           | 0     | 0      | 0.14      | 0.9355    | 0.88      | 25        | 0     | 0      | 0.14      | 0.9355    | 0.88      | 25        |
| `pctconffluicubedsped`    | Percent Pediatric ICU Beds Occupied by Influenza Patients       | 0     | 0      | 0         | 0.3172    | 0.31      | 33.33     | 0     | 0      | 0         | 0.3172    | 0.31      | 33.33     |
| `pctconfrsvinptbeds`      | Percent Inpatient Beds Occupied by RSV Patients                 | 0     | 0      | 0.06      | 0.2424    | 0.36      | 3.49      | 0     | 0      | 0.06      | 0.2424    | 0.36      | 3.49      |
| `pctconfrsvinptbedsadult` | Percent Adult Inpatient Beds Occupied by RSV Patients           | 0     | 0      | 0.04      | 0.1829    | 0.26      | 2.88      | 0     | 0      | 0.04      | 0.1829    | 0.26      | 2.88      |
| `pctconfrsvinptbedsped`   | Percent Pediatric Inpatient Beds Occupied by RSV Patients       | 0     | 0      | 0.18      | 0.7699    | 1         | 33.33     | 0     | 0      | 0.18      | 0.7699    | 1         | 33.33     |
| `pctconfrsvicubeds`       | Percent ICU Beds Occupied by RSV Patients                       | 0     | 0      | 0.06      | 0.3129    | 0.44      | 16.67     | 0     | 0      | 0.06      | 0.3129    | 0.44      | 16.67     |
| `pctconfrsvicubedsadult`  | Percent Adult ICU Beds Occupied by RSV Patients                 | 0     | 0      | 0         | 0.2515    | 0.32      | 25        | 0     | 0      | 0         | 0.2515    | 0.32      | 25        |
| `pctconfrsvicubedsped`    | Percent Pediatric ICU Beds Occupied by RSV Patients             | 0     | 0      | 0         | 0.5946    | 0.7       | 50        | 0     | 0      | 0         | 0.5946    | 0.7       | 50        |

---

## 11. Admissions Age-Mix Percentages (6)

| fieldName               | name                                   | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-------------------------+----------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `pctconfc19newadmadult` | Percent Adult COVID-19 Admissions      | 0     | 94.03  | 96.3      | 94.77     | 98.14     | 100       | 0     | 94.03  | 96.3      | 94.77     | 98.14     | 100       |
| `pctconfc19newadmped`   | Percent Pediatric COVID-19 Admissions  | 0     | 1.83   | 3.63      | 5.044     | 5.76      | 100       | 0     | 1.83   | 3.63      | 5.044     | 5.76      | 100       |
| `pctconfflunewadmadult` | Percent Adult Influenza Admissions     | 0     | 12.5   | 84.08     | 63.98     | 92.11     | 100       | 0     | 12.5   | 84.08     | 63.98     | 92.11     | 100       |
| `pctconfflunewadmped`   | Percent Pediatric Influenza Admissions | 0     | 0      | 7.3       | 10.13     | 14.86     | 100       | 0     | 0      | 7.3       | 10.13     | 14.86     | 100       |
| `pctconfrsvnewadmadult` | Percent Adult RSV Admissions           | 0     | 38.89  | 58.33     | 56.4      | 75        | 100       | 0     | 38.89  | 58.33     | 56.4      | 75        | 100       |
| `pctconfrsvnewadmped`   | Percent Pediatric RSV Admissions       | 0     | 24.59  | 41.04     | 43.05     | 60        | 100       | 0     | 24.59  | 41.04     | 43.05     | 60        | 100       |

---

## 12. Admissions per 100k Population (27)

| fieldName                            | name                                               | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|--------------------------------------+----------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numconfc19newadmped0to4per100k`     | Pediatric COVID-19 Admissions, 0–4 yrs, per 100k   | 0     | 0.36   | 1.51      | 2.612     | 3.32      | 93.23     | 0     | 0.36   | 1.51      | 2.612     | 3.32      | 93.23     |
| `numconfc19newadmped5to17per100k`    | Pediatric COVID-19 Admissions, 5–17 yrs, per 100k  | 0     | 0      | 0.2       | 0.5477    | 0.6       | 29.29     | 0     | 0      | 0.2       | 0.5477    | 0.6       | 29.29     |
| `totalconfc19newadmpedper100k`       | Total Pediatric COVID-19 Admissions per 100k       | 0     | 0.25   | 0.73      | 1.364     | 1.6       | 100.9     | 0     | 0.25   | 0.73      | 1.364     | 1.6       | 100.9     |
| `numconfc19newadmadult18to49per100k` | Adult COVID-19 Admissions, 18–49 yrs, per 100k     | 0     | 0.44   | 1.49      | 3.589     | 4.19      | 248.3     | 0     | 0.44   | 1.49      | 3.589     | 4.19      | 248.3     |
| `numconfc19newadmadult50to64per100k` | Adult COVID-19 Admissions, 50–64 yrs, per 100k     | 0     | 0.46   | 1.02      | 1.427     | 1.96      | 30.06     | 0     | 0.46   | 1.02      | 1.427     | 1.96      | 30.06     |
| `numconfc19newadmadult65to74per100k` | Adult COVID-19 Admissions, 65–74 yrs, per 100k     | 0     | 1.24   | 2.63      | 3.574     | 4.81      | 45.43     | 0     | 1.24   | 2.63      | 3.574     | 4.81      | 45.43     |
| `numconfc19newadmadult75plusper100k` | Adult COVID-19 Admissions, 75+ yrs, per 100k       | 0     | 4.31   | 8.59      | 11.39     | 15.43     | 338.4     | 0     | 4.31   | 8.59      | 11.39     | 15.43     | 338.4     |
| `totalconfc19newadmadultper100k`     | Total Adult COVID-19 Admissions per 100k           | 0     | 1.91   | 5.13      | 9.52      | 11.31     | 341.2     | 0     | 1.91   | 5.13      | 9.52      | 11.31     | 341.2     |
| `totalconfc19newadmper100k`          | Total COVID-19 Admissions per 100k                 | 0     | 1.62   | 4.27      | 7.713     | 9.232     | 253.5     | 0     | 1.62   | 4.27      | 7.713     | 9.232     | 253.5     |
| `numconfflunewadmped0to4per100k`     | Pediatric Influenza Admissions, 0–4 yrs, per 100k  | 0     | 0      | 0.76      | 3.315     | 3.77      | 210.2     | 0     | 0      | 0.76      | 3.315     | 3.77      | 210.2     |
| `numconfflunewadmped5to17per100k`    | Pediatric Influenza Admissions, 5–17 yrs, per 100k | 0     | 0      | 0.28      | 1.129     | 1.38      | 51.13     | 0     | 0      | 0.28      | 1.129     | 1.38      | 51.13     |
| `totalconfflunewadmpedper100k`       | Total Pediatric Influenza Admissions per 100k      | 0     | 0      | 0.14      | 1.218     | 1.18      | 67.2      | 0     | 0      | 0.14      | 1.218     | 1.18      | 67.2      |
| `numconfflunewadmadult18to49per100k` | Adult Influenza Admissions, 18–49 yrs, per 100k    | 0     | 0.05   | 0.31      | 1.148     | 1.52      | 14.9      | 0     | 0.05   | 0.31      | 1.148     | 1.52      | 14.9      |
| `numconfflunewadmadult50to64per100k` | Adult Influenza Admissions, 50–64 yrs, per 100k    | 0     | 0.14   | 0.63      | 2.839     | 3.38      | 46.52     | 0     | 0.14   | 0.63      | 2.839     | 3.38      | 46.52     |
| `numconfflunewadmadult65to74per100k` | Adult Influenza Admissions, 65–74 yrs, per 100k    | 0     | 0.33   | 1.27      | 5.82      | 6.893     | 136.3     | 0     | 0.33   | 1.27      | 5.82      | 6.893     | 136.3     |
| `numconfflunewadmadult75plusper100k` | Adult Influenza Admissions, 75+ yrs, per 100k      | 0     | 0.73   | 2.57      | 12.92     | 16.14     | 338.4     | 0     | 0.73   | 2.57      | 12.92     | 16.14     | 338.4     |
| `totalconfflunewadmadultper100k`     | Total Adult Influenza Admissions per 100k          | 0     | 0.04   | 0.35      | 2.41      | 2.03      | 47.08     | 0     | 0.04   | 0.35      | 2.41      | 2.03      | 47.08     |
| `totalconfflunewadmper100k`          | Total Influenza Admissions per 100k                | 0     | 0.07   | 0.29      | 1.488     | 1.1       | 221.8     | 0     | 0.07   | 0.29      | 1.488     | 1.1       | 221.8     |
| `numconfrsvnewadmped0to4per100k`     | Pediatric RSV Admissions, 0–4 yrs, per 100k        | 0     | 0.4    | 2.82      | 8.396     | 11.06     | 385.7     | 0     | 0.4    | 2.82      | 8.396     | 11.06     | 385.7     |
| `numconfrsvnewadmped5to17per100k`    | Pediatric RSV Admissions, 5–17 yrs, per 100k       | 0     | 0      | 0.05      | 0.3187    | 0.42      | 7.95      | 0     | 0      | 0.05      | 0.3187    | 0.42      | 7.95      |
| `totalconfrsvnewadmpedper100k`       | Total Pediatric RSV Admissions per 100k            | 0     | 0      | 0.27      | 1.69      | 1.93      | 80.4      | 0     | 0      | 0.27      | 1.69      | 1.93      | 80.4      |
| `numconfrsvnewadmadult18to49per100k` | Adult RSV Admissions, 18–49 yrs, per 100k          | 0     | 0      | 0.06      | 0.2018    | 0.3       | 4.78      | 0     | 0      | 0.06      | 0.2018    | 0.3       | 4.78      |
| `numconfrsvnewadmadult50to64per100k` | Adult RSV Admissions, 50–64 yrs, per 100k          | 0     | 0      | 0.21      | 0.6367    | 0.92      | 12.45     | 0     | 0      | 0.21      | 0.6367    | 0.92      | 12.45     |
| `numconfrsvnewadmadult65to74per100k` | Adult RSV Admissions, 65–74 yrs, per 100k          | 0     | 0      | 0.48      | 1.311     | 1.95      | 45.43     | 0     | 0      | 0.48      | 1.311     | 1.95      | 45.43     |
| `numconfrsvnewadmadult75plusper100k` | Adult RSV Admissions, 75+ yrs, per 100k            | 0     | 0      | 1.16      | 3.224     | 4.957     | 169.2     | 0     | 0      | 1.16      | 3.224     | 4.957     | 169.2     |
| `totalconfrsvnewadmadultper100k`     | Total Adult RSV Admissions per 100k                | 0     | 0      | 0.09      | 0.5414    | 0.72      | 10        | 0     | 0      | 0.09      | 0.5414    | 0.72      | 10        |
| `totalconfrsvnewadmper100k`          | Total RSV Admissions per 100k                      | 0     | 0      | 0.16      | 0.7994    | 1.08      | 26.15     | 0     | 0      | 0.16      | 0.7994    | 1.08      | 26.15     |

---

## 13. Week-over-Week Percent Change in Admissions (27)

| fieldName                           | name                                                               | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-------------------------------------+--------------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numconfc19newadmped0to4pctchg`     | % Change Pediatric COVID-19 Admissions, 0–4 yrs, from Prior Week   | -100  | -40    | 0         | 10.97     | 33.33     | 2500      | -100  | -40    | 0         | 10.97     | 33.33     | 2500      |
| `numconfc19newadmped5to17pctchg`    | % Change Pediatric COVID-19 Admissions, 5–17 yrs, from Prior Week  | -100  | -50    | -3.27     | 9.378     | 33.33     | 6050      | -100  | -50    | -3.27     | 9.378     | 33.33     | 6050      |
| `totalconfc19newadmpedpctchg`       | % Change Total Pediatric COVID-19 Admissions from Prior Week       | -100  | -33.33 | 0         | 15.02     | 30        | 17400     | -100  | -33.33 | 0         | 15.02     | 30        | 17400     |
| `numconfc19newadmadult18to49pctchg` | % Change Adult COVID-19 Admissions, 18–49 yrs, from Prior Week     | -100  | -21.05 | -1.18     | 7.662     | 20        | 8300      | -100  | -21.05 | -1.18     | 7.662     | 20        | 8300      |
| `numconfc19newadmadult50to64pctchg` | % Change Adult COVID-19 Admissions, 50–64 yrs, from Prior Week     | -100  | -28.57 | 0         | 11.34     | 27.27     | 3700      | -100  | -28.57 | 0         | 11.34     | 27.27     | 3700      |
| `numconfc19newadmadult65to74pctchg` | % Change Adult COVID-19 Admissions, 65–74 yrs, from Prior Week     | -100  | -25    | 0         | 11.75     | 25        | 2000      | -100  | -25    | 0         | 11.75     | 25        | 2000      |
| `numconfc19newadmadult75pluspctchg` | % Change Adult COVID-19 Admissions, 75+ yrs, from Prior Week       | -100  | -20.44 | -1.19     | 12.57     | 21.52     | 11000     | -100  | -20.44 | -1.19     | 12.57     | 21.52     | 11000     |
| `totalconfc19newadmadultpctchg`     | % Change Total Adult COVID-19 Admissions from Prior Week           | -100  | -14.82 | -1.37     | 5.438     | 14.55     | 3900      | -100  | -14.82 | -1.37     | 5.438     | 14.55     | 3900      |
| `totalconfc19newadmpctchg`          | % Change Total COVID-19 Admissions from Prior Week                 | -100  | -14.62 | -1.52     | 5.289     | 14.47     | 4033      | -100  | -14.62 | -1.52     | 5.289     | 14.47     | 4033      |
| `numconfflunewadmped0to4pctchg`     | % Change Pediatric Influenza Admissions, 0–4 yrs, from Prior Week  | -100  | -44.96 | 0         | 10.02     | 37.73     | 1500      | -100  | -44.96 | 0         | 10.02     | 37.73     | 1500      |
| `numconfflunewadmped5to17pctchg`    | % Change Pediatric Influenza Admissions, 5–17 yrs, from Prior Week | -100  | -46.67 | -6.25     | 13.76     | 36.36     | 1800      | -100  | -46.67 | -6.25     | 13.76     | 36.36     | 1800      |
| `totalconfflunewadmpedpctchg`       | % Change Total Pediatric Influenza Admissions from Prior Week      | -100  | -42.86 | -5.26     | 12.77     | 34.09     | 5800      | -100  | -42.86 | -5.26     | 12.77     | 34.09     | 5800      |
| `numconfflunewadmadult18to49pctchg` | % Change Adult Influenza Admissions, 18–49 yrs, from Prior Week    | -100  | -34.48 | -3.13     | 13.77     | 33.77     | 2900      | -100  | -34.48 | -3.13     | 13.77     | 33.77     | 2900      |
| `numconfflunewadmadult50to64pctchg` | % Change Adult Influenza Admissions, 50–64 yrs, from Prior Week    | -100  | -34.29 | -0.96     | 12.36     | 35.39     | 2050      | -100  | -34.29 | -0.96     | 12.36     | 35.39     | 2050      |
| `numconfflunewadmadult65to74pctchg` | % Change Adult Influenza Admissions, 65–74 yrs, from Prior Week    | -100  | -35    | -0.84     | 14.17     | 37.73     | 2300      | -100  | -35    | -0.84     | 14.17     | 37.73     | 2300      |
| `numconfflunewadmadult75pluspctchg` | % Change Adult Influenza Admissions, 75+ yrs, from Prior Week      | -100  | -33.33 | -3.4      | 15.21     | 36.76     | 2500      | -100  | -33.33 | -3.4      | 15.21     | 36.76     | 2500      |
| `totalconfflunewadmadultpctchg`     | % Change Total Adult Influenza Admissions from Prior Week          | -100  | -31.14 | -4.88     | 17.49     | 32.41     | 10100     | -100  | -31.14 | -4.88     | 17.49     | 32.41     | 10100     |
| `totalconfflunewadmpctchg`          | % Change Total Influenza Admissions from Prior Week                | -100  | -29.71 | -2.03     | 15.06     | 33.33     | 7800      | -100  | -29.71 | -2.03     | 15.06     | 33.33     | 7800      |
| `numconfrsvnewadmped0to4pctchg`     | % Change Pediatric RSV Admissions, 0–4 yrs, from Prior Week        | -100  | -33.33 | 0         | 13.69     | 30.55     | 2200      | -100  | -33.33 | 0         | 13.69     | 30.55     | 2200      |
| `numconfrsvnewadmped5to17pctchg`    | % Change Pediatric RSV Admissions, 5–17 yrs, from Prior Week       | -100  | -57.14 | -9.09     | 5.252     | 28.57     | 3000      | -100  | -57.14 | -9.09     | 5.252     | 28.57     | 3000      |
| `totalconfrsvnewadmpedpctchg`       | % Change Total Pediatric RSV Admissions from Prior Week            | -100  | -34.09 | -1.92     | 15.37     | 28.57     | 10800     | -100  | -34.09 | -1.92     | 15.37     | 28.57     | 10800     |
| `numconfrsvnewadmadult18to49pctchg` | % Change Adult RSV Admissions, 18–49 yrs, from Prior Week          | -100  | -50    | 0         | 6.845     | 31.58     | 1300      | -100  | -50    | 0         | 6.845     | 31.58     | 1300      |
| `numconfrsvnewadmadult50to64pctchg` | % Change Adult RSV Admissions, 50–64 yrs, from Prior Week          | -100  | -41.67 | -2.13     | 9.698     | 33.33     | 1400      | -100  | -41.67 | -2.13     | 9.698     | 33.33     | 1400      |
| `numconfrsvnewadmadult65to74pctchg` | % Change Adult RSV Admissions, 65–74 yrs, from Prior Week          | -100  | -40    | -1.345    | 9.048     | 33.33     | 1000      | -100  | -40    | -1.345    | 9.048     | 33.33     | 1000      |
| `numconfrsvnewadmadult75pluspctchg` | % Change Adult RSV Admissions, 75+ yrs, from Prior Week            | -100  | -33.33 | 0         | 11.89     | 31.5      | 1720      | -100  | -33.33 | 0         | 11.89     | 31.5      | 1720      |
| `totalconfrsvnewadmadultpctchg`     | % Change Total Adult RSV Admissions from Prior Week                | -100  | -32.55 | -2.885    | 12.33     | 26.55     | 9300      | -100  | -32.55 | -2.885    | 12.33     | 26.55     | 9300      |
| `totalconfrsvnewadmpctchg`          | % Change Total RSV Admissions from Prior Week                      | -100  | -28.57 | -2.78     | 12.15     | 26.5      | 10050     | -100  | -28.57 | -2.78     | 12.15     | 26.5      | 10050     |

---

## 14. Hospital Reporting — N Hospitals Submitting (51)

Count of hospitals that submitted data for each metric.

| fieldName                           | name                                                               | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-------------------------------------+--------------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numinptbedshosprep`                | N Hospitals Reporting Inpatient Beds                               | 0     | 42     | 93        | 225.8     | 181       | 5442      | 0     | 42     | 93        | 225.8     | 181       | 5442      |
| `numinptbedsocchosprep`             | N Hospitals Reporting Inpatient Beds Occupied                      | 0     | 42     | 93        | 225.9     | 182       | 5441      | 0     | 42     | 93        | 225.9     | 182       | 5441      |
| `numicubedshosprep`                 | N Hospitals Reporting ICU Beds                                     | 0     | 39     | 90        | 221.1     | 173       | 5442      | 0     | 39     | 90        | 221.1     | 173       | 5442      |
| `numicubedsocchosprep`              | N Hospitals Reporting ICU Beds Occupied                            | 0     | 39     | 90        | 221.1     | 173       | 5441      | 0     | 39     | 90        | 221.1     | 173       | 5441      |
| `totalconfc19hosppatshosprep`       | N Hospitals Reporting Total COVID-19 Inpatients                    | 0     | 41     | 93        | 225.5     | 181       | 5442      | 0     | 41     | 93        | 225.5     | 181       | 5442      |
| `totalconffluhosppatshosprep`       | N Hospitals Reporting Total Influenza Inpatients                   | 0     | 32     | 87        | 211.3     | 152       | 5441      | 0     | 32     | 87        | 211.3     | 152       | 5441      |
| `totalconfrsvhosppatshosprep`       | N Hospitals Reporting Total RSV Inpatients                         | 0     | 0      | 0         | 67.44     | 26        | 5382      | 0     | 0      | 0         | 67.44     | 26        | 5382      |
| `totalconfc19icupatshosprep`        | N Hospitals Reporting COVID-19 ICU Patients                        | 0     | 41     | 92        | 225.1     | 180       | 5442      | 0     | 41     | 92        | 225.1     | 180       | 5442      |
| `totalconffluicupatshosprep`        | N Hospitals Reporting Influenza ICU Patients                       | 0     | 32     | 87        | 211.2     | 152       | 5441      | 0     | 32     | 87        | 211.2     | 152       | 5441      |
| `totalconfrsvicupatshosprep`        | N Hospitals Reporting RSV ICU Patients                             | 0     | 0      | 0         | 67.4      | 25        | 5373      | 0     | 0      | 0         | 67.4      | 25        | 5373      |
| `totalconfc19newadmpedhosprep`      | N Hospitals Reporting Pediatric COVID-19 Admissions                | 0     | 40     | 92        | 221.7     | 178.5     | 5438      | 0     | 40     | 92        | 221.7     | 178.5     | 5438      |
| `totalconfc19newadmadulthosprep`    | N Hospitals Reporting Adult COVID-19 Admissions                    | 0     | 42     | 93        | 226.1     | 183       | 5442      | 0     | 42     | 93        | 226.1     | 183       | 5442      |
| `totalconfc19newadmhosprep`         | N Hospitals Reporting COVID-19 Admissions                          | 0     | 42     | 93        | 226.1     | 183       | 5442      | 0     | 42     | 93        | 226.1     | 183       | 5442      |
| `totalconfflunewadmpedhosprep`      | N Hospitals Reporting Pediatric Influenza Admissions               | 0     | 0      | 0         | 66.88     | 25        | 5431      | 0     | 0      | 0         | 66.88     | 25        | 5431      |
| `totalconfflunewadmadulthosprep`    | N Hospitals Reporting Adult Influenza Admissions                   | 0     | 0      | 0         | 66.88     | 25        | 5431      | 0     | 0      | 0         | 66.88     | 25        | 5431      |
| `totalconfflunewadmhosprep`         | N Hospitals Reporting Influenza Admissions                         | 0     | 32     | 87        | 211.6     | 152       | 5441      | 0     | 32     | 87        | 211.6     | 152       | 5441      |
| `totalconfrsvnewadmpedhosprep`      | N Hospitals Reporting Pediatric RSV Admissions                     | 0     | 0      | 0         | 67.69     | 26        | 5435      | 0     | 0      | 0         | 67.69     | 26        | 5435      |
| `totalconfrsvnewadmadulthosprep`    | N Hospitals Reporting Adult RSV Admissions                         | 0     | 0      | 0         | 67.7      | 26        | 5435      | 0     | 0      | 0         | 67.7      | 26        | 5435      |
| `totalconfrsvnewadmhosprep`         | N Hospitals Reporting RSV Admissions                               | 0     | 0      | 0         | 67.72     | 26        | 5437      | 0     | 0      | 0         | 67.72     | 26        | 5437      |
| `pctinptbedsocchosprep`             | N Hospitals Reporting % Inpatient Beds Occupied                    | 0     | 42     | 93        | 225.8     | 181       | 5441      | 0     | 42     | 93        | 225.8     | 181       | 5441      |
| `pcticubedsocchosprep`              | N Hospitals Reporting % ICU Beds Occupied                          | 0     | 39     | 90        | 221       | 173       | 5441      | 0     | 39     | 90        | 221       | 173       | 5441      |
| `pctconfc19inptbedshosprep`         | N Hospitals Reporting % Inpatient Beds Occ. by COVID-19            | 0     | 41     | 92        | 225.2     | 181       | 5442      | 0     | 41     | 92        | 225.2     | 181       | 5442      |
| `pctconffluinptbedshosprep`         | N Hospitals Reporting % Inpatient Beds Occ. by Influenza           | 0     | 31     | 86        | 211.1     | 152       | 5441      | 0     | 31     | 86        | 211.1     | 152       | 5441      |
| `pctconfrsvinptbedshosprep`         | N Hospitals Reporting % Inpatient Beds Occ. by RSV                 | 0     | 0      | 0         | 67.43     | 26        | 5382      | 0     | 0      | 0         | 67.43     | 26        | 5382      |
| `pctconfc19icubedshosprep`          | N Hospitals Reporting % ICU Beds Occ. by COVID-19                  | 0     | 38     | 89        | 220.2     | 170       | 5442      | 0     | 38     | 89        | 220.2     | 170       | 5442      |
| `pctconffluicubedshosprep`          | N Hospitals Reporting % ICU Beds Occ. by Influenza                 | 0     | 31     | 84        | 206.4     | 151       | 5441      | 0     | 31     | 84        | 206.4     | 151       | 5441      |
| `pctconfrsvicubedshosprep`          | N Hospitals Reporting % ICU Beds Occ. by RSV                       | 0     | 0      | 0         | 62.71     | 24        | 4991      | 0     | 0      | 0         | 62.71     | 24        | 4991      |
| `pctinptbedsoccadulthosprep`        | N Hospitals Reporting % Adult Inpatient Beds Occupied              | 0     | 41.5   | 92        | 225.2     | 180       | 5441      | 0     | 41.5   | 92        | 225.2     | 180       | 5441      |
| `pctinptbedsoccpedhosprep`          | N Hospitals Reporting % Pediatric Inpatient Beds Occupied          | 0     | 31     | 84        | 206.4     | 154       | 5382      | 0     | 31     | 84        | 206.4     | 154       | 5382      |
| `pcticubedsoccadulthosprep`         | N Hospitals Reporting % Adult ICU Beds Occupied                    | 0     | 38     | 89        | 220       | 168       | 5441      | 0     | 38     | 89        | 220       | 168       | 5441      |
| `pcticubedsoccpedhosprep`           | N Hospitals Reporting % Pediatric ICU Beds Occupied                | 0     | 31     | 82        | 197.2     | 149       | 5324      | 0     | 31     | 82        | 197.2     | 149       | 5324      |
| `pctconfc19inptbedsadulthosprep`    | N Hospitals Reporting % Adult Inpatient Beds Occ. by COVID-19      | 0     | 41     | 92        | 224.8     | 180       | 5442      | 0     | 41     | 92        | 224.8     | 180       | 5442      |
| `pctconfc19inptbedspedhosprep`      | N Hospitals Reporting % Pediatric Inpatient Beds Occ. by COVID-19  | 0     | 31     | 84        | 206.1     | 154       | 5382      | 0     | 31     | 84        | 206.1     | 154       | 5382      |
| `pctconfc19icubedsadulthosprep`     | N Hospitals Reporting % Adult ICU Beds Occ. by COVID-19            | 0     | 38     | 89        | 219.7     | 168       | 5442      | 0     | 38     | 89        | 219.7     | 168       | 5442      |
| `pctconfc19icubedspedhosprep`       | N Hospitals Reporting % Pediatric ICU Beds Occ. by COVID-19        | 0     | 3      | 53        | 160.5     | 127       | 5326      | 0     | 3      | 53        | 160.5     | 127       | 5326      |
| `pctconffluinptbedsadulthosprep`    | N Hospitals Reporting % Adult Inpatient Beds Occ. by Influenza     | 0     | 0      | 0         | 66.62     | 25        | 5380      | 0     | 0      | 0         | 66.62     | 25        | 5380      |
| `pctconffluinptbedspedhosprep`      | N Hospitals Reporting % Pediatric Inpatient Beds Occ. by Influenza | 0     | 0      | 0         | 66.64     | 25        | 5382      | 0     | 0      | 0         | 66.64     | 25        | 5382      |
| `pctconffluicubedsadulthosprep`     | N Hospitals Reporting % Adult ICU Beds Occ. by Influenza           | 0     | 0      | 0         | 61.69     | 22        | 4977      | 0     | 0      | 0         | 61.69     | 22        | 4977      |
| `pctconffluicubedspedhosprep`       | N Hospitals Reporting % Pediatric ICU Beds Occ. by Influenza       | 0     | 0      | 0         | 57.68     | 21        | 4681      | 0     | 0      | 0         | 57.68     | 21        | 4681      |
| `pctconfrsvinptbedsadulthosprep`    | N Hospitals Reporting % Adult Inpatient Beds Occ. by RSV           | 0     | 0      | 0         | 67.41     | 26        | 5381      | 0     | 0      | 0         | 67.41     | 26        | 5381      |
| `pctconfrsvinptbedspedhosprep`      | N Hospitals Reporting % Pediatric Inpatient Beds Occ. by RSV       | 0     | 0      | 0         | 67.4      | 26        | 5381      | 0     | 0      | 0         | 67.4      | 26        | 5381      |
| `pctconfrsvicubedsadulthosprep`     | N Hospitals Reporting % Adult ICU Beds Occ. by RSV                 | 0     | 0      | 0         | 62.48     | 24        | 4977      | 0     | 0      | 0         | 62.48     | 24        | 4977      |
| `pctconfrsvicubedspedhosprep`       | N Hospitals Reporting % Pediatric ICU Beds Occ. by RSV             | 0     | 0      | 0         | 58.46     | 22        | 4681      | 0     | 0      | 0         | 58.46     | 22        | 4681      |
| `pctconfc19hosppatsicuhosprep`      | N Hospitals Reporting % COVID-19 Inpatients in ICU                 | 0     | 41     | 92        | 224.8     | 179       | 5442      | 0     | 41     | 92        | 224.8     | 179       | 5442      |
| `pctconfc19hosppatsicuadulthosprep` | N Hospitals Reporting % Adult COVID-19 Inpatients in ICU           | 0     | 41     | 92        | 224.8     | 179       | 5442      | 0     | 41     | 92        | 224.8     | 179       | 5442      |
| `pctconfc19hosppatsicupedhosprep`   | N Hospitals Reporting % Pediatric COVID-19 Inpatients in ICU       | 0     | 3      | 55        | 169.7     | 133       | 5340      | 0     | 3      | 55        | 169.7     | 133       | 5340      |
| `pctconffluhosppatsicuhosprep`      | N Hospitals Reporting % Influenza Inpatients in ICU                | 0     | 32     | 87        | 211       | 152       | 5441      | 0     | 32     | 87        | 211       | 152       | 5441      |
| `pctconffluhosppatsicuadulthosprep` | N Hospitals Reporting % Adult Influenza Inpatients in ICU          | 0     | 0      | 0         | 66.34     | 25        | 5336      | 0     | 0      | 0         | 66.34     | 25        | 5336      |
| `pctconffluhosppatsicupedhosprep`   | N Hospitals Reporting % Pediatric Influenza Inpatients in ICU      | 0     | 0      | 0         | 66.34     | 25        | 5341      | 0     | 0      | 0         | 66.34     | 25        | 5341      |
| `pctconfrsvhosppatsicuhosprep`      | N Hospitals Reporting % RSV Inpatients in ICU                      | 0     | 0      | 0         | 67.16     | 25        | 5341      | 0     | 0      | 0         | 67.16     | 25        | 5341      |
| `pctconfrsvhosppatsicuadulthosprep` | N Hospitals Reporting % Adult RSV Inpatients in ICU                | 0     | 0      | 0         | 67.15     | 25        | 5340      | 0     | 0      | 0         | 67.15     | 25        | 5340      |
| `pctconfrsvhosppatsicupedhosprep`   | N Hospitals Reporting % Pediatric RSV Inpatients in ICU            | 0     | 0      | 0         | 67.14     | 25        | 5340      | 0     | 0      | 0         | 67.14     | 25        | 5340      |

---

## 15. Hospital Reporting Coverage — % of Total Hospitals (51)

| fieldName                               | name                                                               | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-----------------------------------------+--------------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numinptbedsperchosprep`                | % Hospitals Reporting Inpatient Beds                               | 0     | 89.93  | 93.53     | 87.62     | 96.49     | 100       | 0     | 89.93  | 93.53     | 87.62     | 96.49     | 100       |
| `numinptbedsoccperchosprep`             | % Hospitals Reporting Inpatient Beds Occupied                      | 0     | 90     | 93.55     | 87.68     | 96.5      | 100       | 0     | 90     | 93.55     | 87.68     | 96.5      | 100       |
| `numicubedsperchosprep`                 | % Hospitals Reporting ICU Beds                                     | 0     | 85.71  | 92.39     | 85.94     | 96.08     | 100       | 0     | 85.71  | 92.39     | 85.94     | 96.08     | 100       |
| `numicubedsoccperchosprep`              | % Hospitals Reporting ICU Beds Occupied                            | 0     | 85.81  | 92.42     | 85.96     | 96.08     | 100       | 0     | 85.81  | 92.42     | 85.96     | 96.08     | 100       |
| `totalconfc19hosppatsperc`              | % Hospitals Reporting COVID-19 Inpatients                          | 0     | 89.8   | 93.53     | 87.48     | 96.47     | 100       | 0     | 89.8   | 93.53     | 87.48     | 96.47     | 100       |
| `totalconffluhosppatsperc`              | % Hospitals Reporting Influenza Inpatients                         | 0     | 85.78  | 91.88     | 82.09     | 95.56     | 100       | 0     | 85.78  | 91.88     | 82.09     | 95.56     | 100       |
| `totalconfrsvhosppatsperc`              | % Hospitals Reporting RSV Inpatients                               | 0     | 0      | 0         | 25.93     | 80.95     | 100       | 0     | 0      | 0         | 25.93     | 80.95     | 100       |
| `totalconfc19icupatsperchosprep`        | % Hospitals Reporting COVID-19 ICU Patients                        | 0     | 89.8   | 93.53     | 87.32     | 96.43     | 100       | 0     | 89.8   | 93.53     | 87.32     | 96.43     | 100       |
| `totalconffluicupatsperchosprep`        | % Hospitals Reporting Influenza ICU Patients                       | 0     | 85.86  | 91.89     | 82.12     | 95.54     | 100       | 0     | 85.86  | 91.89     | 82.12     | 95.54     | 100       |
| `totalconfrsvicupatsperchosprep`        | % Hospitals Reporting RSV ICU Patients                             | 0     | 0      | 0         | 25.97     | 81.8      | 100       | 0     | 0      | 0         | 25.97     | 81.8      | 100       |
| `totalconfc19newadmpedper`              | % Hospitals Reporting Pediatric COVID-19 Admissions                | 0     | 88.24  | 91.98     | 85.83     | 94.9      | 100       | 0     | 88.24  | 91.98     | 85.83     | 94.9      | 100       |
| `totalconfc19newadmadultp`              | % Hospitals Reporting Adult COVID-19 Admissions                    | 0     | 90.22  | 93.87     | 87.78     | 96.67     | 100       | 0     | 90.22  | 93.87     | 87.78     | 96.67     | 100       |
| `totalconfc19newadmperchosprep`         | % Hospitals Reporting COVID-19 Admissions                          | 0     | 90.22  | 93.88     | 87.8      | 96.67     | 100       | 0     | 90.22  | 93.88     | 87.8      | 96.67     | 100       |
| `totalconfflunewadmpedper`              | % Hospitals Reporting Pediatric Influenza Admissions               | 0     | 0      | 0         | 25.79     | 81.03     | 100       | 0     | 0      | 0         | 25.79     | 81.03     | 100       |
| `totalconfflunewadmadultp`              | % Hospitals Reporting Adult Influenza Admissions                   | 0     | 0      | 0         | 25.8      | 81.27     | 100       | 0     | 0      | 0         | 25.8      | 81.27     | 100       |
| `totalconfflunewadmperchosprep`         | % Hospitals Reporting Influenza Admissions                         | 0     | 86.13  | 92        | 82.28     | 95.74     | 100       | 0     | 86.13  | 92        | 82.28     | 95.74     | 100       |
| `totalconfrsvnewadmpedper`              | % Hospitals Reporting Pediatric RSV Admissions                     | 0     | 0      | 0         | 26.11     | 81.82     | 100       | 0     | 0      | 0         | 26.11     | 81.82     | 100       |
| `totalconfrsvnewadmadultp`              | % Hospitals Reporting Adult RSV Admissions                         | 0     | 0      | 0         | 26.11     | 81.82     | 100       | 0     | 0      | 0         | 26.11     | 81.82     | 100       |
| `totalconfrsvnewadmperchosprep`         | % Hospitals Reporting RSV Admissions                               | 0     | 0      | 0         | 26.12     | 81.91     | 100       | 0     | 0      | 0         | 26.12     | 81.91     | 100       |
| `pctinptbedsoccperchosprep`             | % Hospitals Reporting % Inpatient Beds Occupied                    | 0     | 89.93  | 93.53     | 87.62     | 96.47     | 100       | 0     | 89.93  | 93.53     | 87.62     | 96.47     | 100       |
| `pcticubedsoccperchosprep`              | % Hospitals Reporting % ICU Beds Occupied                          | 0     | 85.71  | 92.39     | 85.92     | 96.08     | 100       | 0     | 85.71  | 92.39     | 85.92     | 96.08     | 100       |
| `pctconfc19inptbedsperchosprep`         | % Hospitals Reporting % Inpatient Beds Occ. by COVID-19            | 0     | 89.77  | 93.53     | 87.35     | 96.46     | 100       | 0     | 89.77  | 93.53     | 87.35     | 96.46     | 100       |
| `pctconffluinptbedsperchosprep`         | % Hospitals Reporting % Inpatient Beds Occ. by Influenza           | 0     | 85.78  | 91.88     | 82.05     | 95.56     | 100       | 0     | 85.78  | 91.88     | 82.05     | 95.56     | 100       |
| `pctconfrsvinptbedsperchosprep`         | % Hospitals Reporting % Inpatient Beds Occ. by RSV                 | 0     | 0      | 0         | 25.92     | 80.95     | 100       | 0     | 0      | 0         | 25.92     | 80.95     | 100       |
| `pctconfc19icubedsperchosprep`          | % Hospitals Reporting % ICU Beds Occ. by COVID-19                  | 0     | 85.29  | 92.32     | 85.5      | 96.08     | 100       | 0     | 85.29  | 92.32     | 85.5      | 96.08     | 100       |
| `pctconffluicubedsperchosprep`          | % Hospitals Reporting % ICU Beds Occ. by Influenza                 | 0     | 81.22  | 90.37     | 80.33     | 94.41     | 100       | 0     | 81.22  | 90.37     | 80.33     | 94.41     | 100       |
| `pctconfrsvicubedsperchosprep`          | % Hospitals Reporting % ICU Beds Occ. by RSV                       | 0     | 0      | 0         | 24.21     | 72.73     | 100       | 0     | 0      | 0         | 24.21     | 72.73     | 100       |
| `pctinptbedsoccadultperchosprep`        | % Hospitals Reporting % Adult Inpatient Beds Occupied              | 0     | 89.56  | 93.5      | 87.27     | 96.43     | 100       | 0     | 89.56  | 93.5      | 87.27     | 96.43     | 100       |
| `pctinptbedsoccpedperchosprep`          | % Hospitals Reporting % Pediatric Inpatient Beds Occupied          | 0     | 80     | 91.01     | 79.9      | 94        | 100       | 0     | 80     | 91.01     | 79.9      | 94        | 100       |
| `pcticubedsoccadultperchosprep`         | % Hospitals Reporting % Adult ICU Beds Occupied                    | 0     | 84.76  | 92.31     | 85.44     | 96.08     | 100       | 0     | 84.76  | 92.31     | 85.44     | 96.08     | 100       |
| `pcticubedsoccpedperchosprep`           | % Hospitals Reporting % Pediatric ICU Beds Occupied                | 0     | 71.03  | 87.5      | 76.63     | 92.92     | 100       | 0     | 71.03  | 87.5      | 76.63     | 92.92     | 100       |
| `pctconfc19inptbedsadultperchosprep`    | % Hospitals Reporting % Adult Inpatient Beds Occ. by COVID-19      | 0     | 89.47  | 93.49     | 87.09     | 96.43     | 100       | 0     | 89.47  | 93.49     | 87.09     | 96.43     | 100       |
| `pctconfc19inptbedspedperchosprep`      | % Hospitals Reporting % Pediatric Inpatient Beds Occ. by COVID-19  | 0     | 79.16  | 91        | 79.75     | 94        | 100       | 0     | 79.16  | 91        | 79.75     | 94        | 100       |
| `pctconfc19icubedsadultperchosprep`     | % Hospitals Reporting % Adult ICU Beds Occ. by COVID-19            | 0     | 84.69  | 92.31     | 85.28     | 96.08     | 100       | 0     | 84.69  | 92.31     | 85.28     | 96.08     | 100       |
| `pctconfc19icubedspedperchosprep`       | % Hospitals Reporting % Pediatric ICU Beds Occ. by COVID-19        | 0     | 24.06  | 81.82     | 62.32     | 92.09     | 100       | 0     | 24.06  | 81.82     | 62.32     | 92.09     | 100       |
| `pctconffluinptbedsadultperchosprep`    | % Hospitals Reporting % Adult Inpatient Beds Occ. by Influenza     | 0     | 0      | 0         | 25.61     | 80        | 100       | 0     | 0      | 0         | 25.61     | 80        | 100       |
| `pctconffluinptbedspedperchosprep`      | % Hospitals Reporting % Pediatric Inpatient Beds Occ. by Influenza | 0     | 0      | 0         | 25.61     | 80        | 100       | 0     | 0      | 0         | 25.61     | 80        | 100       |
| `pctconffluicubedsadultperchosprep`     | % Hospitals Reporting % Adult ICU Beds Occ. by Influenza           | 0     | 0      | 0         | 23.84     | 71.03     | 100       | 0     | 0      | 0         | 23.84     | 71.03     | 100       |
| `pctconffluicubedspedperchosprep`       | % Hospitals Reporting % Pediatric ICU Beds Occ. by Influenza       | 0     | 0      | 0         | 22.4      | 63.28     | 100       | 0     | 0      | 0         | 22.4      | 63.28     | 100       |
| `pctconfrsvinptbedsadultperchosprep`    | % Hospitals Reporting % Adult Inpatient Beds Occ. by RSV           | 0     | 0      | 0         | 25.92     | 80.95     | 100       | 0     | 0      | 0         | 25.92     | 80.95     | 100       |
| `pctconfrsvinptbedspedperchosprep`      | % Hospitals Reporting % Pediatric Inpatient Beds Occ. by RSV       | 0     | 0      | 0         | 25.91     | 80.95     | 100       | 0     | 0      | 0         | 25.91     | 80.95     | 100       |
| `pctconfrsvicubedsadultperchosprep`     | % Hospitals Reporting % Adult ICU Beds Occ. by RSV                 | 0     | 0      | 0         | 24.14     | 72.58     | 100       | 0     | 0      | 0         | 24.14     | 72.58     | 100       |
| `pctconfrsvicubedspedperchosprep`       | % Hospitals Reporting % Pediatric ICU Beds Occ. by RSV             | 0     | 0      | 0         | 22.7      | 64        | 100       | 0     | 0      | 0         | 22.7      | 64        | 100       |
| `pctconfc19hosppatsicuperchosprep`      | % Hospitals Reporting % COVID-19 Inpatients in ICU                 | 0     | 89.36  | 93.43     | 87.16     | 96.21     | 100       | 0     | 89.36  | 93.43     | 87.16     | 96.21     | 100       |
| `pctconfc19hosppatsicuadultperchosprep` | % Hospitals Reporting % Adult COVID-19 Inpatients in ICU           | 0     | 89.35  | 93.43     | 87.15     | 96.21     | 100       | 0     | 89.35  | 93.43     | 87.15     | 96.21     | 100       |
| `pctconfc19hosppatsicupedperchosprep`   | % Hospitals Reporting % Pediatric COVID-19 Inpatients in ICU       | 0     | 25     | 89.8      | 65.68     | 93.55     | 100       | 0     | 25     | 89.8      | 65.68     | 93.55     | 100       |
| `pctconffluhosppatsicuperchosprep`      | % Hospitals Reporting % Influenza Inpatients in ICU                | 0     | 85.71  | 91.84     | 81.98     | 95.45     | 100       | 0     | 85.71  | 91.84     | 81.98     | 95.45     | 100       |
| `pctconffluhosppatsicuadultperchosprep` | % Hospitals Reporting % Adult Influenza Inpatients in ICU          | 0     | 0      | 0         | 25.51     | 80        | 100       | 0     | 0      | 0         | 25.51     | 80        | 100       |
| `pctconffluhosppatsicupedperchosprep`   | % Hospitals Reporting % Pediatric Influenza Inpatients in ICU      | 0     | 0      | 0         | 25.5      | 80        | 100       | 0     | 0      | 0         | 25.5      | 80        | 100       |
| `pctconfrsvhosppatsicuperchosprep`      | % Hospitals Reporting % RSV Inpatients in ICU                      | 0     | 0      | 0         | 25.82     | 80.64     | 100       | 0     | 0      | 0         | 25.82     | 80.64     | 100       |
| `pctconfrsvhosppatsicuadultperchosprep` | % Hospitals Reporting % Adult RSV Inpatients in ICU                | 0     | 0      | 0         | 25.82     | 80.64     | 100       | 0     | 0      | 0         | 25.82     | 80.64     | 100       |
| `pctconfrsvhosppatsicupedperchosprep`   | % Hospitals Reporting % Pediatric RSV Inpatients in ICU            | 0     | 0      | 0         | 25.81     | 80.64     | 100       | 0     | 0      | 0         | 25.81     | 80.64     | 100       |

---

## 16. Week-over-Week Absolute Change in % Hospitals Reporting — Aggregate (27)

| fieldName                        | name                                                                                    | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|----------------------------------+-----------------------------------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `numinptbedsperchosprepabschg`   | Abs. Change in % Hospitals Reporting Inpatient Beds from Prior Week                     | -100  | 0      | 0         | -0.02909  | 0         | 100       | -100  | 0      | 0         | -0.02909  | 0         | 100       |
| `numinptbedsoccperchospre`       | Abs. Change in % Hospitals Reporting Inpatient Beds Occupied from Prior Week            | -100  | 0      | 0         | -0.03491  | 0         | 100       | -100  | 0      | 0         | -0.03491  | 0         | 100       |
| `numicubedsperchosprepabschg`    | Abs. Change in % Hospitals Reporting ICU Beds from Prior Week                           | -100  | 0      | 0         | -0.05015  | 0         | 100       | -100  | 0      | 0         | -0.05015  | 0         | 100       |
| `numicubedsoccperchosprepabschg` | Abs. Change in % Hospitals Reporting ICU Beds Occupied from Prior Week                  | -100  | 0      | 0         | -0.05236  | 0         | 100       | -100  | 0      | 0         | -0.05236  | 0         | 100       |
| `totalconfc19hosppatsperc_1`     | Abs. Change in % Hospitals Reporting COVID-19 Inpatients from Prior Week                | -100  | 0      | 0         | -0.01957  | 0         | 100       | -100  | 0      | 0         | -0.01957  | 0         | 100       |
| `totalconffluhosppatsperc_1`     | Abs. Change in % Hospitals Reporting Influenza Inpatients from Prior Week               | -100  | 0      | 0         | 0.2366    | 0         | 100       | -100  | 0      | 0         | 0.2366    | 0         | 100       |
| `totalconfrsvhosppatsperc_1`     | Abs. Change in % Hospitals Reporting RSV Inpatients from Prior Week                     | -100  | 0      | 0         | 0.246     | 0         | 100       | -100  | 0      | 0         | 0.246     | 0         | 100       |
| `totalconfc19icupatsperch`       | Abs. Change in % Hospitals Reporting COVID-19 ICU Patients from Prior Week              | -100  | 0      | 0         | -0.003088 | 0         | 100       | -100  | 0      | 0         | -0.003088 | 0         | 100       |
| `totalconffluicupatsperch`       | Abs. Change in % Hospitals Reporting Influenza ICU Patients from Prior Week             | -100  | 0      | 0         | 0.2366    | 0         | 100       | -100  | 0      | 0         | 0.2366    | 0         | 100       |
| `totalconfrsvicupatsperch`       | Abs. Change in % Hospitals Reporting RSV ICU Patients from Prior Week                   | -100  | 0      | 0         | 0.246     | 0         | 100       | -100  | 0      | 0         | 0.246     | 0         | 100       |
| `totalconfc19newadmpedper_1`     | Abs. Change in % Hospitals Reporting Pediatric COVID-19 Admissions from Prior Week      | -100  | 0      | 0         | 0.01408   | 0         | 100       | -100  | 0      | 0         | 0.01408   | 0         | 100       |
| `totalconfc19newadmadultp_1`     | Abs. Change in % Hospitals Reporting Adult COVID-19 Admissions from Prior Week          | -100  | 0      | 0         | -0.005964 | 0         | 100       | -100  | 0      | 0         | -0.005964 | 0         | 100       |
| `totalconfc19newadmpercho`       | Abs. Change in % Hospitals Reporting COVID-19 Admissions from Prior Week                | -100  | 0      | 0         | -0.008063 | 0         | 100       | -100  | 0      | 0         | -0.008063 | 0         | 100       |
| `totalconfflunewadmpedper_1`     | Abs. Change in % Hospitals Reporting Pediatric Influenza Admissions from Prior Week     | -100  | 0      | 0         | 0.2461    | 0         | 100       | -100  | 0      | 0         | 0.2461    | 0         | 100       |
| `totalconfflunewadmadultp_1`     | Abs. Change in % Hospitals Reporting Adult Influenza Admissions from Prior Week         | -100  | 0      | 0         | 0.2461    | 0         | 100       | -100  | 0      | 0         | 0.2461    | 0         | 100       |
| `totalconfflunewadmpercho`       | Abs. Change in % Hospitals Reporting Influenza Admissions from Prior Week               | -100  | 0      | 0         | 0.2367    | 0         | 100       | -100  | 0      | 0         | 0.2367    | 0         | 100       |
| `totalconfrsvnewadmpedper_1`     | Abs. Change in % Hospitals Reporting Pediatric RSV Admissions from Prior Week           | -100  | 0      | 0         | 0.2461    | 0         | 100       | -100  | 0      | 0         | 0.2461    | 0         | 100       |
| `totalconfrsvnewadmadultp_1`     | Abs. Change in % Hospitals Reporting Adult RSV Admissions from Prior Week               | -100  | 0      | 0         | 0.2461    | 0         | 100       | -100  | 0      | 0         | 0.2461    | 0         | 100       |
| `totalconfrsvnewadmpercho`       | Abs. Change in % Hospitals Reporting RSV Admissions from Prior Week                     | -100  | 0      | 0         | 0.2461    | 0         | 100       | -100  | 0      | 0         | 0.2461    | 0         | 100       |
| `pctinptbedsoccperchospre`       | Abs. Change in % Hospitals Reporting % Inpatient Beds Occupied from Prior Week          | -100  | 0      | 0         | -0.02825  | 0         | 100       | -100  | 0      | 0         | -0.02825  | 0         | 100       |
| `pcticubedsoccperchosprepabschg` | Abs. Change in % Hospitals Reporting % ICU Beds Occupied from Prior Week                | -100  | 0      | 0         | -0.04767  | 0         | 100       | -100  | 0      | 0         | -0.04767  | 0         | 100       |
| `pctconfc19inptbedspercho`       | Abs. Change in % Hospitals Reporting % Inpatient Beds Occ. by COVID-19 from Prior Week  | -100  | 0      | 0         | -0.005082 | 0         | 100       | -100  | 0      | 0         | -0.005082 | 0         | 100       |
| `pctconffluinptbedspercho`       | Abs. Change in % Hospitals Reporting % Inpatient Beds Occ. by Influenza from Prior Week | -100  | 0      | 0         | 0.2366    | 0         | 100       | -100  | 0      | 0         | 0.2366    | 0         | 100       |
| `pctconfrsvinptbedspercho`       | Abs. Change in % Hospitals Reporting % Inpatient Beds Occ. by RSV from Prior Week       | -100  | 0      | 0         | 0.246     | 0         | 100       | -100  | 0      | 0         | 0.246     | 0         | 100       |
| `pctconfc19icubedsperchos`       | Abs. Change in % Hospitals Reporting % ICU Beds Occ. by COVID-19 from Prior Week        | -100  | 0      | 0         | -0.01279  | 0         | 100       | -100  | 0      | 0         | -0.01279  | 0         | 100       |
| `pctconffluicubedsperchos`       | Abs. Change in % Hospitals Reporting % ICU Beds Occ. by Influenza from Prior Week       | -100  | 0      | 0         | 0.2195    | 0         | 100       | -100  | 0      | 0         | 0.2195    | 0         | 100       |
| `pctconfrsvicubedsperchos`       | Abs. Change in % Hospitals Reporting % ICU Beds Occ. by RSV from Prior Week             | -100  | 0      | 0         | 0.2289    | 0         | 100       | -100  | 0      | 0         | 0.2289    | 0         | 100       |

---

## 17. Week-over-Week Absolute Change in % Hospitals Reporting — Age-Stratified Bed Metrics (25)

| fieldName                                     | name                                                                                              | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-----------------------------------------------+---------------------------------------------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `pctinptbedsoccadultperchosprepabschg`        | Abs. Change in % Hospitals Reporting % Adult Inpatient Beds Occupied from Prior Week              | -100  | 0      | 0         | 0.01472   | 0         | 100       | -100  | 0      | 0         | 0.01472   | 0         | 100       |
| `pctinptbedsoccpedperchosprepabschg`          | Abs. Change in % Hospitals Reporting % Pediatric Inpatient Beds Occupied from Prior Week          | -100  | 0      | 0         | 0.06218   | 0         | 100       | -100  | 0      | 0         | 0.06218   | 0         | 100       |
| `pcticubedsoccadultperchosprepabschg`         | Abs. Change in % Hospitals Reporting % Adult ICU Beds Occupied from Prior Week                    | -100  | 0      | 0         | 0.001616  | 0         | 100       | -100  | 0      | 0         | 0.001616  | 0         | 100       |
| `pcticubedsoccpedperchosprepabschg`           | Abs. Change in % Hospitals Reporting % Pediatric ICU Beds Occupied from Prior Week                | -100  | 0      | 0         | 0.04034   | 0         | 100       | -100  | 0      | 0         | 0.04034   | 0         | 100       |
| `pctconfc19inptbedsadultperchosprepabschg`    | Abs. Change in % Hospitals Reporting % Adult Inpatient Beds Occ. by COVID-19 from Prior Week      | -100  | 0      | 0         | 0.0235    | 0         | 100       | -100  | 0      | 0         | 0.0235    | 0         | 100       |
| `pctconfc19inptbedspedperchosprepabschg`      | Abs. Change in % Hospitals Reporting % Pediatric Inpatient Beds Occ. by COVID-19 from Prior Week  | -100  | 0      | 0         | 0.06794   | 0         | 100       | -100  | 0      | 0         | 0.06794   | 0         | 100       |
| `pctconfc19icubedsadultperchosprepabschg`     | Abs. Change in % Hospitals Reporting % Adult ICU Beds Occ. by COVID-19 from Prior Week            | -100  | 0      | 0         | 0.005654  | 0         | 100       | -100  | 0      | 0         | 0.005654  | 0         | 100       |
| `pctconfc19icubedspedperchosprepabschg`       | Abs. Change in % Hospitals Reporting % Pediatric ICU Beds Occ. by COVID-19 from Prior Week        | -100  | 0      | 0         | 0.04944   | 0         | 100       | -100  | 0      | 0         | 0.04944   | 0         | 100       |
| `pctconffluinptbedsadultperchosprepabschg`    | Abs. Change in % Hospitals Reporting % Adult Inpatient Beds Occ. by Influenza from Prior Week     | -100  | 0      | 0         | 0.246     | 0         | 100       | -100  | 0      | 0         | 0.246     | 0         | 100       |
| `pctconffluinptbedspedperchosprepabschg`      | Abs. Change in % Hospitals Reporting % Pediatric Inpatient Beds Occ. by Influenza from Prior Week | -100  | 0      | 0         | 0.246     | 0         | 100       | -100  | 0      | 0         | 0.246     | 0         | 100       |
| `pctconffluicubedsadultperchosprepabschg`     | Abs. Change in % Hospitals Reporting % Adult ICU Beds Occ. by Influenza from Prior Week           | -100  | 0      | 0         | 0.2283    | 0         | 100       | -100  | 0      | 0         | 0.2283    | 0         | 100       |
| `pctconffluicubedspedperchosprepabschg`       | Abs. Change in % Hospitals Reporting % Pediatric ICU Beds Occ. by Influenza from Prior Week       | -100  | 0      | 0         | 0.2138    | 0         | 100       | -100  | 0      | 0         | 0.2138    | 0         | 100       |
| `pctconfrsvinptbedsadultperchosprepabschg`    | Abs. Change in % Hospitals Reporting % Adult Inpatient Beds Occ. by RSV from Prior Week           | -100  | 0      | 0         | 0.246     | 0         | 100       | -100  | 0      | 0         | 0.246     | 0         | 100       |
| `pctconfrsvinptbedspedperchosprepabschg`      | Abs. Change in % Hospitals Reporting % Pediatric Inpatient Beds Occ. by RSV from Prior Week       | -100  | 0      | 0         | 0.246     | 0         | 100       | -100  | 0      | 0         | 0.246     | 0         | 100       |
| `pctconfrsvicubedsadultperchosprepabschg`     | Abs. Change in % Hospitals Reporting % Adult ICU Beds Occ. by RSV from Prior Week                 | -100  | 0      | 0         | 0.2283    | 0         | 100       | -100  | 0      | 0         | 0.2283    | 0         | 100       |
| `pctconfrsvicubedspedperchosprepabschg`       | Abs. Change in % Hospitals Reporting % Pediatric ICU Beds Occ. by RSV from Prior Week             | -100  | 0      | 0         | 0.2138    | 0         | 100       | -100  | 0      | 0         | 0.2138    | 0         | 100       |
| `pctconfc19hosppatsicuperchosprepabschg`      | Abs. Change in % Hospitals Reporting % COVID-19 Inpatients in ICU from Prior Week                 | -100  | 0      | 0         | 0.001241  | 0         | 100       | -100  | 0      | 0         | 0.001241  | 0         | 100       |
| `pctconfc19hosppatsicuadultperchosprepabschg` | Abs. Change in % Hospitals Reporting % Adult COVID-19 Inpatients in ICU from Prior Week           | -100  | 0      | 0         | 0.00165   | 0         | 100       | -100  | 0      | 0         | 0.00165   | 0         | 100       |
| `pctconfc19hosppatsicupedperchosprepabschg`   | Abs. Change in % Hospitals Reporting % Pediatric COVID-19 Inpatients in ICU from Prior Week       | -100  | 0      | 0         | 0.05179   | 0         | 100       | -100  | 0      | 0         | 0.05179   | 0         | 100       |
| `pctconffluhosppatsicuperchosprepabschg`      | Abs. Change in % Hospitals Reporting % Influenza Inpatients in ICU from Prior Week                | -100  | 0      | 0         | 0.2365    | 0         | 100       | -100  | 0      | 0         | 0.2365    | 0         | 100       |
| `pctconffluhosppatsicuadultperchosprepabschg` | Abs. Change in % Hospitals Reporting % Adult Influenza Inpatients in ICU from Prior Week          | -100  | 0      | 0         | 0.2459    | 0         | 100       | -100  | 0      | 0         | 0.2459    | 0         | 100       |
| `pctconffluhosppatsicupedperchosprepabschg`   | Abs. Change in % Hospitals Reporting % Pediatric Influenza Inpatients in ICU from Prior Week      | -100  | 0      | 0         | 0.2459    | 0         | 100       | -100  | 0      | 0         | 0.2459    | 0         | 100       |
| `pctconfrsvhosppatsicuperchosprepabschg`      | Abs. Change in % Hospitals Reporting % RSV Inpatients in ICU from Prior Week                      | -100  | 0      | 0         | 0.2459    | 0         | 100       | -100  | 0      | 0         | 0.2459    | 0         | 100       |
| `pctconfrsvhosppatsicuadultperchosprepabschg` | Abs. Change in % Hospitals Reporting % Adult RSV Inpatients in ICU from Prior Week                | -100  | 0      | 0         | 0.2459    | 0         | 100       | -100  | 0      | 0         | 0.2459    | 0         | 100       |
| `pctconfrsvhosppatsicupedperchosprepabschg`   | Abs. Change in % Hospitals Reporting % Pediatric RSV Inpatients in ICU from Prior Week            | -100  | 0      | 0         | 0.2459    | 0         | 100       | -100  | 0      | 0         | 0.2459    | 0         | 100       |

---

## 18. Reporting Threshold Binary Flags (6)

Binary indicator: 1 if the jurisdiction meets the threshold, 0 otherwise.

| fieldName                                 | name                                                           | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-------------------------------------------+----------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `totalconfc19newadmperchosprepabove80pct` | % Hospitals Reporting Total New COVID-19 Admissions Above 80%  | 0     | 1      | 1         | 0.8872    | 1         | 1         | 0     | 1      | 1         | 0.8872    | 1         | 1         |
| `totalconfc19newadmperchosprepabove90pct` | % Hospitals Reporting Total New COVID-19 Admissions Above 90%  | 0     | 1      | 1         | 0.7579    | 1         | 1         | 0     | 1      | 1         | 0.7579    | 1         | 1         |
| `totalconfflunewadmperchosprepabove80pct` | % Hospitals Reporting Total New Influenza Admissions Above 80% | 0     | 1      | 1         | 0.8114    | 1         | 1         | 0     | 1      | 1         | 0.8114    | 1         | 1         |
| `totalconfflunewadmperchosprepabove90pct` | % Hospitals Reporting Total New Influenza Admissions Above 90% | 0     | 0      | 1         | 0.6326    | 1         | 1         | 0     | 0      | 1         | 0.6326    | 1         | 1         |
| `totalconfrsvnewadmperchosprepabove80pct` | % Hospitals Reporting Total New RSV Admissions Above 80%       | 0     | 0      | 0         | 0.2534    | 1         | 1         | 0     | 0      | 0         | 0.2534    | 1         | 1         |
| `totalconfrsvnewadmperchosprepabove90pct` | % Hospitals Reporting Total New RSV Admissions Above 90%       | 0     | 0      | 0         | 0.2024    | 0         | 1         | 0     | 0      | 0         | 0.2024    | 0         | 1         |

---

## 19. Season / Cumulative Totals (5)

| fieldName                                 | name                                                                                      | description                                                 | min   | q25    | median    | mean      | q75       | max       | min   | q25    | median    | mean      | q75       | max       |
|-------------------------------------------+-------------------------------------------------------------------------------------------+-------------------------------------------------------------+-------+--------+-----------+-----------+-----------+-----------+-------+--------+-----------+-----------+-----------+-----------|
| `respseason`                              | Respiratory Virus Season                                                                  | Season label (epi week 40 of year N to week 39 of year N+1) |       |        |           |           |           |           |       |        |           |           |           |           |
| `totalconfc19newadmcumulativeseasonalsum` | Cumulative Seasonal Total Confirmed New COVID-19 Admissions                               | Season-to-date sum                                          | 0     | 1344   | 5746      | 3.494e+04 | 22620     | 3160216   | 0     | 1344   | 5746      | 3.494e+04 | 22620     | 3160216   |
| `totalconfflunewadmcumulativeseasonalsum` | Cumulative Seasonal Total Confirmed New Influenza Admissions                              | Season-to-date sum                                          | 0     | 68     | 776       | 6807      | 4283      | 565859    | 0     | 68     | 776       | 6807      | 4283      | 565859    |
| `totalconfrsvnewadmcumulativeseasonalsum` | Cumulative Seasonal Total Confirmed New RSV Admissions                                    | Season-to-date sum                                          | 0     | 0      | 0         | 1338      | 101       | 187177    | 0     | 0      | 0         | 1338      | 101       | 187177    |
| `totalconfnewadmcumulativeseasonalsum`    | Cumulative Seasonal Total Confirmed New Respiratory Admissions (COVID-19, Influenza, RSV) | Season-to-date sum across all three pathogens               | 0     | 2288   | 9150      | 4.308e+04 | 3.15e+04  | 3180804   | 0     | 2288   | 9150      | 4.308e+04 | 3.15e+04  | 3180804   |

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
