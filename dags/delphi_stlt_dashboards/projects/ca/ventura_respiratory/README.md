# ca/ventura_respiratory

Ventura County Public Health, [respiratory illness surveillance dashboard](https://hca.venturacounty.gov/public-health/respiratory-dashboard/)
(Power BI on `app.powerbigov.us`, report `Respiratory_Surveillance_V1`). The pipeline reads whole tables of
the report's data model over plain HTTP (`fiftystate.common.powerbi_http`, no browser) and archives the
responses unmodified.

The dashboard shows only percentages over a 30-day window (ED visits, hospital admissions) or a 180-day
window (deaths), and vaccination rates. The model tables behind them hold **daily counts**, and those are
what is loaded: the numerators and the denominators of every percentage on the page.

| Frame | Model table | Canonical measures | County's stated origin |
|---|---|---|---|
| `epicenter`, all records of the day | `EpiCenter Summary` | `covid_`, `flu_`, `rsv_`, `all_respiratory_ed_visits_count`, `ed_visit_count` | EpiCenter, the county's syndromic surveillance system, "across all hospitals in Ventura County" |
| `epicenter`, records with disposition `Hospitalization` | `EpiCenter Summary` | `covid_`, `flu_`, `rsv_`, `all_respiratory_hosp_admission_count`, `hosp_admission_count` | the same |
| `deaths` | `Death Summary` | `covid_`, `flu_`, `rsv_`, `all_respiratory_death_count`, `all_cause_death_count` | state death registry, Ventura County residents |
| `vaccines` | `Vaccine Summary` | `covid_`, `flu_`, `rsv_vaccine_recipient_count` | CDPH counts of vaccine recipients |

All rows are `county` `06111`, `day`. `reference_time` is the day itself: the visit date, the date of death,
the vaccine table's `DATE`. Everything is a count; no value is a percentage.

Who is counted:

- **ED visits and admissions:** records of hospitals in Ventura County, so visits to its facilities, not
  its residents.
- **Deaths:** Ventura County residents.
- **Vaccine recipients:** Ventura County residents, including those vaccinated outside the county (CDPH
  assigns residence by home ZIP code).

Definitions, from the report's "Information and Methods" page and its pop-up note:

- **ED visits:** "visits to the Emergency Department with patients who met COVID-19, Influenza, or RSV
  criteria using electronic health record classification", compared with "the total Emergency Department
  volume across all hospitals".
- **Hospital admissions:** "hospital admissions with patients who met COVID-19, Influenza, or RSV criteria",
  found from "the disposition information for each patient record". The notes say they are compared with
  "total hospital census"; in the model the denominator is the count of records with disposition
  `Hospitalization` (see below), which is admissions, not a census.
- **Deaths:** deaths "in which COVID-19, Influenza, or RSV were noted as a cause of death as an immediate
  cause of death or an underlying condition", compared with all Ventura County deaths.
- **Vaccinations:** "counts of vaccine recipients from the California Department of Public Health (CDPH)
  that were submitted by vaccine administrators".
- **Timing:** "This Report refreshes every week on Fridays at 12pm." "All the data in this report have a
  time-lag of 7 days."

## How the tables map to the dashboard (verified)

`EpiCenter Summary` has one row per day and `Int_Disposition` (`ED Visit`, `Hospitalization`, `Unknown`),
with counts `COVID`, `Influenza`, `RSV`, `Respiratory Illness` and `Total Records`. The report's formulas
are not public, so the mapping was found by reproducing its own figures for every day from 2019 on:

- The dashboard's **ED visit** percentage is the count summed over **all three dispositions**, divided by
  `Total Records` summed the same way. So `…_ed_visits_count` and `ed_visit_count` are sums over the
  dispositions: an ED record that ended in admission is still an ED visit. Counting only `ED Visit` rows
  does not reproduce the dashboard.
- The dashboard's **hospital admission** percentage is the `Hospitalization` rows alone, over their
  `Total Records`.
- A figure the dashboard shows for date D covers the 30 (or 180) days ending **D minus 7 days**.

With that, the 30-day percentages computed from the loaded counts equal the report's to the last digit on
every day. Checked by eye against the page of 4 December 2026 (windows ending 27 November): COVID ED 0.46%,
flu ED 2.09%, RSV ED 0.12%, COVID admissions 0.36%, flu admissions 1.02%, RSV admissions 0.12%, COVID
deaths (180 days) 0.20%, flu deaths 0.23%, and the chart's 1.04% respiratory ED visits at 17 April 2022.
The vaccine counts summed from 1 August 2026 give the page's 5.18% (COVID) and 11.89% (flu) over one and
the same population, 847,599.

## Decisions and open questions

- **Daily counts are loaded, the dashboard's percentages are not.** They are sums of these counts over a
  moving window and can be rebuilt exactly (above). A 30-day share has no place in the schema's time types.
- **`all_respiratory_…` means COVID-19, flu or RSV**, the source's "Respiratory Illness", not respiratory
  illness in general. A record or death with two of the viruses is counted once, so it can be less than the
  sum of the three.
- **Loaded from 1 January 2018**, where the report's own calendar table starts; nothing earlier can appear
  on the dashboard. The model holds hospital records back to October 2012 (few hospitals before 2015) and
  vaccine dates back to 1924, which are entry errors.
- **The newest days are provisional.** The dashboard holds back the last 7 days; the tables do not, and
  those days are loaded. Deaths are visibly incomplete for the last three weeks or so (1 to 7 deaths a day
  against about 19), and the death table ends about 11 days before the refresh. Expect revisions.
- **Flu vaccine counts stop at 12 October 2026** in the pull of 10 December 2026, while COVID and RSV
  counts run to 3 December. The dashboard's flu vaccination rate (11.89%, against 28.72% last season) is
  built on the same stale counts. Not explained by the source.
- **Null vaccine counts are left out, not loaded as zero.** The table has a row for a day when any of the
  three vaccines has a count, and null for the others. The notes do not say whether null is zero or
  hidden. The smallest COVID count is 6 while flu and RSV go down to 1, so small COVID counts may be
  suppressed. A guess; confirm before treating a missing day as zero.
- **COVID vaccine counts start on 27 August 2026**: only the current season's vaccine is in the table.
- **RSV vaccine counts before 2023** (about 25 a year) predate the RSV vaccines. Presumably another RSV
  product recorded under the same heading; the source does not say. Loaded as published.
- **Vaccine "recipients", not doses:** the columns are `…_RECIP_COUNT` and the notes say recipients. Whether
  a person with two doses in a season is counted twice is not stated.
- **Zeros are real zeros** as far as can be told: counts of 1 and 2 are published throughout, and the
  totals in the model's `Data Updates` table equal the sums of the rows.
- **The flu season on the page starts 1 August** ("Current Season Start 8/1/2026"), though the notes say
  1 September to 30 June.
- **ED and death series overlap other sources.** The hospitals also report to NSSP, and deaths come from
  the state registry behind CDPH's and NCHS's counts; these are not independent measurements.
- **Not loaded:** the split of ED records by disposition (`ED Visit` and `Unknown` separately); the
  vaccination rates (they need population tables the model hides: target population for RSV, total for the
  others); `Report Updates` (the refresh time, 4 December 2026 20:01 UTC at the time of writing, which would
  be a truer report time than the pull time used now); `Data Updates` (row totals and first and last record
  dates); the hidden `Zip Population` and `Age Population` tables.
- **Limits of the method:** a table query returns distinct rows, at most 30,000 a table. The largest table
  has about 14,800 rows and grows by 3 a day, so the limit is about 14 years away. The pipeline raises if a
  table gains or loses a column, a disposition appears that it does not know, a date cannot be read, or a
  day repeats.
