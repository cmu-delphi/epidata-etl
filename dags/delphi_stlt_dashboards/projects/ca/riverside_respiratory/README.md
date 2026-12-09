# ca/riverside_respiratory

Riverside University Health System – Public Health, **Riverside County Respiratory Dashboard**
(Power BI on `app.powerbigov.us`), linked from the county's
[infectious and communicable disease data page](https://www.ruhealth.org/public-health/epidemiology-program-evaluation/data-report-statistics/infectious-and-communicable-disease).
The pipeline reads a whole table of the report's data model over plain HTTP
(`fiftystate.common.powerbi_http`, no browser), plus two text measures of the report, and archives the
responses unmodified.

| Raw part | Model table / measures | Canonical measures | County's stated source |
|---|---|---|---|
| `aggregated_weekly_counts` | `aggregated_weekly_counts` (`Date`, `Disease`, `Count`) | `covid_`, `flu_`, `rsv_`, `ili_ed_visits_count` | CDC NSSP (ESSENCE) |
| `labels` | `dimMeasures.date_last_updated`, `dimMeasures.weekending_card_label` | none (used to drop the partial week) | |

All rows are `county` `06065`, `week`, all ages (`stratum` null). History runs from the week ending
2020-10-03 (the table starts with the 2020/2021 season) to the newest complete week: 322 weeks per
measure when first built (newest week ending 2026-11-28).

## Definitions, from the report's info page

- **ED visits:** "Respiratory emergency department (ED) visitation data is obtained via the CDC National
  Syndromic Surveillance Program (NSSP)." Counts include all patients, residents and non-residents
  alike, diagnosed with influenza, COVID-19 and/or RSV during their visit to a Riverside County ED. The
  notes stress that this does not mean the visit was for respiratory symptoms. So these are counts of
  **visits to Riverside County EDs with a diagnosis**, not county residents. The weekly flu PDF says
  flu visits are found with CDC's discharge-diagnosis definition "Influenza DD v1"; the dashboard does
  not name its definitions, presumably the matching DD definitions for COVID-19 and RSV (a guess).
- **Weeks:** counts are aggregated by the MMWR week of the visit (Sunday to Saturday). The table's `Date`
  is the week's Sunday; the dashboard labels the week of 2026-11-22 "11/22 to 11/28", so
  `reference_time` is `Date` + 6 days. Their "flu season" starts with the MMWR week containing
  October 1.
- **Partial week:** the dashboard is updated on Thursdays, so the newest week in the table is incomplete
  (Sunday to Wednesday). The pipeline keeps only weeks ending on or before the report's own
  "Week Ending MM/DD/YYYY" card label (`weekending_card_label`), and raises if that label changes shape.

## Checked against the dashboard (2026-12-09 pull, last updated Thursday 2026-12-03)

- Week of 11/22 to 11/28/2026: flu 490, COVID 75, RSV 26 on the cards; same in canonical.
- Flu, 2024/2025 season, flu week 12 (Sunday 2024-12-22): 1668 on the chart tooltip; canonical has
  1668 for the week ending 2024-12-28, the series peak.
- The season totals on the cards (flu 2917, COVID 772, RSV 106) equal the canonical 2026/2027 weeks
  (2620, 721, 91) **plus** the dropped partial week (297, 51, 15). So the dashboard's season totals
  include the partial week; its week-over-week metrics do not.

## Decisions and open questions

- **`ili` is undefined.** The model's disease table has a fourth value, `ili` ("ili (total ED
  visits)"), that the dashboard does not show and the notes do not define. Each week it is a little above
  the flu count (e.g. 505 vs 490), so it is probably influenza-like illness visits or flu plus ILI, by
  diagnosis or by syndrome; that is a guess. It is loaded as `ili_ed_visits_count`; confirm with the
  county before relying on it. (Other sources use `ili_ed_visit_count`, singular; this one follows the
  `ed_visits` measure word its siblings use.)
- **Overlaps a federal source.** These are NSSP ED data re-served at county level, so not independent of
  Delphi's NSSP source. They are counts, where Delphi's NSSP serves percentages.
- **RSV zeros are real-looking.** 48 weeks of `rsv_ed_visits_count` are 0, all in summers or the
  2020/2021 season; the notes say nothing about suppression, so zeros are loaded as zeros.
- **Not loaded, because none is a weekly series:**
  - `rivcoRegion_seasonal_aggregate`, `AgeGroup_seasonal_aggregate`: whole-season totals by the
    county's five regions (Northwest, Southwest, Mid, Coachella Valley, East, plus "Unknown or Out of
    County") and by age group (00-04, 05-17, 18-44, 45-64, 65+, Unknown). The current season's total
    grows each week and includes the partial week. The regions are the county's own; a region map is
    on the report's second page.
  - `rivcoRegion_weekly_trend`, `AgeGroup_weekly_trend`: only the newest week's percentage changes
    (vs the previous week and the 2- and 4-week averages), derived from counts we do not get.
  - `historicalWeeklyAverages`: the average count per flu week over past seasons, a derived baseline.
  - `date_last_updated` ("Last updated: Thursday, December 3, 2026") would be a truer `report_time`
    than the pull time used now; it is kept in the raw archive.
- **Wastewater** is not in the model: the info page links to WastewaterSCAN for the county's two sites.
- **Weekly influenza PDF** (https://www.ruhealth.org/media/10116, "County of Riverside Weekly
  Influenza Surveillance Report"), not parsed. On 2026-12-09 the link served Issue 6, MMWR week 45
  (11/8-11/14/2026), three weeks behind the dashboard. Influenza only, mostly charts by MMWR week over
  three seasons, split 0-17 / 18+ / all ages. Beyond the dashboard it holds:
  - flu ED visits as a **percentage** of all ED visits (the dashboard has counts only), with activity
    levels; its notes say flu visits are identified with CDC's "Influenza DD v1" syndrome definition
    and that all acute care hospitals in the county report to NSSP;
  - new hospital **admissions** (count and rate per 100,000) and non-ICU and ICU **hospitalization
    percentages**, from NHSN via CDPH's I2D2;
  - lab-reported flu positives and **test positivity**, positives by type (A, B), and Public Health
    Laboratory specimens by subtype (a small table);
  - WastewaterSCAN flu A/B levels for the county's two sites;
  - **flu-coded deaths** by age (Cal-IVRS, ICD-10 J09-J11 in any cause field, residents including
    out-of-state deaths);
  - **vaccinations** of county residents by age and coverage (CAIR via I2D2).

  Almost all of it is in charts, not tables, so a parser would need the numbers from somewhere else.
