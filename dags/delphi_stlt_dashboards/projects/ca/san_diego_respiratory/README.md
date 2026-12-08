# ca/san_diego_respiratory

San Diego County HHSA publishes its respiratory virus figures in several Tableau Public workbooks.
The pipeline reads three of them, each through Tableau sessions over plain HTTP
(`fiftystate.tableau.session`, no browser), and archives the server's responses unmodified, one raw
part per response, named `<view>.<part>`.

| Workbook / view | What it gives | Canonical measures (`<p>` is `covid`, `flu` or `rsv`) |
|---|---|---|
| [`DraftRespDash_750/RespDash_750`](https://public.tableau.com/views/DraftRespDash_750/RespDash_750), worksheet `TimeSeriesRolling`; the metric filter is switched to reach hospitalizations and deaths | Weekly counts and rates since July 2021 | `<p>_case_count`, `<p>_case_rate`, `<p>_hosp_admission_count`, `<p>_hosp_admission_rate`, `<p>_death_count`, `<p>_death_rate` |
| [`DraftCombinedUpdates/DashPercPos`](https://public.tableau.com/views/DraftCombinedUpdates/DashPercPos), worksheet `PercPos` | Share of tests positive, weekly since July 2023; tests done, current season only | `<p>_test_positivity_pct`, `<p>_test_count` |
| `DraftCombinedUpdates/DashED`, worksheet `ED` | Share of emergency department visits with the diagnosis, weekly since July 2023; all ED visits, current season only | `<p>_ed_visits_pct`, `ed_visit_count` |
| `DraftCombinedUpdates/DashDeaths`, worksheet `Deaths` | Share of all deaths, recent weeks only (flu about a year, the others the current season) | `<p>_death_pct` |
| [`COVID-19Syndromic/Syndromic`](https://public.tableau.com/views/COVID-19Syndromic/Syndromic), worksheet `Syndrome` | Share of ED visits by syndrome, weekly since January 2020, from 19 emergency departments | `all_respiratory_ed_visits_pct`, `ili_ed_visits_pct`, `cli_ed_visits_pct` |

All rows are `county` `06073`, `week`, with `reference_time` the Saturday the dashboard gives as the
week's end. Rates are per 100,000; the dashboard shows death rates per million, which are divided by 10.
Shares are published as fractions in the combined workbook and multiplied by 100.

## What the figures are

From the county's [supplemental information](https://www.sandiegocounty.gov/content/dam/sdc/hhsa/programs/phs/Epidemiology/SDC_Respiratory_Surveillance_Supplemental_Information.pdf)
(read 2026-12-08):

- **Cases** are reports in the state's WebCMR system, by episode date.
- **Hospitalizations** are all admissions hospitals report to NHSN, by admission date. They include
  people who do not live in the county.
- **Deaths** are from death certificates (VRBIS), by date of death. Recent weeks are incomplete and
  fill in later.
- **The 2024 hole in hospitalizations** (COVID-19 and influenza missing 2024-04-30 to 2024-11-02, RSV
  nothing before 2024-11-02) is the lapse of the federal NHSN reporting mandate.
- **Syndromes are not mutually exclusive.** COVID-like illness is fever with cough, shortness of
  breath or difficulty breathing, or a coronavirus diagnosis code.

## Decisions and open questions

- **Death rates are age-adjusted** (US 2000 standard population), per the dashboard's footnote; case
  and hospitalization rates are crude. The measure name does not say so.
- **Hospitalization rows inside the 2024 hole** are loaded as the dashboard shows them; check before
  using that stretch.
- **Which dashboard is current.** The county page embedded `DraftRespDash_750` until late 2026 and now
  embeds `DraftCombinedUpdates`, which has no case counts. The old workbook is still served and still
  updated (its `Date` sheet said 2026-12-02 on 2026-12-08). If it stops, cases, rates and the long
  hospitalization and death history stop with it; `DraftCombinedUpdates/DashHosp` carries current-season
  hospital admission counts and is not read while the old workbook lasts.
- **Wastewater is not loaded.** The county's `SD_Wastewater_Summary/Dashboard1` is drawn on the server
  as an image and refuses the data commands, and it only shows a current level and trend per site, no
  series. The lab's public files (`andersen-lab/SARS-CoV-2_WasteWater_San-Diego` on GitHub) stop in
  November 2025.
- **Activity levels** (very low to high, per virus, in the combined workbook) are categorical and not
  loaded.
- **Week 53:** the footnote says that in a 52-week year, week 52 is repeated in place of week 53 on
  the season-over-season chart. Rows are keyed by the actual week-ending date, so a repeat would
  collide; `drop_key_conflicts` removes any that disagree.
- **Not loaded yet:** the demographic breakdown (`DemoBars`: share of each metric by age group,
  race/ethnicity and sex, current season only) and the weekly PDF report.
- **`report_time` is the time of the pull.** The dashboard's `Date` worksheet carries an update date
  that would be a truer report time.
- **Every pull differs byte for byte** (session ids in the responses), so the raw-digest check never
  skips a run.
- **A worksheet drawn as several panes** (the line and the shaded level bands behind it) is decoded
  pane by pane; the band rows have no week and are dropped.
- The field name of the metric filter (`_METRIC_FIELD`) contains the workbook's datasource id. If the
  county republishes the workbook from scratch it will change, and the pull fails loudly.
