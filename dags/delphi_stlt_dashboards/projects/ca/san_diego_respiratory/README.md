# ca/san_diego_respiratory

San Diego County HHSA publishes its respiratory virus figures in several Tableau Public workbooks.
The pipeline reads four of them (three from Epidemiology, one from the Public Health Laboratory), each through Tableau sessions over plain HTTP
(`fiftystate.tableau.session`, no browser), and archives the server's responses unmodified, one raw
part per response, named `<view>.<part>`.

| Workbook / view | What it gives | Canonical measures (`<p>` is `covid`, `flu` or `rsv`) |
|---|---|---|
| [`DraftRespDash_750/RespDash_750`](https://public.tableau.com/views/DraftRespDash_750/RespDash_750), worksheet `TimeSeriesRolling`; the metric filter is switched to reach hospitalizations and deaths | Weekly counts and rates since July 2021 | `<p>_case_count`, `<p>_case_rate`, `<p>_hosp_admission_count`, `<p>_hosp_admission_rate`, `<p>_death_count`, `<p>_death_rate` |
| [`DraftCombinedUpdates/DashPercPos`](https://public.tableau.com/views/DraftCombinedUpdates/DashPercPos), worksheet `PercPos` | Share of tests positive, weekly since July 2023; tests done, current season only | `<p>_test_positivity_pct`, `<p>_test_count` |
| `DraftCombinedUpdates/DashED`, worksheet `ED` | Share of emergency department visits with the diagnosis, weekly since July 2023; all ED visits, current season only | `<p>_ed_visits_pct`, `ed_visit_count` |
| `DraftCombinedUpdates/DashDeaths`, worksheet `Deaths` | Share of all deaths, recent weeks only (flu about a year, the others the current season) | `<p>_death_pct` |
| [`COVID-19Syndromic/Syndromic`](https://public.tableau.com/views/COVID-19Syndromic/Syndromic), worksheet `Syndrome` | Share of ED visits by syndrome, weekly since January 2020, from 19 emergency departments | `all_respiratory_ed_visits_pct`, `ili_ed_visits_pct`, `cli_ed_visits_pct` |
| [`SDPHL_WW_ddPCR`](https://public.tableau.com/views/SDPHL_WW_ddPCR/SARS-CoV-2), views `SARS-CoV-2`, `InfluenzaA`, `InfluenzaB`, `RSV` (worksheets `SC2`, `FLU-A`, `FLU-B`, `RSVsource`); the site filter is switched to each of the three plants | Wastewater, PMMoV-normalized, per plant and sample day. The county lab's own ddPCR results since September 2025 (`SDPHL`), and the earlier labs' results the dashboard keeps for history: UCSD SEARCH (COVID-19, 2021/22 to Oct–Nov 2025) and CDPH (Point Loma only, influenza A from Dec 2022 and RSV from Mar 2023, to Nov 2025) | `<w>_wastewater_index` (SDPHL), `covid_ucsd_wastewater_index`, `flu_a_cdph_wastewater_index`, `rsv_cdph_wastewater_index`; `<w>` is `covid`, `flu_a`, `flu_b` or `rsv` |

The Epidemiology rows are `county` `06073`, `week`, with `reference_time` the Saturday the dashboard gives as
the week's end. The wastewater rows are `wastewater_site` (the plant's name as the dashboard writes it:
`Encina`, `Point Loma`, `South Bay`), `day`, with `reference_time` the sample date. Rates are per 100,000; the dashboard shows death rates per million, which are divided by 10.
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

## Wastewater

The page is the Public Health Laboratory's
[Wastewater Surveillance Dashboard](https://www.sandiegocounty.gov/content/sdc/hhsa/programs/phs/phs_laboratory/WastewaterDashboard.html)
(read 2026-12-14). It says: SARS-CoV-2, influenza A, influenza B and RSV by droplet digital PCR from the
three plants; "Wastewater data are normalized using pepper mild mottle virus (PMMoV)"; data "are updated
biweekly and subject to change"; historical data from SEARCH (UCSD) and CDPH; SDPHL took over testing on
December 1, 2025, after a parallel period; the plants serve very different populations, so compare trends
within a site only. Each plant is sampled three to five days a week.

### Wastewater sites

Checked against CDPH's Cal-SuWers file (data.chhs.ca.gov, pulled 2026-12-14) and Epidata's `nwss` sewershed
crosswalk and `aux_data` (2026-12-14). Cal-SuWers has two San Diego County sites, `06073-001-01-00-00` and
`06073-002-01-00-00`; `nwss` has two, `145` and `146`. The Cal-SuWers file on disk has no plant names,
counties or populations (its columns are site, date, source, target, concentration, PMMoV), so those come
from `nwss`.

| Site (`geo`) | Plant | Cal-SuWers `site_id` | `nwss` sewershed | Counties served, population | How sure |
|---|---|---|---|---|---|
| `Point Loma` | Point Loma Wastewater Treatment Plant (City of San Diego Metro system) | `06073-001-01-00-00` | `145` | San Diego; 2,200,000 (`nwss` `population_served`) | Judgement, strong. The dashboard's CDPH (historical) influenza A and RSV are dated on 415 of 416 and 389 of 390 of the sample dates of CDPH's Drinking Water and Radiation Lab at `06073-001` (rank correlation 0.78 and 0.86). `145` and `06073-001` begin on the same days for both providers (State 2020-12-07, WastewaterSCAN 2022-08-07). No file names the plant. |
| `Encina` | Encina Water Pollution Control Facility, Carlsbad (Encina Wastewater Authority) | none | none | not in either file | Exact absence: no other San Diego site in either file. |
| `South Bay` | South Bay Water Reclamation Plant, San Diego | none | none | not in either file | Exact absence, as above. |

`06073-002-01-00-00` / `nwss` `146` (WastewaterSCAN only, Dec 2022 to Mar 2023, 1,600,000 served) is none of
the three dashboard plants as far as dates show; not identified.

### Overlap with Epidata

- **Encina and South Bay are in neither Cal-SuWers nor `nwss`**: new data.
- **Point Loma is in `nwss` (`145`) twice**, from CDPH's lab (State_Territory) and WastewaterSCAN, but not
  from the county lab: SDPHL's results are not in Cal-SuWers under any data source. They track those series
  (rank correlation 0.58 to 0.79 on shared days) without matching them, so they are not identical.
- **Timeliness is not measured.** The newest sample at Point Loma, 2026-12-02, is on this dashboard by
  2026-12-14 and reached Epidata's `nwss` on 2026-12-11 (`report_ts_actual`). The dashboard has no update
  time, so whether it is earlier will show only in the lake's versions.
- **The historical series overlap too**: CDPH (historical) is the CDPH lab's Point Loma series in a
  different scale (not identical to CDPH's file), and UCSD SEARCH is in neither file.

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
- **Wastewater is `_index`: the scale is not stated.** The page says only that values are
  PMMoV-normalized, and the axis is not in the data. Against CDPH's file for Point Loma on the same days the
  values come out near 1e6 × target/PMMoV (medians 0.7e6 to 1.2e6, with a wide spread), so they are
  probably per million PMMoV copies; loaded as shown, not rescaled.
- **Zero is "not detected"** (judgement): influenza and RSV have many zeros, COVID-19 none. The page says
  samples below detection are "Not calculated" in the summary table; the chart plots them as 0, and they are
  loaded as 0.
- **Repeated values.** A plant's value sometimes repeats on the next sample day exactly (Encina 36 of 276
  COVID-19 samples, e.g. 2026-11-23 and 2026-11-25 equal to the day before). Loaded as shown; maybe composite
  samples, maybe carried forward.
- **History series are separate measures** (`…_ucsd_…`, `…_cdph_…`), not spliced onto SDPHL's: different labs
  and methods, overlapping in Sept–Nov 2025. Canary tags them the same as SDPHL's series (pathogen,
  wastewater, index); only the name tells them apart.
- **Not loaded from the wastewater page:** the summary table (`SD_Wastewater_Summary/Dashboard1`: drawn on the
  server as an image, refuses the data commands, and shows only a current level and trend per site, including
  WastewaterSCAN's other pathogens) and the variant workbook (`SDPHL_WW_Sequencing/Dashboard1`: SARS-CoV-2
  lineage shares per plant since 2021, 5 MB a session, not an indicator series).
- **The wastewater site filter's field** is read from each tab's first response (it holds the datasource id),
  and every response's chart title ("SARS-CoV-2 at Encina") must name the plant asked for.
- **The ED syndromic page** linked from the county's COVID-19 pages
  (`2019-nCoV/status/COVID19_Emergency_Department_Syndromic_Data.html`) embeds `COVID-19Syndromic/Syndromic`,
  already read here. The page says it is "no longer current"; the workbook is (week ending 2026-11-28 on
  2026-12-13).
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
