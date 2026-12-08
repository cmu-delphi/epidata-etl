# ca/san_diego_respiratory

San Diego County HHSA, [respiratory virus surveillance dashboard](https://public.tableau.com/views/DraftRespDash_750/RespDash_750)
on Tableau Public. The pipeline opens a Tableau session over plain HTTP (`fiftystate.tableau.session`,
no browser) and archives the server's responses unmodified: the dashboard as it first loads (cases),
then once more after switching its metric filter to hospitalizations, and again for deaths.

Rows come from the `TimeSeriesRolling` worksheet: one per week, virus and metric, every week since
July 2021.

| Dashboard metric | Canonical measures (`<p>` is `covid`, `flu` or `rsv`) |
|---|---|
| Cases | `<p>_case_count`, `<p>_case_rate` |
| Hospitalizations | `<p>_hosp_admission_count`, `<p>_hosp_admission_rate` |
| Deaths | `<p>_death_count`, `<p>_death_rate` |

All rows are `county` `06073`, `week`, with `reference_time` the Saturday the dashboard gives as the
week's end. Rates are per 100,000; the dashboard shows death rates per million, which are divided by 10.

## Decisions and open questions

- **Death rates are age-adjusted** (US 2000 standard population), per the dashboard's footnote; case
  and hospitalization rates are crude. The measure name does not say so.
- **Hospitalization data for COVID-19 and influenza are missing between 2024-04-30 and 2024-11-02**,
  per the footnote. Whatever the dashboard shows for those weeks is loaded as is; check before using
  that stretch.
- **Week 53:** the footnote says that in a 52-week year, week 52 is repeated in place of week 53 on
  the season-over-season chart. Rows are keyed by the actual week-ending date, so a repeat would
  collide; `drop_key_conflicts` removes any that disagree.
- **Not loaded yet:** the demographic breakdown (`DemoBars`: share of each metric by age group,
  race/ethnicity and sex, current season only), the county's other Tableau dashboards (emergency
  department syndromic, wastewater) and the weekly PDF report.
- **`report_time` is the time of the pull.** The dashboard's `Date` worksheet carries an update date
  that would be a truer report time.
- **Every pull differs byte for byte** (session ids in the responses), so the raw-digest check never
  skips a run.
- The field name of the metric filter (`_METRIC_FIELD`) contains the workbook's datasource id. If the
  county republishes the workbook from scratch it will change, and the pull fails loudly.
