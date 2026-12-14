# ca/cdph_wastewater

California Department of Public Health, [Wastewater Surveillance Data, California](https://data.chhs.ca.gov/dataset/wastewater-surveillance-data-california)
on the CHHS open-data portal (CKAN): the California Surveillance of Wastewaters (Cal-SuWers) network's results, one
row per sample and PCR target, in the columns of the CDC NWSS data dictionary (a CDPH-modified copy, v5.2.2, is a
resource of the same package). The same results are submitted to CDC's NWSS. Resource
`2742b824-3736-4292-90a9-7fad98e94c06`, "Wastewater Surveillance, California", `accrual_periodicity` daily.

The CSV download is 458 MB (440,753 rows, about 100 columns, measured 2026-12-14), so the pipeline never fetches it.
It reads the resource through the portal's **datastore API** (`datastore_search`, `records_format=csv`): the seven
respiratory targets only, eleven columns, sorted by `_id`, in pages of 50,000 rows (the portal's cap), plus one
`distinct` request listing every target, gene target and program in the file, plus one `distinct` request for the
site table (below). Raw parts are the unmodified JSON responses (`page_000.json` …, `targets.json`, `sites.json`).

| Frame | Rows read | Canonical measures | Geography, time step |
|---|---|---|---|
| `samples` | `pcr_target` in `sars-cov-2`, `fluav`, `flubv`, `rsv`, `fluav h1`, `fluav h3`, `fluav h5` (311,787 rows on 2026-12-14) | `covid_`, `flu_a_`, `flu_b_`, `rsv_`, `flu_a_h1_`, `flu_a_h3_`, `flu_a_h5_wastewater_ratio` | `wastewater_site` (117 sites, CDPH `site_id`), day of sample; `stratum` `program=<slug>` |

## What is loaded

- **`<pathogen>_wastewater_ratio` = `pcr_target_avg_conc` / `hum_frac_mic_conc`**, the target's concentration divided
  by the concentration of pepper mild mottle virus (PMMoV, `hum_frac_target_mic`) in the same sample. **The ratio is
  computed here**; the file publishes the two concentrations. Both are in the sample's own units (`copies/g dry
  sludge` for solids, `copies/L wastewater` for liquid), and the pipeline fails if they differ, so the ratio has no
  unit. Checked against Santa Clara County's dashboard (`ca/santa_clara_respiratory`, which publishes `N_PMMoV` etc.
  for the same four SCAN plants): from 2023-06-24 on, 19,683 of the 19,685 plant-target-days both hold are equal
  to floating-point precision (COVID, flu A, flu B, RSV). See the decisions below for the earlier days.
- **Per program.** `data_source` is the program that produced the sample. Several have sampled the same plant,
  sometimes on the same day (14,674 site-target-days have two), in different matrices and units, so each program is
  its own series, in `stratum`: `wastewaterscan` (WastewaterSCAN), `scan` (Sewage Coronavirus Alert Network),
  `cdc_verily` (CDC NWSS Commercial Contract, Verily), `cdph_verily` (CDPH NWSS analyzed by Verily), `cdph_dwrl` (CDPH
  Drinking Water and Radiation Lab), `hcvt` (Healthy Central Valley Together), `ucb_covid_web` (UCB/Covid-WEB),
  `cdph_pilot` (CDPH NWSS pilot labs), `county_biobot`, `county_gt_molecular`. An unknown program fails the run.
  **Compare a series with its own history; ratios from solids and from liquid are on different scales.**
- **Daily, at full resolution:** `reference_time` is `sample_collect_date` ("for composite samples, the date on which
  sample collection began"), `time_type="day"`. Sites are sampled one to seven times a week.
- **Below the limit of detection is 0.** Every row with `pcr_target_below_lod` = yes has concentration 0, and every 0
  is below the LOD (the dictionary: "enter 0 if no amplification occurred"). Loaded as 0, so a 0 means "not
  detected above this lab's LOD", not a measured absence. Share of zeros: COVID 3%, flu A 49%, RSV 50%, flu B 72%,
  H1 66%, H3 79%, H5 94%.

## Geography

`geo` is the CDPH/NWSS `site_id`, "nationally unique … <county FIPS of the plant>-<facility>-<interceptor and
sewershed>-<subsewershed>-<site>". The file's `label_name` ("[County] (City/Neighborhood)") is friendlier but not
unique in practice (two sites are both "San Francisco (Southeast)"), so it is listed below, not used as the `geo`.

**Sites and counties.** `county_names` lists the 5-digit FIPS codes of every county the sampling site serves; eight
sites serve two counties. `county_treatmentplant` is the county where the plant stands. No county aggregate is
made: plants overlap and nest (a plant and its own sub-sewersheds are separate sites), several programs sample the
same people, and ratios from different labs and matrices can't be averaged. `population_served` is the program's
estimate and differs between programs at the same plant (San Leandro: 60,000 for Verily, 50,000 for WastewaterSCAN);
a sum of it counts people twice.

**The site table (`sites.json`, archived, not loaded).** One `distinct` request over the loaded targets' rows for
`site_id`, `label_name`, `county_names`, `county_treatmentplant`, `data_source` and `population_served`
(`SITE_FIELDS`, `_sites_url`): a few hundred rows, since population can differ by program and over time. The
canonical schema has no place for site metadata, so it is kept as a raw part only, and `parse` checks its columns
and that every `county_names` entry is a 5-digit FIPS code (`decode_sites`). Epidata Canary reads it to name sites
and hang them off their counties: its `tools/wastewater_sites.py` turns a pull's `sites.json` into its checked-in
`wastewater-sites.tsv`. Raw archives from before this request was added (2026-12-14) have no `sites.json`. Counties
can be one, two or three per site (`06057-001-01-00-00`, Tahoe-Truckee, serves 06017, 06057 and 06061), or blank
for five old sites.

## Cost

One pull is 9 requests to the CHHS portal (a hosting platform, not CDPH's own server): 7 data pages, the target
list and the site table (a few KB; not yet measured, since it was added after the scratch pull). On 2026-12-14 that was 48 MB as archived (the JSON bodies, uncompressed) and about 6.5 MB on the wire
(gzip; one page measured at 1.1 MB for 8.8 MB, the rest estimated at that ratio), in 7 seconds. The change check
is `resource_show` → `last_modified`, 1 KB (`fiftystate.common.change.ckan_resource_token`). The resource's
`last_modified` was 2026-12-12T22:04 on 2026-12-14, so it does not move without an update; the portal says the
data is updated daily, which would mean about one pull a day. **48 MB archived per changed pull is above the
25 MB line** of `docs/STLT_LOCAL_SCHEDULE.md`; at one change a day it adds about 17 GB a year to the raw archive
and its git backup. Decide before scheduling (see the decisions below).

## Overlap with Epidata `nwss`, and timeliness (checked 2026-12-14)

- **The same samples.** The file is what Cal-SuWers submits to NWSS. Of the 83 sites with a sample since
  2026-11-01, 78 match an `nwss` sewershed exactly on county and population served (the other five differ only in
  population, a guess). For shared site-days the SARS-CoV-2 concentrations are identical (e.g. Sunnyvale, SCAN,
  2026-12-08: 36780.31343 in both; San Leandro, Verily, 2026-12-08: 51281.23126). COVID, flu A, RSV and H5 here are
  **not independent of `nwss`**.
- **Not in `nwss`:** influenza B, the H1 and H3 subtype assays (95, 61 and 61 sites), and the site names. Also in the
  file but not loaded: norovirus GII, mpox, C. auris (see below). `nwss` has measles, which this file does not.
- **Earlier than `nwss`.** On 2026-12-14 the file's newest sample was newer than `nwss`'s (as served, last loaded
  2026-12-11 16:43 UTC) for 21 of 82 matched site pairs, by 1 to 9 days (e.g. El Dorado (South Lake Tahoe),
  `06017-001-01-00-00`, Verily: here 2026-12-06 and 2026-12-09, `nwss` stops at 2026-11-30), and never older.
  `nwss` first published recent samples 3 to 12 days after collection, in weekly batches (report times 11-30, 12-04,
  12-11). The file's `created_at` is a load-batch stamp (2026-12-11 02:24 on every Verily row), not when a sample
  first appeared, so the file's own lag can't be measured from one pull; the pipeline's versions will record it.

## Decisions and open questions

- **Raw concentrations are not loaded.** The schema has `_copies_per_liter` but no unit for copies per gram of dry
  sludge (most rows), and Canary's tagger (`IndicatorTags.FromName`) does not recognise `_copies_per_liter`, so such a
  name would fail Canary's tag test. Loading them needs a schema unit suffix and a Canary type rule.
- **Older ratios differ from Santa Clara's** at times: 2,215 of 8,480 plant-target-days before 2023-06-24, mostly
  SCAN COVID from 2020-12 to 2023-02, where ours are often ten times theirs, and a few flu/RSV days that are 0 here
  and not there. The file's own concentrations give our value; how the county computed its older values is unknown.
- **Only the N gene for SARS-CoV-2** (`n`, or `n1` where a lab reports N1 and N2). The S gene (to 2023) and N2 are
  second assays of the same sample (10,690 rows not loaded). Flu and RSV gene targets changed over time per lab
  (`infa1` → `infa1 and infa2 combined`, …) but never overlap on a day; they are joined into one series per program.
- **Repeat samples are averaged:** 3,322 site-program-target-days have more than one sample (mostly the CDPH lab
  and HCVT); their ratios are averaged.
- **Dropped:** 249 rows with `quality_flag` = yes; 1,606 rows with no PMMoV value (2020-22 mostly, UCB/Covid-WEB
  and the pilot labs, plus 71 CDPH-lab rows of 2025-04 whose PMMoV is "."). The 2020-22 UCB/Covid-WEB rows in `log10 copies/L` are
  converted to copies before dividing.
- **H1, H3, H5 are the haemagglutinin assays** (`fluav h1`, `fluav h3`, `fluav h5`). The file does not say H1N1 or
  H3N2, so the names say `flu_a_h1`, `flu_a_h3`, `flu_a_h5`. Canary tags them as flu wastewater ratios with detail
  "A" (its detail list knows `flu_a_h1n1` and `flu_a_h3n2` only), so the three look like plain flu A there until
  `flu_a_h1`, `flu_a_h3`, `flu_a_h5` are added to its `Details`.
- **Not loaded:** norovirus GII (81 sites), mpox (`hmpxv`, `hmpxv clade ii`, `nvo`), Candida auris (`caur`, 68
  sites), and the 2022-23 Omicron markers. Canary has no pathogen prefix for them; they would need `norovirus`,
  `mpox`, `candida_auris` added there. An unknown new target fails the run.
- **Licence.** The package's terms say WastewaterSCAN and SCAN data are "licensed under CC BY-NC 4.0", made
  available "to inform public health decision making", and that anyone using them for other purposes or research
  must contact the WastewaterSCAN team. They are loaded; whether Delphi's use needs that contact is for the
  project to decide. Those rows are `program=wastewaterscan` and `program=scan`.
- **Pages are read by offset**, so an update between pages would mix two versions: every page must report the same
  `total` and the rows must add up to it, or the run fails and is retried.

## Sites

117 sites with at least one loaded ratio; counties and population from the file (2026-12-14), the sample range
over all loaded series.

| Site (`geo`) | `label_name` | Counties served (FIPS) | Population served | Programs (`stratum`) | Samples |
|---|---|---|---|---|---|
| `06001-001-01-01-01` | Alameda (Union City - Union Basin) | 06001 | 68,150 | wastewaterscan | 2022-11-01 to 2024-06-27 |
| `06001-001-01-02-01` | Alameda (Union City - Newark Basin) | 06001 | 47,229 | wastewaterscan | 2022-11-03 to 2024-06-27 |
| `06001-001-01-03-01` | Alameda (Union City - Fremont Basin) | 06001 | 229,476 | wastewaterscan | 2022-11-01 to 2026-12-03 |
| `06001-002-01-00-00` | Alameda (San Leandro) | 06001 | 50,000 to 60,000 | cdc_verily, wastewaterscan | 2022-09-27 to 2026-12-08 |
| `06001-003-01-00-00` | Alameda (East Bay) | 06001 06013 | 740,000 | cdph_dwrl, ucb_covid_web, wastewaterscan | 2021-04-07 to 2026-12-03 |
| `06001-004-01-00-00` | Alameda (Union City) | 06001 | 342,000 | wastewaterscan | 2025-04-02 to 2026-11-24 |
| `06001-005-01-00-00` | Alameda (Livermore) | 06001 | 95,000 | wastewaterscan | 2025-10-06 to 2026-12-08 |
| `06001-006-01-00-00` | Alameda (Hayward) | 06001 | 150,000 | wastewaterscan | 2025-04-16 to 2026-12-03 |
| `06001-007-01-00-00` | Alameda (San Lorenzo) | 06001 | 160,000 | wastewaterscan | 2025-06-09 to 2026-12-08 |
| `06007-001-01-00-00` | Butte (Oroville) | 06007 | 44,000 | cdph_dwrl, cdph_verily | 2023-02-16 to 2026-12-01 |
| `06007-002-01-00-00` | Butte (Chico) | 06007 | 101,299 | cdph_dwrl | 2023-09-05 to 2026-12-02 |
| `06013-001-01-00-00` | Contra Costa (Central San) | 06013 | 484,800 to 495,000 | cdc_verily, cdph_dwrl, ucb_covid_web, wastewaterscan | 2020-11-16 to 2026-12-03 |
| `06013-002-01-00-00` | Contra Costa (Delta Diablo: Pittsburg/Antioch/Bay Point) | 06013 | 215,000 to 218,281 | cdph_dwrl, cdph_verily | 2023-01-09 to 2026-12-02 |
| `06013-003-01-00-00` | Contra Costa (Richmond) | 06013 | 100,000 to 102,000 | cdc_verily, wastewaterscan | 2022-05-10 to 2026-12-09 |
| `06015-001-01-00-00` | Del Norte (Crescent City) | 06015 | 15,372 | cdph_dwrl, cdph_verily | 2022-12-07 to 2026-12-01 |
| `06017-001-01-00-00` | El Dorado (South Lake Tahoe) | 06017 | 30,000 | cdc_verily | 2024-01-29 to 2026-12-09 |
| `06017-002-01-00-00` | El Dorado (El Dorado) | 06017 | 125,000 to 131,000 | cdc_verily, cdph_verily | 2023-01-09 to 2026-11-19 |
| `06019-001-01-00-00` | Fresno (Fresno) | 06019 | 650,000 | cdph_dwrl, ucb_covid_web | 2021-11-17 to 2026-12-01 |
| `06023-001-01-00-00` | Humboldt (Eureka) | 06023 | 45,000 | cdph_dwrl, cdph_verily | 2023-02-12 to 2026-12-02 |
| `06025-001-01-00-00` | Imperial (Calexico) | 06025 | 40,000 | cdph_dwrl, ucb_covid_web | 2021-09-07 to 2023-05-31 |
| `06029-001-01-00-00` | Kern (East Bakersfield) | 06029 | 168,750 | cdph_dwrl, ucb_covid_web | 2021-09-08 to 2026-12-02 |
| `06029-002-01-00-00` | Kern (West Bakersfield) | 06029 | 279,023 | cdph_dwrl | 2022-09-07 to 2023-06-29 |
| `06031-001-01-00-00` | Kings (Hanford) | 06031 | 56,000 to 59,488 | cdc_verily, cdph_dwrl, cdph_verily | 2023-02-14 to 2026-12-02 |
| `06033-002-01-00-00` | Lake (Northwest) | 06033 | 9,000 | cdph_verily | 2023-02-15 to 2024-09-09 |
| `06033-003-01-00-00` | Lake (Southeast) | 06033 | 13,200 | cdph_dwrl | 2022-02-07 to 2026-12-02 |
| `06037-001-01-00-00` | Los Angeles (Lancaster) | 06037 | 200,000 | cdc_verily, wastewaterscan | 2022-09-12 to 2026-12-08 |
| `06037-002-01-00-00` | Los Angeles (City - Hyperion) | 06037 06111 | 4,000,000 | cdph_dwrl, cdph_pilot, ucb_covid_web, wastewaterscan | 2020-12-09 to 2026-12-06 |
| `06037-002-01-01-00` | Los Angeles (LAX Airport) |  | 30,000 | cdph_verily | 2023-03-13 to 2023-05-04 |
| `06037-003-01-00-00` | Los Angeles (County) | 06037 | 3,500,000 | cdph_dwrl, wastewaterscan | 2022-01-09 to 2026-12-07 |
| `06037-004-01-00-00` | Los Angeles (Tapia/Calabasas) | 06037 06111 | 75,000 | cdc_verily | 2023-11-21 to 2026-12-08 |
| `06039-001-01-00-00` | Madera (Madera City) | 06039 | 67,944 | wastewaterscan | 2023-03-06 to 2024-06-28 |
| `06039-002-01-00-00` | Madera (Madera City) | 06039 | 60,000 | cdc_verily | 2025-03-14 to 2026-09-10 |
| `06041-001-01-00-00` | Marin (Mill Valley) | 06041 | 30,000 | wastewaterscan | 2022-12-12 to 2024-06-20 |
| `06041-002-01-00-00` | Marin (CMSA: San Rafael/Larkspur) | 06041 | 104,250 | wastewaterscan | 2022-08-22 to 2026-12-08 |
| `06041-003-01-00-00` | Marin (Las Gallinas) | 06041 | 30,000 | cdc_verily, wastewaterscan | 2022-08-08 to 2026-09-10 |
| `06041-004-01-00-00` | Marin (Novato) | 06041 | 53,000 | wastewaterscan | 2022-06-20 to 2026-12-07 |
| `06041-005-01-00-00` | Marin (Sausalito) | 06041 | 18,000 | cdc_verily, wastewaterscan | 2022-08-08 to 2025-06-26 |
| `06045-001-01-00-00` | Mendocino (Ukiah) |  | 21,059 | cdph_verily | 2022-12-05 to 2023-07-14 |
| `06045-002-01-00-00` | Mendocino (Fort Bragg) |  | 12,000 | cdph_verily | 2023-01-24 to 2023-06-29 |
| `06047-001-01-00-00` | Merced (Los Banos) | 06047 | 42,000 | hcvt | 2022-04-28 to 2024-06-28 |
| `06047-002-01-00-00` | Merced (Merced) | 06047 | 91,000 | hcvt, scan | 2021-10-20 to 2026-12-07 |
| `06051-001-01-00-00` | Mono (Mammoth Lakes) | 06051 | 8,200 to 35,000 | cdc_verily, wastewaterscan | 2023-03-15 to 2026-12-07 |
| `06053-001-01-00-00` | Monterey (Marina) | 06053 | 262,000 | wastewaterscan | 2022-11-27 to 2026-12-07 |
| `06053-002-01-00-00` | Monterey (Carmel) | 06053 | 16,000 | cdc_verily | 2023-11-21 to 2026-09-01 |
| `06055-001-01-00-00` | Napa (American Canyon) | 06055 | 20,256 | cdph_dwrl | 2022-11-07 to 2026-12-02 |
| `06055-002-01-00-00` | Napa (Napa) | 06055 | 83,300 | wastewaterscan | 2022-09-26 to 2026-12-07 |
| `06057-001-01-00-00` | Nevada (Tahoe-Truckee) | 06017 06057 06061 | 50,000 | cdph_dwrl | 2024-01-14 to 2026-12-02 |
| `06057-002-01-00-00` | Nevada (Grass Valley) | 06057 | 13,754 | cdc_verily | 2024-04-23 to 2026-12-08 |
| `06059-001-01-00-00` | Orange (Laguna Niguel - Coastal) | 06059 | 48,000 | wastewaterscan | 2022-12-21 to 2024-06-28 |
| `06059-001-02-00-00` | Orange (Laguna Niguel - Regional) | 06059 | 129,000 | wastewaterscan | 2022-12-21 to 2024-06-28 |
| `06059-002-01-00-00` | Orange (Laguna Niguel - JB Latham) | 06059 | 120,000 | wastewaterscan | 2022-12-21 to 2024-06-28 |
| `06059-003-01-00-00` | Orange (Orange) | 06059 | 1,800,000 | cdph_dwrl | 2022-01-05 to 2026-12-03 |
| `06061-001-01-00-00` | Placer (Roseville - Northwest) | 06061 | 127,000 to 130,000 | cdc_verily, cdph_verily | 2023-03-13 to 2026-12-08 |
| `06061-002-01-00-00` | Placer (Roseville - Southeast - Dry Creek) | 06061 | 108,444 to 130,000 | cdph_dwrl, cdph_verily | 2023-03-13 to 2026-12-02 |
| `06063-001-01-00-00` | Plumas (Quincy) | 06063 | 4,217 | cdph_dwrl | 2022-09-06 to 2026-12-03 |
| `06065-001-01-00-00` | Riverside (Riverside) | 06065 | 350,000 | wastewaterscan | 2023-01-25 to 2026-12-09 |
| `06065-002-01-00-00` | Riverside (Indio) | 06065 | 91,765 to 91,980 | cdc_verily, wastewaterscan | 2022-08-24 to 2026-12-09 |
| `06067-001-01-00-00` | Sacramento (Sacramento) | 06067 | 1,480,000 | scan | 2020-10-13 to 2026-12-08 |
| `06069-001-01-00-00` | San Benito (Hollister) | 06069 | 42,000 to 43,000 | cdc_verily, wastewaterscan | 2022-09-14 to 2026-08-19 |
| `06071-001-01-00-00` | San Bernardino (Redlands) | 06071 | 73,000 | cdph_verily | 2023-01-20 to 2024-06-28 |
| `06071-002-01-00-00` | San Bernardino (Ontario) | 06071 | 890,000 | wastewaterscan | 2022-04-25 to 2026-12-07 |
| `06071-003-01-00-00` | San Bernardino (San Bernardino) | 06071 | 325,000 | cdph_dwrl, ucb_covid_web | 2021-09-13 to 2026-12-02 |
| `06073-001-01-00-00` | San Diego (San Diego) | 06073 | 2,200,000 | cdph_dwrl, cdph_pilot, wastewaterscan | 2020-12-07 to 2026-12-02 |
| `06073-002-01-00-00` | San Diego (South Bay) | 06073 | 1,600,000 | wastewaterscan | 2022-12-14 to 2023-03-10 |
| `06075-001-01-00-00` | San Francisco (Oceanside) | 06075 06081 | 250,000 | cdph_dwrl, scan, ucb_covid_web | 2020-10-06 to 2026-12-08 |
| `06075-002-01-00-00` | San Francisco (Southeast) | 06075 06081 | 750,000 | cdph_dwrl, scan, ucb_covid_web | 2020-10-06 to 2026-12-08 |
| `06075-002-01-01-01` | San Francisco (Southeast) | 06075 | 9,923 | cdph_dwrl | 2022-03-08 to 2026-12-02 |
| `06075-002-01-01-02` | San Francisco (Southeast) | 06075 | 11,738 | cdph_dwrl | 2022-03-08 to 2026-12-02 |
| `06075-002-01-01-03` | San Francisco (Southeast) | 06075 | 6,308 | cdph_dwrl | 2022-03-08 to 2026-12-02 |
| `06075-002-01-02-01` | San Francisco (Southeast) | 06075 06081 | 66,446 | cdph_dwrl | 2022-03-08 to 2026-12-02 |
| `06075-002-01-02-02` | San Francisco (Southeast) | 06075 | 3,882 | cdph_dwrl | 2022-03-08 to 2026-11-03 |
| `06075-002-01-02-03` | San Francisco (Southeast) | 06075 | 4,416 | cdph_dwrl | 2022-03-08 to 2026-12-02 |
| `06077-001-01-00-00` | San Joaquin (Lodi) | 06077 | 67,021 to 68,000 | cdc_verily, county_biobot | 2023-01-23 to 2026-12-08 |
| `06077-001-01-01-01` | San Joaquin (Lodi: Upstream) | 06077 | 67,000 | cdc_verily | 2025-02-20 to 2025-09-02 |
| `06077-002-01-00-00` | San Joaquin (Manteca) | 06077 | 83,498 | county_biobot | 2022-12-19 to 2024-07-08 |
| `06077-003-01-00-00` | San Joaquin (Mountain House) | 06077 | 24,499 to 29,000 | cdc_verily, county_biobot | 2023-01-17 to 2026-12-03 |
| `06077-004-01-00-00` | San Joaquin (Stockton) | 06077 | 320,000 | county_biobot | 2022-12-21 to 2024-06-25 |
| `06077-005-01-00-00` | San Joaquin (Tracy) | 06077 | 98,601 | county_biobot | 2023-02-20 to 2024-07-13 |
| `06079-001-01-00-00` | San Luis Obispo (Los Osos) | 06079 | 6,031 | cdc_verily | 2024-01-02 to 2026-12-08 |
| `06079-002-01-00-00` | San Luis Obispo (Atascadero) | 06079 | 15,000 | cdc_verily | 2024-03-12 to 2026-12-08 |
| `06079-003-01-00-00` | San Luis Obispo (Los Osos) | 06079 | 14,465 | cdc_verily | 2023-12-07 to 2026-12-08 |
| `06079-005-01-00-00` | San Luis Obispo (Paso Robles) | 06079 | 31,037 | wastewaterscan | 2022-01-11 to 2026-12-08 |
| `06079-006-01-00-00` | San Luis Obispo (City of SLO) | 06079 | 47,545 | cdph_dwrl | 2023-08-07 to 2026-12-02 |
| `06079-007-01-00-00` | San Luis Obispo (Oceano) | 06079 | 39,000 | cdc_verily | 2023-12-05 to 2026-12-09 |
| `06081-001-01-00-00` | San Mateo (Pacifica) | 06081 | 40,000 | wastewaterscan | 2022-10-17 to 2024-05-15 |
| `06081-002-01-00-00` | San Mateo (San Mateo) | 06081 | 150,000 | cdc_verily, wastewaterscan | 2022-07-06 to 2026-09-09 |
| `06081-003-01-00-00` | San Mateo (Half Moon Bay) | 06081 | 27,000 to 28,000 | cdc_verily, wastewaterscan | 2022-04-27 to 2026-12-08 |
| `06081-004-01-00-00` | San Mateo (Silicon Valley) | 06081 | 199,000 | scan | 2020-10-14 to 2026-12-08 |
| `06083-001-01-00-00` | Santa Barbara (Lompoc) | 06083 | 69,290 | wastewaterscan | 2022-08-01 to 2026-12-07 |
| `06083-002-01-00-00` | Santa Barbara (El Estero) | 06083 | 77,600 | cdph_dwrl | 2023-07-10 to 2026-12-02 |
| `06083-003-01-00-00` | Santa Barbara (Goleta) | 06083 | 97,000 | cdc_verily, cdph_verily | 2023-04-17 to 2026-12-08 |
| `06085-001-01-00-00` | Santa Clara (Sunnyvale) | 06085 | 153,000 | scan | 2020-11-30 to 2026-12-08 |
| `06085-002-01-00-00` | Santa Clara (Gilroy/Morgan Hill) | 06085 | 110,338 | scan | 2020-11-30 to 2026-12-08 |
| `06085-003-01-00-00` | Santa Clara (Palo Alto) | 06085 | 236,000 | scan | 2022-01-09 to 2026-12-07 |
| `06085-004-01-00-00` | Santa Clara (San Jose) | 06085 | 1,500,000 | scan | 2020-03-18 to 2026-12-07 |
| `06085-005-01-00-00` | Santa Clara (Stanford Campus) |  | 10,000 | wastewaterscan | 2022-01-09 to 2024-05-31 |
| `06087-001-01-00-00` | Santa Cruz (Combined) | 06087 | 164,000 | cdc_verily | 2024-03-10 to 2026-12-08 |
| `06087-001-02-00-00` | Santa Cruz (Santa Cruz County) | 06087 | 94,000 to 160,000 | cdc_verily, wastewaterscan | 2022-04-03 to 2026-12-08 |
| `06087-001-03-00-00` | Santa Cruz (Santa Cruz City) | 06087 | 70,000 to 160,000 | cdc_verily, wastewaterscan | 2022-04-03 to 2026-12-08 |
| `06087-002-01-00-00` | Santa Cruz (Watsonville) | 06053 06087 | 60,000 | cdc_verily, cdph_dwrl, cdph_verily | 2022-12-08 to 2026-12-06 |
| `06087-003-01-00-00` | Santa Cruz (Scotts Valley) | 06087 | 12,000 | cdc_verily | 2024-01-08 to 2025-03-04 |
| `06089-001-01-00-00` | Shasta (Redding - Clear Creek) | 06089 | 60,000 | cdph_dwrl, cdph_verily | 2023-06-14 to 2026-12-01 |
| `06089-002-01-00-00` | Shasta (Redding - Stillwater) | 06089 | 29,000 | cdph_dwrl, cdph_verily | 2023-08-29 to 2026-12-01 |
| `06095-001-01-00-00` | Solano (Vallejo) | 06095 | 121,000 | wastewaterscan | 2022-09-20 to 2026-12-09 |
| `06095-002-01-00-00` | Solano (Fairfield) | 06095 | 155,000 | cdc_verily, wastewaterscan | 2022-09-28 to 2026-12-08 |
| `06097-001-01-00-00` | Sonoma (Santa Rosa) | 06097 | 230,000 to 237,800 | cdc_verily, wastewaterscan | 2022-08-11 to 2026-12-02 |
| `06097-002-01-00-00` | Sonoma (Petaluma) | 06097 | 65,000 | wastewaterscan | 2022-06-28 to 2024-05-30 |
| `06097-003-01-00-00` | Sonoma (Windsor) | 06097 | 28,000 | cdc_verily, wastewaterscan | 2022-12-16 to 2026-12-09 |
| `06099-001-01-00-00` | Stanislaus (Modesto) | 06099 | 230,000 | cdc_verily, hcvt, scan | 2021-10-20 to 2026-09-09 |
| `06099-002-01-00-00` | Stanislaus (Turlock) | 06099 | 86,000 | hcvt | 2022-12-02 to 2026-12-02 |
| `06101-001-01-00-00` | Sutter (Yuba City) | 06101 | 70,000 | cdph_dwrl, cdph_verily | 2022-11-30 to 2026-12-02 |
| `06111-001-01-00-00` | Ventura (Oxnard) | 06111 | 220,000 to 250,000 | cdc_verily, cdph_dwrl, cdph_verily | 2023-01-24 to 2026-12-08 |
| `06111-002-01-00-00` | Ventura (Camarillo) |  | 47,000 | cdph_verily | 2023-05-26 to 2023-06-30 |
| `06113-001-01-00-00` | Yolo (Esparto) | 06113 | 4,006 | hcvt | 2022-12-02 to 2024-06-28 |
| `06113-002-01-00-00` | Yolo (Winters) | 06113 | 7,285 to 7,286 | hcvt | 2022-04-29 to 2024-06-27 |
| `06113-003-01-00-00` | Yolo (Davis) | 06113 | 68,000 to 70,717 | scan | 2020-11-23 to 2026-12-07 |
| `06113-004-01-00-00` | Yolo (Woodland) | 06113 | 59,000 | hcvt | 2022-04-29 to 2026-12-07 |
