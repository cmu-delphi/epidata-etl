# **Delphi New Indicator Specifications Guide**
## Some things to consider when **planning new indicators** (from a new or existing data source)

For the Delphi Epidata product analyst (as of Feb 2026: @nmdefries & @RoniRos)

### Publishing restrictions

What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?

### Units

What should be the unit(s) of the new indicator(s) (counts, percentages, ratios, something else)?

Counts are ideal (if they are allowed to be shared) but often are not meaningful on their own, and need to be normalized by some denominator.
The gold standard of epidemic surveillance is count per population (e.g. per 100,000 people), but this is often not possible to calculate, because we may not know the corresponding population base or the market share of the source.
For example, data collected _in_ the state of Texas won't cover all people in Texas if the data is only collected from patients at a single hospital.
Therefore, we can't correctly normalize by the entire population of Texas.

Epidata strives to serve multiple needs:

1. _Real-time situational awareness_: for this, some signal normalization/smoothing is expected.
Often the normalization is in the form of a ratio, with the numerator defined as a count due to a specific cause (e.g. hospitalizations due to flu), and the denominator being an "all-cause" count (e.g. hospitalizations due to any cause).
2. _Forecasting/modeling_: For this we would want to minimize lossy processing, so as to give modellers maximal flexibility to make their own modeling assumptions.
But we may also want to give them the convenience of performing standard processing for them.
3. _Be the "Repository of Record"_, especially for officially published surveillance (e.g. by CDC).
For this we want to keep and, whenever possible, publish the original raw data.

If we choose to keep in Epidata both unprocessed and processed (normalized, smoothed) versions of an indicator, we can either pre-compute and store the processed version, or consider calculating it on the fly as needed.

### Uncertainty

For indicators which are estimates rather than raw statistics, we should consider publishing a measure of estimation uncertainty or spread, such as sample size, standard error, or quantiles.

The main endpoint (previously called COVIDcast) contains additional optional columns standard error and sample size.
However, these are often not used and may not always be the best additional descriptive statistics to publish.
It may be more flexible to define the uncertainty information as separate, parallel indicators in the same indicator set, although the Airflow-based ETL system does support creation of arbitrary supporting fields.

### Temporal granularity

What is the the period of time covered by each reported value?
Traditional epidemiological surveillance typically reports on a weekly cadence, but digital surveillance indicators are often daily or even more refined.
We should try to move the field towards lower latency and higher resolution whenever we can.

* If daily, the day boundaries are currently not well defined, but are implicitly related to the local timezone.
* If a week, what are the boundaries?
The most common is the US definition of epiweek, which is Sunday through Saturday, but other definitions of epiweeks exist (e.g. in Europe), so this needs to be made explicit.

> Note: This defines the _temporal granularity_ of the data, namely the period included in a particular reported value.
It is not the _reporting cadence_, which is when and how often reporting happens, nor the _revision cadence_, which is when and how often revisions are made to already-reported values.

### Temporal smoothing

(Implementation of the chosen smoother goes through the shared SQL macro — see [`docs/SMOOTHING.md`](SMOOTHING.md).)

The main reasons to consider this are

1. reducing noise
2. eliminating or reducing day-of-week (DOW) effects
3. strengthening obfuscation of underlying counts, if needed.

The cost of temporal smoothing is reduced **temporal acuity** – it will take longer to statistically detect trends and outliers.

Some common methods:

* [default] 7-day moving average ("7dav"): this is the most common practice in epidemiological surveillance.
It completely eliminates DOW effects.
We tend not to use larger windows than 7 days.
* Converting daily data into a weekly indicator, for some fixed week boundaries, e.g. Sunday through Saturday (US epiweek).
This also completely eliminates DOW effects, and aligns the indicator with other weekly indicators.
However, temporal acuity is further reduced.
* Temporal kernel: assign fixed and non-uniform weights to past measurements (days or weeks), presumably giving more weight to more recent measurements.
But when applied to days, this does not eliminate DOW effects.
(The version with uniform weights is equivalent to a moving average.)
* A model can be trained to estimate DOW effects (and other effects like holidays, month boundaries, etc.) from historical data, then apply the corrections to ongoing estimates.
See chapter 3 in [Aaron Rumack’s PhD thesis](https://ml.cmu.edu/research/phd-dissertation-pdfs/arumack_phd_mld_2023.pdf).
This is as of Feb 2026 implemented in "Health System Partners" indicators (signal suffix `\_adj`), but appears to result in a weird "seesaw" pattern there, so should be investigated and either fixed or retired.
* Variable-length temporal kernel: Trading off temporal acuity vs. smoothing, based on the size of the counts.
This is currently implemented in some of the claims-based indicators.
It doesn’t deal well with DOW effects, if they exist.
The main use case is to make more data available when near a count-based privacy threshold.

### Geo-levels

Decide which geo-levels to publish.
Values for higher geo-levels are either provided by the source, or else calculated by us using geo-mapping (weighted aggregation) of lower levels.

* Generally, we estimate and publish values for all geo-levels and locations which (1) we think could be useful AND (2) we think the estimates will have reasonable quality. If we also publish a measure of uncertainty along with the point estimate, the quality threshold can be lowered, but for some locations it might still not make sense to publish anything at all. This can be a judgement call, but in many cases it’s pretty straightforward.
    * In the spirit of being a Repository of Record, all geo-levels provided directly by the source should be published as-is, and should be documented as such (e.g. "Geo-aggregation by \<source name\>" in EpiPortal’s "Pre-processing" column).
* If data for US states is available, we should automatically generate all the strictly-higher geo-levels for which all constituent states are reported: National, 10 HHS regions, 9 Census Divisions (?), 4 Census Regions (Midwest, South, Northeast, West – used a lot in public communication so we should implement it ASAP).
* Similarly, if the data is available to us for counties, we should generate the following strictly-higher geo-levels for which we have all constituent counties: MSAs, HRRs, HSAs, any state-specific subregions (e.g. PA has 6 PH regions).
* For non-US countries, we want to publish data for subregion level 2 (county, parish, etc), subregion level 1 (state, province, territory), and nation.
* When some constituent locations (e.g. some counties in a state or some states in the country) are **missing**:
  * If the indicator is a ratio or other normalized estimate, we can make some modeling assumptions and publish an estimate for the higher-level geolevel. _But_ we should document the assumptions, and strongly consider adding a measure of estimate uncertainty. The assumption can be as simple as excluding the missing states from the weighted average, or it could be a more sophisticated imputation. On the simple side, CDC often publishes "number/percentage of jurisdictions reporting", although we could alternatively consider "percentage of population reporting". In any case, since we also publish the lower-geolevel indicators, this is more of a service of convenience, and modelers are free to do their own geo-aggregation using their own modeling assumptions.
  * If the indicator is a raw statistic like counts, it might not make sense to aggregate in the face of missing constituents, because (1) this confounds *raw statistics* for the constituents with an *estimate* for the aggregate; (2) the value to users is questionable; and (3) modelers are always free to do so themselves.
  * Remember that missingness can vary across time and also separately across report date (data revisions), e.g. due to censoring by the source.
* **Non-hierarchical geo-mapping** (e.g. sewer sheds to counties/states): this could possibly be done by [kriging](https://en.wikipedia.org/wiki/Kriging), but regardless of the specific approach it involves important modeling decisions. For example, projecting sewershed -> county -> state may give different results than sewershed -> state.

### Order of processing

The following three processing steps are generally not commutative:

* Calculating the ratio from numerator and denominator
* Smoothing (temporal or otherwise)
* Geoaggregation

Different orders will typically result in different outcomes, and imply different modeling assumptions.
In general, smoothing should be done last, especially when starting with raw counts.
Whether geo-aggregation or ratio-taking should be done first depends on the sampling assumptions we want to make.

### Detailed questions to answer

Use the questions below to consider how we might use the data before we determine that the source should become a pipeline.

* What raw signals are available in the data?
   * If the raw signals aren’t useful themselves, what useful signals could we create from these?
   * Discuss with the data requestor or consult the data request GitHub issue which signals they are interested in.
     If there are multiple potential signals, are there any known pros/cons of each one?
   * For each signal, we want to report a value, standard error (data-dependent), and sample size (data-dependent) for each region for each unit of time.
     Sample size is sometimes available as a separate “counts” signal.
* Are the signals available across different geographies? Can values be [meaningfully compared](https://cmu-delphi.github.io/delphi-epidata/api/covidcast-signals/google-symptoms.html#limitations) between locations?
   * Ideally, we want to report data at [county, MSA,  HRR, state, HHS, and nation levels](https://cmu-delphi.github.io/delphi-epidata/api/covidcast_geography.html) (US) or subregion level 2 (county, parish, etc), subregion level 1 (state, province, territory), and nation levels for other countries.
     Some data sources report these levels themselves.
     For those that don’t, we use the [`geomapper`](https://github.com/cmu-delphi/covidcast-indicators/blob/84d059751b646c0075f1a384741f2c1d80981269/_delphi_utils_python/delphi_utils/geomap.py) to aggregate up from smaller to larger geo types.
     For that tool to work, signals must be aggregatable (i.e.
   values have to be comparable between geos) and the data must be reported at supported geo types or at geo types that are mappable to supported geo types.
* What geographies might be included that are not standard?
   * For example, some data sources report NYC as separate from New York State.
   * Others require special handling: D.C. and territories (Puerto Rico, Guam, U.S. Virgin Islands).
   * ! Sampling site, facility, or other data-specific or proprietary geographic division
      * The data may not be appropriate for inclusion in the main endpoint (called COVIDcast as of 20240628).
        Talk to [@dshemetov](https://www.github.com/dshemetov) (geomapper), [@nmdefries](https://www.github.com/nmdefries) (epidata, DB), and [@RoniRos](https://www.github.com/RoniRos) (PI) for discussion.
      * Should the data have its own endpoint?
      * Consider creating a PRD ([here](https://drive.google.com/drive/u/1/folders/155cGrc9Y7NWwygslCcU8gjL2AQbu5rFF) or [here](https://drive.google.com/drive/u/1/folders/13wUoIl-FjjCkbn2O8qH1iXOCBo2eF2-d)) to present design options.
* What is the sample size? Is this a privacy concern for us or for the data provider?
* How often is data missing?
   * For privacy, some sources only report when sample size is above a certain threshold
   * Missingness due to reporting pattern (e.g. no weekend reports)?
   * Will we want to and is it feasible to [interpolate missing values](https://github.com/cmu-delphi/covidcast-indicators/issues/1539)?
* Are there any aberrant values that don’t make sense? e.g. negative counts, out of range percentages, “manual” missingness codes (9999, -9999, etc)
* Does the data source revise their data? How often? By how much? Is the revision meaningful, or an artifact of data processing methods?
   * See raw data saved in [Step 0](#step-0-keep-revision-history-important)
* What is the reporting schedule of the data?
* What order of magnitude is the signal? (If it’s too small or too large, [this issue on how rounding is done](https://github.com/cmu-delphi/covidcast-indicators/issues/1945) needs to be addressed first)
* How is the data processed by the data source? E.g. normalization, censoring values with small sample sizes, censoring values associated with low-population areas, smoothing, adding jitter, etc.
  Keep any code and notes around! They will be helpful for later steps.
  For any issues that come up, consider now if
  * We’ve seen them before in another dataset and, if so, how we handled it.
      Is there code around that we can reuse?
  * If it’s a small issue, how would you address it? Do you need an extra function to handle it?
  * If it’s a big issue, talk to others and consider making a PRD to present potential solutions.

## EpiPortal integration

### Indicator sets

Decide whether and how to group the new indicators into (existing or new) indicator sets. The policy here is still evolving, but the idea is to make filtering and browsing of indicator sets as efficient and clear as possible. Generally speaking:

* Indicators that differ in their "Original Data Provider" or "Pathogen/Syndrome" should be in different sets, because these are the most commonly used filtering criteria.
* Indicators that are processing variations of one another (e.g. smoothing, day-of-week adjustments, population- or denominator-normalization) should be in the same set.
* Indicators that vary only by demographic stratification (e.g. age groups) should be in the same set.
* Indicators which are meaningful only together (e.g. numerator & denominator, if we publish both, e.g. ILINet) should be in the same set.
* Indicators that are provided to us together in a common csv file would often (but not always) be in the same set. If they describe different pathogens, we prefer to break them down into different sets (although in some older sources like Google Symptoms or CDC website hits we have not done so).

### Names and tooltip texts in EpiPortal and the API

* Text visible to web users in EpiPortal include: Original Data Provider, Indicator Set, Indicator, Location (both the geo-level and the geo values), [tooltip strings](https://docs.google.com/spreadsheets/d/10BxyiLN7l9PWQuWbDeVmtzte-G9YNSuj2PzjDIy_OEc/edit?gid=1361858243#gid=1361858243). These should be chosen to be consistent with older sources.
* Text visible to API users include: source name and API signal name. Over the years we accumulated quite a few inconsistencies. Long term we may do away with meaningful API signal names, resorting instead to arbitrary (e.g. alphanumeric string) handles. For now, let’s try to stay as close to our historical conventions as possible.
* The various names and menu choices are currently specified in select columns in the "[Sources & Signals](https://docs.google.com/spreadsheets/d/1zb7ItJzY5oq1n-2xtvnPBiJu2L3AqmCKubrLkKJZVHs/edit?gid=493612863#gid=493612863)" sheetbook. There are currently four types of indicator sets, each having associated tabs in that sheetbook:
    * Indicators served by the main endpoint (previously called COVIDcast)
    * Indicators served by other endpoints
    * Non-Delphi indicators (not hosted or served by Delphi, included only for discoverability)
    * U.S. States’ Indicators (a specific type of Non-Delphi indicators)

The columns used to store names and other values differ among the above types (especially the main category (previously called COVIDcast)), for historical reasons and because the spreadsheets also contain information to drive the code.
This should be overhauled and rationalized.

#### Naming standards

[Naming guidelines are in the `epidata-etl` wiki](https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator).

The data source name as specified during an API call (e.g. in `epidatr::pub_covidcast(source = "jhu-csse", ...)`, "jhu-csse" is the data source name) should match the wildcard portion of the module name ("jhu" in `delphi_jhu`) _and_ the top-level directory name in `covidcast-indicators` ("jhu").
(Ideally, these would all also match how we casually refer to the indicator ("JHU"), but that's hard to foresee and enforce.)

Ideally, the indicator name should:

* Make it easy to tell where the data is coming from
* Make it easy to tell what type of data it is and/or what is unique about it
* Be uniquely identifying enough that if we added another indicator from the same organization, we could tell the two apart
* Be fairly short
* Be descriptive

Based on these guidelines, the `jhu-csse` indicator would be better as `jhu-csse` everywhere (module name could be `delphi_jhu_csse`), rather than having a mix of `jhu-csse` and `jhu`.

Signal names should not be too long, but the most important feature is that they are descriptive.
If we're mirroring a processed dataset, consider keeping their signal names.

Use the following standard tags when creating new signal names:

* `raw`: unsmoothed, _no longer used; if no smoothing is specified the signal is assumed to be "raw"_
* `7dav`: smoothed using a average over a rolling 7-day window; comes at the end of the name
* `smoothed`: smoothed using a more complex smoothing algorithm; comes at the end of the name
* `prop`: counts per 100k population
* `pct`: percentage between 0 and 100
* `num`: counts, _no longer used; if no value type is specified the signal is assumed to be a count_
* `cli`: COVID-like illness (fever, along with cough or shortness of breath or difficulty breathing)
* `ili`: influenza-like illness (fever, along with cough or sore throat)

Using this tag dictionary, we can interpret the following signals as

* `confirmed_admissions_influenza_1d_prop` = raw (unsmoothed) daily ("1d") confirmed influenza hospital admissions ("confirmed_admissions_influenza") per 100,000 population ("prop").
* `confirmed_admissions_influenza_1d_prop_7dav` = the same as above, but smoothed with a 7-day moving average ("7dav").

### Adding a new indicator to EpiPortal

To go live in EpiPortal with a new indicator, check the box in the relevant "Include in indicator app" columns of the associated tabs (both the Indicator Set tab and the Indicator tab).
Then "re-fresh" the sheetbook (i.e. compile it into the code).
Check that it shows up properly in EpiPortal.

### Adding a new geolevel to EpiPortal

Some things to remember when **adding a new geo-level**:

* Name the geo-level
* Name the locations
* Add them to the [data dictionary](https://docs.google.com/spreadsheets/d/1zb7ItJzY5oq1n-2xtvnPBiJu2L3AqmCKubrLkKJZVHs/edit?gid=316860604#gid=316860604) and
* Add tooltip text
* Test both the API and epiportal.
* Add to the "Available For:" line in the indicator documentation
* Add to the [Geographic Coding document](https://cmu-delphi.github.io/delphi-epidata/api/covidcast_geography.html).