# Design choices for Sleepcycle

<!--
After filling this out, place in folder with the relevant dag.
It will act as a record of our decisions and be useful for future reference.
-->

### Short description of raw data

<!--
What is the format of the raw data?
Where do we fetch it from?
What observations do we get?
etc
-->

The raw data is provided to us as a table in BigQuery (schema below).
It contains county-level data with total user-count, and various metrics (average # coughs per night, percent of users having a cough rate higher than a particular threshold, etc).
Each observation is for a county-reference date (day).

As of 2026-07-24, the data is updated every 4 hours (00:26 Eastern, 04:26, etc), but this can be adjusted by request.

The data is not versioned on Sleepcycle's side.

### Publishing restrictions

<!--
What are we allowed to publish, e.g. raw counts or some obfuscated derived metric?
At what geo-level(s)?
With what thresholds?
And to whom -- publicly, or only limited to specific API key holders?
-->

Sleepcycle requires us to use differential privacy before publishing any data.
Specific processing needs to be approved by them before releasing.

Observations based on small numbers of users (threshold not explicitly set) can't be published as-is.
Obscuring them with differential privacy is sufficient, however.

Data can be released publicly, but can't be used for commercial purposes.
TODO this restriction should be noted on the documentation.

**Note:** Sleepcycle may decide in the future to remove data for a subset of states to prevent commercial use.

### Values

<!--
What columns are available (names, meaning, data types)?
Which do we want to mirror, and back up but not mirror?
What are the units of the raw data?
Which units to we want to keep vs transform (e.g. percents to proportions)?
-->

The `county_daily` table provided by the source includes (as of June 4 2026):

| Column | Data Type | Meaning | Using? |
| --- | --- | --- | --- |
| `date` | date | date | yes, converted to reference date |
| `county_geoid` | string | county fips | yes |
| `county_name` | string | county name | no |
| `user_count` | integer | number of users in location-reference date | yes; using it for calculations but not publishing directly |
| `total_coughs` | float | total number of coughs in location-reference date | no |
| `total_session_hours` | float | sum of user time in location-reference date | no |
| `avg_cough` | float | each individual's cough rate (total coughs/total hours slept), then calculate the weighted mean of these rates. The weight for each user is how long they slept. | no
| `pct_cough_2_plus` | float | Percentage of users with hourly cough rate above 2.  | yes
| `pct_cough_10_plus` | float | Percentage of users with hourly cough rate above 10.  | yes
| `avg_median_respiratory_rate` | float | median of each individual's respiratory rate (breaths per minute), then averaged across individuals. First reported 20 Jan 2025 | no
| `avg_median_respiratory_rate_deviation` | float | median of each individual's difference between today and their own 30-day average, then averaged across individuals. First reported 11 Feb 2026 | no
|  |  |

We are not interested in the respiratory rate fields.
The way they're calculated, they don't capture any effects we're interested in (and potentially capture effects of being sick that could both increase _and_ decrease the reported metric).

We _are_ interested in cough rates, but which version do we use?
`avg_cough` and `pct_cough_2_plus` are both derived from cough rate data.
From [some previous plotting](https://delphi-org.slack.com/archives/C0AAX860E83/p1772837457693589) (only for LA county), the trends in `avg_cough` and `pct_cough_2_plus` look very very similar.
By eye, `avg_cough` seems to have better signal:noise ratio, but that might vary by the threshold used to calculate the percentage and by location.

However, `avg_cough` is harder to apply differential privacy to since it's a continuous variable with a large spread and long tails.
It's much easier for us to add differentially private noise to `pct_cough_2_plus`, as a binomial proportion.
The noise that is added is also smaller, as a result of the necessary sensitivity for binomial proportions vs that required for a continuous variable (i.e. the max value needs to be used as the sensitivity, but causes large perturbations due to the long tails).
Therefore, we prefer to report `pct_cough_2_plus` over `avg_cough`.

**Note:** cough rate indicators also may capture competing effects of sick people, e.g. sick people sleeping longer plus coughs actually occuring in the pre-sleep phase would depress contributions from sick people.

We would like to create several similar `pct_cough...` indicators with different choices of threshold.
The thresholds would ideally be calibrated to capture different segments of the sick population (for example, severe illness).
According to Sleepcycle folks, [approximately half of captured individuals have a cough rate [coughs/hr] of 0](https://delphi-org.slack.com/archives/C0ABGJ4DMLZ/p1779985539991999), and cough rates are be bimodal -- either 0 or large.

Sleepcycle folks looked into this.
[They compared `pct_cough_x_plus` signals](https://delphi-org.slack.com/archives/C0ABGJ4DMLZ/p1781292776065189) for various values of `x` to some of our flu and covid data (weekly ILI, daily CLI, weekly % of ED visists due to flu, covid, or RSV).
They found that a value of 2 maximizes correlations -- they had previously done investigatory work, so getting the same result is not suprising.
We are also adding in a threshold of 10.
It is also well-correlated with flu, but a little less so than a threshold of 2 is.
Nevertheless, the higher threshold could be useful in tracking severe disease, or may correlate well in different outbreak regimes.

They also found that these signals correlate much much more strongly with flu than with covid.

Since we believe most coughing happens in the pre-sleep phase, we are also interested in creating indicators that only look at cough rate in that phase.
We also plan to work with Sleepcycle on more informative indicators based on classifiers applied to individual data, which can also combine multiple data sources (cough, breathing rate, user history, maybe demographics, etc).

#### Revisions

The data is not versioned on Sleepcycle's side.
However, we expect revisions to be minimal within a matter of days.
Our understanding is that the only source of revisions (ignoring system-wide data outages) is users re-connecting to the internet after a period of using the app offline.
This is possible, but it's unlikely that a user would be totally offline for more than a couple days.

What we actually see is that data is finalized within 24 hours of the first report for a location-reference date key.
The analysis was performed using versions over a period of ~5 days, so it's possible that farther-back revisions happen but only infrequently.

#### Bias

It's not clear how representative (or not) this data is of the general US population in terms of, e.g., age and race/ethnicity.
Since it is phone app-based collection, we might expect it to skew young and/or urban.

Sleepcycle reports some demographics in the [appendix of this paper (see Table 1)](https://assets-eu.researchsquare.com/files/rs-7977267/v1_covered_4baae827-ce58-4dd2-81b8-a59f647eb8c1.pdf?c=1764681187).
Note however that reporting dempgraphics is optional and most users do not do it.

### Uncertainty

<!--
Should we also publish a measure of uncertainty (sample size, standard error, or quantiles)?
-->

Yes, we want to publish confidence interval for each percentage field.

The interval is a Wilson score interval with the DP noise variance folded in (derivation in `include/sql/sleepcycle/postprocess_to_percent.sql`).

When doing smoothing to calculate the 7dav signal, we compute the 7d sample size `n` as the sum of `user_count` over the window
This modeles 7-day pool of obs as `n` independent trials.
That is not true (as far as we know): it's very likely that the same users report on many days, and their nights are correlated.
The true effective sample size is somewhere between one day's `user_count` (every user reports daily and their days are fully dependent) and the 7-day sum (every user-day is independent).
Using the 7-day sum for `n` would lead to us reporting CIs that are thinner than reality.
As for the DP term, noise draws really are independent per day, so we want to use the true 7-day sum for `n`.

So, we use two different sample size values in the CI calculation.
We calculate `c = noise_var / n_total²` where `n_total = Σ n_daily`, and all other sample sizes use `n_effective`.
The conservative `n_effective` we're using is just the average daily sample size, `avg(n_daily)`.
If we had more information about the correlation of an individual's contributions or about how fast the covered population changes, we may be able to make a less conservative estimate of `n_effective`.

### Temporal granularity

<!--
What is the the period of time covered by each reported value?
What are the boundaries of the time period (e.g. days of the week at the week level)?
How often is new data published?
How often are revisions made?
-->

Each reported value covers a single day.
~Data is published four times a day, every 6 hours.
We see that the `last_modified` timestamp changes at around 12:30 Eastern Time (UTC-4), 18:30 Eastern Time (UTC-4), ....~
As of 2026-07-24, the data is updated every 4 hours (00:26 Eastern, 04:26, etc), but this can be adjusted by request.
We thus expect it to be updated on our side multiple times a day.

### Geolevels and geoaggregation

<!--
What geos are reported by the source?
What additional geos do we want to publish?
Do any need new geotypes supported in the geomapper?
-->

Source data is provided at the county level only.
We want all normal geolevels (as long as they meet quality, sample size, etc criteria).
No new geotypes need to be added to the geomapper.

### Privacy and censoring

<!--
Do we need to use differential privacy? with what parameters?
Do we need to censor observations with low sample sizes, or poor quality, or bad signal-to-noise ratio?
-->

[Details about our differential privacy approach in the repo-wide `docs/DIFFERENTIAL_PRIVACY.md`](../../docs/DIFFERENTIAL_PRIVACY.md), and sleepcycle's budget ledger in the DP section of [the README](./docs/README.md).

We will apply differential privacy to this source.
DP noise (Laplacian noise with parameters `location = 0`, `scale = delta/epsilon`, `epsilon = 1/(2*7)`, sensitivity `delta = 1`) will be added to county level numerator (positive) counts only.

Our baseline (and target total) privacy budget is `epsilon = 1`.

For this source, however, we are publishing two indicators, `pct_cough_2_plus` and `pct_cough_10_plus`, based on the same underlying users.
Since DP protects against reidentification (if a given person is in or not in the dataset), publishing multiple indicators over the same users releases extra information about user identity.
To keep our _total_ privacy budget at `epsilon = 1`, we have to noise each computation with `epsilon = 1/<number of computations>`.

Similarly, if the userbase is composed of the same individuals every day, then adjacent-in-time computations also leak extra information.
Users of the Sleepcycle app are likely to use the app and thus be included in the dataset on many consecutive days over a long period of time.
Imagine that a given user uses the app for `w` days - it’s much easier to note an elevated level with `w` samples with Laplace(1) noise rather than a single sample.
Our adjacent-in-time releases have additive privacy budget for this user and at the user level, the privacy budget is `w epsilon`.

Our _actual_ privacy guarantee is at the user-day level, meaning our epsilon refers to identifying that a user was present in a given day's data.
However, we can reduce the risk of reidentification over `w` days by using `w`-event differential privacy, which protects a user in a window of size `w`.

The privacy budget for a single computation is just set to `epsilon = epsilon_total / w` (uniform composition).
There are many other possible `w`-event DP algorithms, but uniform composition is simple and easy to generalize, and performs well ([comparison of algorithms](https://dl.acm.org/doi/abs/10.14778/3594512.3594515)).
With `w = 1`, we get event-level privacy.
As `w` approaches infinity, we get true user-level privacy. Assuming that the time series is infinitely long and each user thus appears infinitely many times, this effectively sends `epsilon` to zero, so it is practically unattainable.

We will use `w = 7`, which protects user prescence over a week (or any set of 7 days).

So our per-computation privacy budget will be `epsilon = epsilon_total / (2 * 7)` where `epsilon_total = 1`.

The denominator (total users reporting data on a given day) perhaps also provides information about which individuals are in the dataset.
The denominator varies over time and by day of week, which are related to user behavior (e.g. partying on a Friday night, permanently joining/leaving the app).

It seems to not be that common to noise denominators, but there is some precendent, e.g. [how Google Symptoms Search Trends applies DP](https://arxiv.org/abs/2009.01265).
We choose _not_ to noise denominators, largely because it complicates confidence intervals calculations.
Our choice of `w` for `w`-event DP obscures the data at the week scale, which addresses day-of-week patterns.
(If we were to noise denominators, our per-computation privacy budget would become `epsilon = epsilon_total / (2 + 1) / 7`.
We can think of the denominator as a third signal computed over the same users.)

We don't want to censor strictly on sample size, and we don't need to -- DP guarantees are independent of sample size.
However, DP will add a lot of noise to low-sample size observations, enough that in some cases they may be essentially all noise.

We don't want to keep low-signal data, or locations that disappoint users (i.e. data was less useful than expected).
Roni would like an automated tool, or generally a systematic approach. Our guiding principle is: if a confidence intervals spans the 3 fundamental public health regimes -- low, medium, high disease activity -- then the signal isn't useful for distinguishing between them and should not be published. Naturally, this will vary by location and over time, but generally speaking, some locations will always have very low samples and can thus be excluded.
Additional unsettled questions: when do we want to give up on entire location vs on a season vs on a single date vs only on the 1d version of the signal but not the 7dav/weekly version?

**For now** process all locations, regardless of sample size.
After running a version of the pipeline (with per-computation `epsilon = 1`) in the dev environment, we plotted a handful of locations by size and judged by eye which have too much noise to report publicly.
Second, we also made a plot of average sample size by location vs autocorrelation (1-day lag) of noised `pct_cough_2_plus` values by location.
On that plot, we kept locations that fell in the point, where either correlation or sample size was high.

We may want to repeat this procedure for 7-day averaged signals so that some small locations are published only weekly or 7dav published daily.

This is the first trial of this approach and may be a good starting point for other indicators.

### Smoothing

<!--
Should we do any smoothing?
7dav and 3wav are standard choices.
7dav should be used as the default unless there's a good reason otherwise.
Weekly data normally doesn't need any smoothing.
-->

We want to report 7dav in addition to daily data.
When daily data is not releasable in certain locations due to quality, sample size, etc concerns, we may want to release only 7dav.
Smoothed values are computed from the noised, un-thresholded (not restricted to [0, n]) counts over a trailing 7-day window; the published smoothed signal is the 7-day average (the ratio of the windowed numerator and denominator counts).

### Order of processing

<!--
Transform, calculate ratio, geoaggregate, smooth in what order? Smoothing is generally done last.
What is coverage like in different areas? If there are regions undersampled compared to population, then prefer to aggregate proportions.
This has the effect of treating each regional value as fully representative of it's population.
However, it's possible that sample size in a region is so tiny or known to be so biased that we don't trust it to be representative for that region.
-->

- Apply differential privacy to positive counts (numerator) at county level only.
	- Important: let noised values be outside [0, n] where n is the sample size (denominator)
- Then aggregate county counts data (denominators, noised numerators) to higher geo levels
	- For aggregation, sum counts (don't average percentages)
- Then aggregate counts data (denominators, noised numerators) for each geolevel to 7dav
	- For aggregation, process counts
- Then calculate percentages
- Then threshold resulting values to [0, 100]
- Then calculate confidence intervals using aggregated, noised values
	- Take into account extra noise from DP procedure

#### Thresholding

We need to threshold to [0, 100] \(percent-like) or [0, 1] \(fraction-like) or [0, n] \(count-like) because sometimes when the sample size for a given observation is small, we add so much noise that the value is impossible, e.g. goes negative.
This discussion is going to use fractions for convenience, so bounded by [0, 1], but it also applies to counts, bounded by [0, n].

So, for example, the original value = 0.1.
We add a lot of noise and now the value = -0.05, which is impossible.
So we want to replace this value with 0 eventually.

If we substitute with 0 _immediately_, before geoaggregation happens, all derived values, i.e. coarser geolevels, will be biased upwards on average.
That's because our values tend to be small (e.g. during peak flu season we might see max 20% of ED admissions be related to flu) and thus closer to 0 than to 1 (fraction scale), so we're preferentially removing low values.

So we need to do all aggregation (geo and 7dav) before replacing impossible values with boundary values.

### Indicator sets (default is 1 source-pathogen combo = 1 set)

<!--
Are we using the default or defining another grouping?
-->

This source does not create pathogen-specific indicators, so all indicators will be in the same indicator set.

### Display names for EpiPortal and EpiVis

<!--
Tooltip info, indicator set names, etc. Roni likely to do these.
These can be set later, too.
-->

TODO

### Source and indicator names for API

<!--
Source name (e.g. for dag and tables prefix).
Name for each indicator.
See Naming Conventions in wiki https://github.com/cmu-delphi/epidata-etl/wiki/Naming-Conventions#7-source-and-indicator
-->

source name `sleepcycle`
TODO
