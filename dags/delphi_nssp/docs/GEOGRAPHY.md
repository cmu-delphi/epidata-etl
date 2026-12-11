# NSSP geography

## NSSP does not report counties

The source's `county` rows are not county measurements. The source (CDC NSSP) reports
at the HSA level (NCI Health Service Areas, `hsa_nci`) and labels each HSA's value onto
its counties. Checked on `socrata_20260417T161052`: in every (week, HSA) group with
more than one county, all counties carry the identical value (100,270 of 100,270 groups).

Consequences:

- **County rows are HSA values repeated.** Treat `county` as a labelling of `hsa_nci`, not
  as independent data. Summing or averaging them to a bigger geography counts an HSA once
  per county it covers.
- **Some states have no county values at all.** Their county rows exist in the source, but
  every value is null, `NA` or blank, and normalization drops all-null rows. In the
  `20260417` file these are Alabama, Alaska, Arizona, Arkansas, California, Florida, New
  Hampshire, North Dakota, Ohio, South Dakota and Washington. California is `NA` in all six
  Socrata fixture files in `tests/data/full/nssp/`, and the GitHub files have no California
  counties either.
- **No county-based sub-state geography for those states.** In particular, a California
  `state_region` (the RPHO regions in `geomap/state_regions.csv`) cannot be built from NSSP,
  because there is no county data to sum. HSAs do not nest in RPHO regions, so
  crosswalking from `hsa_nci` would split HSAs across regions. This was tried for the
  state_region work and dropped.

## What the pipeline publishes

`GEOS` in `utils/constants.py` lists every geography. `nation`, `county` and `hsa_nci` are
extracted as they come (no crosswalk); `state` and its parents (`hhs`, census region and
division) are mapped from the state rows; `hrr` and `msa` are mapped from the county
rows (so they carry the HSA-repeating caveat above).
