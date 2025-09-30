# Operators

Some documentation for our custom operators.

## GeomapOperator

### TODO

Still a bit of work to do for testing, validation, and documentation.

- References
  - A HackMD document diving into the math behind the imputation: https://hackmd.io/@dshemetov/rJ4ktQ4Igg/edit
  - Geomapper Redesign PRD document: https://docs.google.com/document/d/18NpfznTvfTUvj4njkD1WNJ1hOLIkhB4fcLv2fWvRy-A/edit?tab=t.0
  - Notes on meetings prior to redesign: https://docs.google.com/document/d/1KBXvR59HWfmfOEYO2gzIWjFASkREM5__B1qeIsJxLtg/edit?tab=t.0#heading=h.i0es0s1nnu4k
- Documentation
  - [ ] Develop a set of validation tests for crosswalks. Example: positive populations in all intersections. Either hard-code these into crosswalk manager or provide a guidelines document for future stats devs.
  - [ ] Develop a set of validation tests for source data for geos specifically.
    - Example: does it provide multi-resolution data in a single file? Does it provide certain geos that are only available at a course resolution (e.g. `as` or `vi`)?
- Possible improvements
  - [ ] We might generalize data_col in GeomapOperator to allow multiple columns. For now it's limited to a single column (because in the missing_fill_ave=True case, the NULL pattern might be different for each column, so we can't handle all columns simultaneously).
- More tests
  - [ ] Data type issues in Python/SQL (int, float, etc.)
  - [ ] Can we get divide by zeros in normalization? Can target_nonmissing_pop have population 0? Seems to have been tested in synthetic all NULL case, but double check.
