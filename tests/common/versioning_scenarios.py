"""Declarative versioning test scenarios and a writer that turns them into CSV fixtures.

Each scenario is a timeline of insertions plus the version ranges they should produce.
`write_scenario` writes one scenario directory: IPTest_{nominal}v{actual}.csv input files,
metadata.txt and expected_timeline.csv. test_versioning_scenarios.py regenerates all of
them on every run, and tools/visualize_versioning_tests.py plots them.
"""

import shutil
from dataclasses import dataclass
from pathlib import Path

import polars as pl


@dataclass
class Scenario:
    name: str
    description: str

    # Timeline of insertions: (report_ts_nominal, report_ts_actual, key, value)
    # Example: ("2025-01-01", "2025-01-01", "A", 1)
    timeline: list[tuple[str, str, str, int | float]]

    # Expected version ranges: (report_ts_nominal_start, report_ts_nominal_end, key, value, report_ts_actual, case_type)
    # report_ts_nominal_end can be None for unbounded ranges
    # Example: ("2025-01-01", "2025-01-02", "A", 1, "2025-01-01", "new_key")
    expected_ranges: list[tuple[str, str | None, str, int | float, str, str]]

    # Optional: Category for organization
    category: str = "uncategorized"


def write_scenario(scenario: Scenario, output_dir: Path) -> None:
    """Write a scenario's input CSVs, metadata.txt and expected_timeline.csv into output_dir."""
    output_dir.mkdir(parents=True, exist_ok=True)

    # All rows with a distinct (report_ts_nominal, report_ts_actual) belong to one file.
    groups: dict[tuple[str, str], list[tuple[str, int | float]]] = {}
    for report_ts_nominal, report_ts_actual, key, value in scenario.timeline:
        groups.setdefault((report_ts_nominal, report_ts_actual), []).append((key, value))

    file_lines = []
    # Files are inserted in report_ts_actual order (report_ts_nominal breaks ties).
    for (report_ts_nominal, report_ts_actual), data in sorted(groups.items(), key=lambda x: (x[0][1], x[0][0])):
        filename = f"IPTest_{report_ts_nominal.replace('-', '')}v{report_ts_actual.replace('-', '')}.csv"
        pl.from_records(data, schema=["key", "value"], orient="row").write_csv(output_dir / filename)
        kind = "PATCH" if report_ts_nominal != report_ts_actual else "FORWARD"
        file_lines.append(
            f"#   {filename}: report_ts_nominal={report_ts_nominal}, report_ts_actual={report_ts_actual} ({kind})"
        )

    lines = [
        f"# Scenario: {scenario.name}",
        f"# Category: {scenario.category}",
        f"# Description: {scenario.description}",
        "#",
        "# Generated files:",
        *sorted(file_lines),
        "#",
        "# Expected case types:",
        ",".join(row[5] for row in scenario.expected_ranges),
        "#",
        "# Expected version ranges:",
        "# Format: (report_ts_nominal_start, report_ts_nominal_end, key, value, report_ts_actual, case_type)",
    ]
    for start, end, key, value, actual, case_type in scenario.expected_ranges:
        end_str = end if end is not None else "NULL"
        lines.append(f"#   ({start!r}, {end_str!r}, {key!r}, {value}, {actual!r}, {case_type!r})")
    (output_dir / "metadata.txt").write_text("\n".join(lines) + "\n")

    pl.from_records(
        scenario.expected_ranges,
        schema=["report_ts_nominal_start", "report_ts_nominal_end", "key", "value", "report_ts_actual", "case_type"],
        orient="row",
    ).write_csv(output_dir / "expected_timeline.csv")


def write_all(base_dir: Path) -> None:
    """Replace base_dir with one directory per scenario."""
    if base_dir.exists():
        shutil.rmtree(base_dir)
    for name, scenario in get_all_scenarios().items():
        write_scenario(scenario, base_dir / name)


def get_all_scenarios() -> dict[str, Scenario]:
    """Registry of all scenario definitions."""
    scenarios = {}

    # Warning: since case_type is ignored, it might be incorrectly labeled on
    # some of these rows.

    # ========================================================================
    # CATEGORY A: Every Internal Case Type
    # ========================================================================

    scenarios["new_key"] = Scenario(
        name="new_key",
        description="First insertion of a key creates unbounded range",
        category="category_a",
        timeline=[
            ("2025-01-01", "2025-01-01", "A", 1),
        ],
        expected_ranges=[
            ("2025-01-01", None, "A", 1, "2025-01-01", "new_key"),
        ],
    )

    scenarios["is_distinct_from"] = Scenario(
        name="is_distinct_from",
        description="Patch with same value as original should be filtered (no-op)",
        category="category_a",
        timeline=[
            # Forward: creates unbounded
            ("2025-01-01", "2025-01-01", "A", 1),
            # Patch: same value (should be no-op)
            ("2025-01-01", "2025-01-02", "A", 1),
        ],
        expected_ranges=[
            ("2025-01-01", None, "A", 1, "2025-01-01", "new_key"),
        ],
    )

    scenarios["update_exact_match"] = Scenario(
        name="update_exact_match",
        description="Update a bounded range at exact opening match",
        category="category_a",
        timeline=[
            # Forward: new key
            ("2025-01-01", "2025-01-01", "A", 1),
            # Forward: splits left (t1 < t2, t2p = t3 = NULL)
            ("2025-01-03", "2025-01-03", "A", 3),
            # Patch: update at exact opening (t1 = t2, t2p = t3)
            ("2025-01-01", "2025-01-04", "A", 2),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-03", "A", 2, "2025-01-04", "update_exact_match"),
            ("2025-01-03", None, "A", 3, "2025-01-03", "split_left"),
        ],
    )

    scenarios["split_left"] = Scenario(
        name="split_left",
        description="Skipped insert splits left side of bounded range",
        category="category_a",
        timeline=[
            # Forward: new key
            ("2025-01-01", "2025-01-01", "A", 1),
            # Forward: splits left (t1 < t2, t2p = t3 = NULL)
            ("2025-01-03", "2025-01-03", "A", 3),
            # Patch: split left again (t1 < t2, t2p = t3)
            ("2025-01-02", "2025-01-04", "A", 2),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-02", "A", 1, "2025-01-04", "split_left"),
            ("2025-01-02", "2025-01-03", "A", 2, "2025-01-04", "split_left"),
            ("2025-01-03", None, "A", 3, "2025-01-03", "split_left"),
        ],
    )

    scenarios["split_right"] = Scenario(
        name="split_right",
        description="Patch at opening date when future data exists before closing",
        category="category_a",
        timeline=[
            # Forward: new key
            ("2025-01-01", "2025-01-01", "A", 1),
            # Forward: no change, but record pipeline run
            ("2025-01-03", "2025-01-03", "A", 1),
            # Patch: update and split right (t1 = t2, t2p = 2025-01-03, t3 = NULL)
            ("2025-01-01", "2025-01-05", "A", 2),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-03", "A", 2, "2025-01-05", "split_right"),
            ("2025-01-03", None, "A", 1, "2025-01-05", "split_right"),
        ],
    )

    scenarios["split_middle"] = Scenario(
        name="split_middle",
        description="Patch in the middle of a bounded range",
        category="category_a",
        timeline=[
            # Forward: multiple inserts with unchanged value
            ("2025-01-01", "2025-01-01", "A", 1),
            ("2025-01-03", "2025-01-03", "A", 1),
            ("2025-01-04", "2025-01-04", "A", 1),
            # Patch: middle of range (t1 < t2, t2p < t3)
            ("2025-01-02", "2025-01-04", "A", 2),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-02", "A", 1, "2025-01-04", "split_middle"),
            ("2025-01-02", "2025-01-03", "A", 2, "2025-01-04", "split_middle"),
            ("2025-01-03", None, "A", 1, "2025-01-04", "split_middle"),
        ],
    )

    # ========================================================================
    # CATEGORY B: Boundary Conditions and Edge Cases
    # ========================================================================

    scenarios["patch_earliest_date"] = Scenario(
        name="patch_earliest_date",
        description="Patch the very first timestamp in the timeline",
        category="category_b",
        timeline=[
            # Forward: creates unbounded
            ("2025-01-01", "2025-01-01", "A", 1),
            ("2025-01-02", "2025-01-02", "A", 2),
            ("2025-01-03", "2025-01-03", "A", 3),
            # Patch: update at exact opening (t1 = t2, t2p = t3)
            ("2025-01-01", "2025-01-04", "A", 10),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-02", "A", 10, "2025-01-04", "update_exact_match"),
            ("2025-01-02", "2025-01-03", "A", 2, "2025-01-03", "split_left"),
            ("2025-01-03", None, "A", 3, "2025-01-03", "split_left"),
        ],
    )

    scenarios["patch_latest_date"] = Scenario(
        name="patch_latest_date",
        description="Patch the most recent timestamp",
        category="category_b",
        timeline=[
            # Forward: creates unbounded
            ("2025-01-01", "2025-01-01", "A", 1),
            ("2025-01-02", "2025-01-02", "A", 2),
            ("2025-01-03", "2025-01-03", "A", 3),
            # Patch: update at latest date (t1 = t2, t2p is NULL)
            ("2025-01-03", "2025-01-04", "A", 30),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-02", "A", 1, "2025-01-02", "split_left"),
            ("2025-01-02", "2025-01-03", "A", 2, "2025-01-03", "split_left"),
            ("2025-01-03", None, "A", 30, "2025-01-04", "split_right"),
        ],
    )

    scenarios["patch_every_date"] = Scenario(
        name="patch_every_date",
        description="An ingestion of 3 dates and then a patch on each date",
        category="category_b",
        timeline=[
            # Forward: creates unbounded
            ("2025-01-01", "2025-01-01", "A", 1),
            ("2025-01-02", "2025-01-02", "A", 2),
            ("2025-01-03", "2025-01-03", "A", 3),
            # Patch 1: update at exact opening (t1 = t2, t2p = t3)
            ("2025-01-01", "2025-01-04", "A", 10),
            # Patch 2: update at exact opening (t1 = t2, t2p = t3)
            ("2025-01-02", "2025-01-05", "A", 20),
            # Patch 3: split_right (t1 = t2, t2p = NULL)
            ("2025-01-03", "2025-01-06", "A", 30),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-02", "A", 10, "2025-01-04", "update_exact_match"),
            ("2025-01-02", "2025-01-03", "A", 20, "2025-01-05", "update_exact_match"),
            ("2025-01-03", None, "A", 30, "2025-01-06", "split_right"),
        ],
    )

    scenarios["patch_every_date_multiple"] = Scenario(
        name="patch_every_date_multiple",
        description="Patch every day multiple times",
        category="category_b",
        timeline=[
            # Forward: insert multiple values
            ("2025-01-01", "2025-01-01", "A", 1),
            ("2025-01-02", "2025-01-02", "A", 2),
            ("2025-01-03", "2025-01-03", "A", 3),
            # Patch all dates once.
            # Patch 1: update at exact opening (t1 = t2, t2p = t3)
            ("2025-01-01", "2025-01-04", "A", 10),
            # Patch 2: update at exact opening (t1 = t2, t2p = t3)
            ("2025-01-02", "2025-01-05", "A", 20),
            # Patch 3: split_right (t1 = t2, t2p = NULL)
            ("2025-01-03", "2025-01-06", "A", 30),
            # Patch all dates again.
            # Patch 1: update at exact opening (t1 = t2, t2p = t3)
            ("2025-01-01", "2025-01-07", "A", 100),
            # Patch 2: update at exact opening (t1 = t2, t2p = t3)
            ("2025-01-02", "2025-01-08", "A", 200),
            # Patch 3: split_right (t1 = t2, t2p = NULL)
            ("2025-01-03", "2025-01-09", "A", 300),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-02", "A", 100, "2025-01-07", "update_exact_match"),
            ("2025-01-02", "2025-01-03", "A", 200, "2025-01-08", "update_exact_match"),
            ("2025-01-03", None, "A", 300, "2025-01-09", "split_right"),
        ],
    )

    # This is sort of a "kitchen sink" scenario to try to catch edge cases.
    scenarios["alternating_patches"] = Scenario(
        name="alternating_patches",
        description="Forward data -> patch -> forward data -> patch -> ... ",
        category="category_b",
        timeline=[
            # Forward: insert multiple values
            ("2025-01-01", "2025-01-01", "A", 1),
            ("2025-01-02", "2025-01-02", "A", 2),
            # Patch: update at exact opening (t1 = t2, t2p = t3)
            ("2025-01-01", "2025-01-03", "A", 10),
            # Forward: more values, but this time don't change
            ("2025-01-03", "2025-01-04", "A", 3),
            ("2025-01-04", "2025-01-05", "A", 3),
            # Patch: split right
            ("2025-01-03", "2025-01-06", "A", 30),
            # Forward: more values, also unchanged time don't change
            ("2025-01-05", "2025-01-07", "A", 3),
            ("2025-01-06", "2025-01-08", "A", 3),
            ("2025-01-07", "2025-01-09", "A", 3),
            # Patch: split middle
            ("2025-01-06", "2025-01-10", "A", 50),
            # Patch: exact latest
            ("2025-01-07", "2025-01-11", "A", 70),
            # Forward: add more values, changing this time
            ("2025-01-08", "2025-01-12", "A", 8),
            ("2025-01-09", "2025-01-13", "A", 9),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-02", "A", 10, "2025-01-03", "update_exact_match"),
            ("2025-01-02", "2025-01-03", "A", 2, "2025-01-04", "split_left"),
            ("2025-01-03", "2025-01-04", "A", 30, "2025-01-06", "split_right"),
            ("2025-01-04", "2025-01-06", "A", 3, "2025-01-10", "split_left"),
            ("2025-01-06", "2025-01-07", "A", 50, "2025-01-10", "split_left"),
            ("2025-01-07", "2025-01-08", "A", 70, "2025-01-12", "split_right"),
            ("2025-01-08", "2025-01-09", "A", 8, "2025-01-13", "split_left"),
            ("2025-01-09", None, "A", 9, "2025-01-13", "split_left"),
        ],
    )

    # ========================================================================
    # CATEGORY C: Previous IPTest_v*.csv test data.
    # ========================================================================

    scenarios["geo_utah"] = Scenario(
        name="geo_utah",
        description="Utah: changing values with no-op patches (v1x=1, v2x=2 filtered)",
        category="category_c",
        timeline=[
            # Forward: v1-v4
            ("2025-01-01", "2025-01-01", "Utah", 1),
            ("2025-02-01", "2025-02-01", "Utah", 2),
            ("2025-03-01", "2025-03-01", "Utah", 3),
            ("2025-04-01", "2025-04-01", "Utah", 4),
            # Patches: v1x (no-op), v2x (no-op), v3x (modifies)
            ("2025-01-01", "2025-05-01", "Utah", 1),
            ("2025-02-01", "2025-06-01", "Utah", 2),
            ("2025-03-01", "2025-07-01", "Utah", 1),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-02-01", "Utah", 1, "2025-02-01", "split_left"),
            ("2025-02-01", "2025-03-01", "Utah", 2, "2025-03-01", "split_left"),
            ("2025-03-01", "2025-04-01", "Utah", 1, "2025-07-01", "update_exact_match"),
            ("2025-04-01", None, "Utah", 4, "2025-04-01", "split_left"),
        ],
    )

    scenarios["geo_pennsylvania"] = Scenario(
        name="geo_pennsylvania",
        description="Pennsylvania: all patches modify values",
        category="category_c",
        timeline=[
            # Forward: v1-v4
            ("2025-01-01", "2025-01-01", "Pennsylvania", 10),
            ("2025-02-01", "2025-02-01", "Pennsylvania", 20),
            ("2025-03-01", "2025-03-01", "Pennsylvania", 30),
            ("2025-04-01", "2025-04-01", "Pennsylvania", 40),
            # Patches: v1x, v2x, v3x (all modify)
            ("2025-01-01", "2025-05-01", "Pennsylvania", 11),
            ("2025-02-01", "2025-06-01", "Pennsylvania", 10),
            ("2025-03-01", "2025-07-01", "Pennsylvania", 10),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-02-01", "Pennsylvania", 11, "2025-05-01", "update_exact_match"),
            ("2025-02-01", "2025-03-01", "Pennsylvania", 10, "2025-06-01", "update_exact_match"),
            ("2025-03-01", "2025-04-01", "Pennsylvania", 10, "2025-07-01", "update_exact_match"),
            ("2025-04-01", None, "Pennsylvania", 40, "2025-04-01", "split_left"),
        ],
    )

    scenarios["geo_california"] = Scenario(
        name="geo_california",
        description="California: mixed patches (v1x modifies, v2x no-op, v3x modifies)",
        category="category_c",
        timeline=[
            # Forward: v1-v4
            ("2025-01-01", "2025-01-01", "California", 100),
            ("2025-02-01", "2025-02-01", "California", 200),
            ("2025-03-01", "2025-03-01", "California", 300),
            ("2025-04-01", "2025-04-01", "California", 400),
            # Patches: v1x, v2x (no-op), v3x
            ("2025-01-01", "2025-05-01", "California", 111),
            ("2025-02-01", "2025-06-01", "California", 200),
            ("2025-03-01", "2025-07-01", "California", 200),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-02-01", "California", 111, "2025-05-01", "update_exact_match"),
            ("2025-02-01", "2025-03-01", "California", 200, "2025-03-01", "split_left"),
            ("2025-03-01", "2025-04-01", "California", 200, "2025-07-01", "update_exact_match"),
            ("2025-04-01", None, "California", 400, "2025-04-01", "split_left"),
        ],
    )

    scenarios["geo_idaho"] = Scenario(
        name="geo_idaho",
        description="Idaho: constant forward values (1000) with one early patch (v1x=900)",
        category="category_c",
        timeline=[
            # Forward: v1-v4 (all 1000)
            ("2025-01-01", "2025-01-01", "Idaho", 1000),
            ("2025-02-01", "2025-02-01", "Idaho", 1000),
            ("2025-03-01", "2025-03-01", "Idaho", 1000),
            ("2025-04-01", "2025-04-01", "Idaho", 1000),
            # Patches: v1x (modifies), v2x (no-op), v3x (no-op)
            ("2025-01-01", "2025-05-01", "Idaho", 900),
            ("2025-02-01", "2025-06-01", "Idaho", 1000),  # no-op
            ("2025-03-01", "2025-07-01", "Idaho", 1000),  # no-op
        ],
        expected_ranges=[
            ("2025-01-01", "2025-02-01", "Idaho", 900, "2025-05-01", "update_exact_match"),
            ("2025-02-01", None, "Idaho", 1000, "2025-05-01", "split_left"),
        ],
    )

    scenarios["geo_montana"] = Scenario(
        name="geo_montana",
        description="Montana: constant forward values (10000) with middle patch (v2x=9000)",
        category="category_c",
        timeline=[
            # Forward: v1-v4 (all 10000)
            ("2025-01-01", "2025-01-01", "Montana", 10000),
            ("2025-02-01", "2025-02-01", "Montana", 10000),
            ("2025-03-01", "2025-03-01", "Montana", 10000),
            ("2025-04-01", "2025-04-01", "Montana", 10000),
            # Patches: v1x (no-op), v2x (modifies), v3x (no-op)
            ("2025-01-01", "2025-05-01", "Montana", 10000),
            ("2025-02-01", "2025-06-01", "Montana", 9000),
            ("2025-03-01", "2025-07-01", "Montana", 10000),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-02-01", "Montana", 10000, "2025-06-01", "split_middle"),
            ("2025-02-01", "2025-03-01", "Montana", 9000, "2025-06-01", "split_middle"),
            ("2025-03-01", None, "Montana", 10000, "2025-06-01", "split_middle"),
        ],
    )

    scenarios["geo_wyoming"] = Scenario(
        name="geo_wyoming",
        description="Wyoming: constant forward values (100000) with late patch (v3x=90000)",
        category="category_c",
        timeline=[
            # Forward: v1-v4 (all 100000)
            ("2025-01-01", "2025-01-01", "Wyoming", 100000),
            ("2025-02-01", "2025-02-01", "Wyoming", 100000),
            ("2025-03-01", "2025-03-01", "Wyoming", 100000),
            ("2025-04-01", "2025-04-01", "Wyoming", 100000),
            # Patches: v1x (no-op), v2x (no-op), v3x (modifies)
            ("2025-01-01", "2025-05-01", "Wyoming", 100000),
            ("2025-02-01", "2025-06-01", "Wyoming", 100000),
            ("2025-03-01", "2025-07-01", "Wyoming", 90000),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-03-01", "Wyoming", 100000, "2025-07-01", "split_middle"),
            ("2025-03-01", "2025-04-01", "Wyoming", 90000, "2025-07-01", "split_middle"),
            ("2025-04-01", None, "Wyoming", 100000, "2025-07-01", "split_middle"),
        ],
    )

    # fmt: off
    # TODO: Fix these or route around them. 
    # Discussion thread: https://github.com/cmu-delphi/epidata-etl/pull/587
    # scenarios["idfk1"] = Scenario(
    #     name="idfk1",
    #     description="patches with sporadically-appearing keys",
    #     category="idfk1",
    #     timeline=[
    #         ("2025-01-01", "2025-01-01", "A",  1),
    #         ("2025-01-01", "2025-01-01", "BB", 10),

    #         ("2025-01-04", "2025-01-04", "A",  4),
    #         ("2025-01-04", "2025-01-04", "BB", 40),

    #         # first patch, has no "BB" entry
    #         ("2025-01-03", "2025-01-05", "A",  3),

    #         # problematic: picks up jan 3 reporting date, even though "BB" was not reported then, with regressed value
    #         ("2025-01-02", "2025-01-06", "BB", 20),
    #     ],
    #     expected_ranges=[
    #         ("2025-01-01", "2025-01-03", "A",  1,  "2025-01-05", "?"),
    #         ("2025-01-03", "2025-01-04", "A",  3,  "2025-01-05", "?"),
    #         ("2025-01-04", None,         "A",  4,  "2025-01-04", "?"),
    #         ("2025-01-01", "2025-01-02", "BB", 10, "2025-01-06", "?"),
    #         ("2025-01-02", "2025-01-04", "BB", 20, "2025-01-06", "?"),
    #         ("2025-01-04", None,         "BB", 40, "2025-01-04", "?"),
    #     ],
    # )
    # scenarios["idfk2"] = Scenario(
    #     name="idfk2",
    #     description="patches with sporadically-appearing keys, simpler",
    #     category="idfk2",
    #     timeline=[
    #         # load "X" on the 2nd, as normal
    #         ("2025-01-02", "2025-01-02", "X", 2),
    #         # patch "O" on the 3rd for data from the 1st
    #         # problematic: doesnt get marked as an open-ended interval
    #         ("2025-01-01", "2025-01-03", "O", 1),
    #     ],
    #     expected_ranges=[
    #         ("2025-01-02", None, "X", 2, "2025-01-02", "?"),
    #         ("2025-01-01", None, "O", 1, "2025-01-03", "?"),
    #     ],
    # )
    # scenarios["idfk3"] = Scenario(
    #     name="idfk3",
    #     description="non-patch with sporadically-appearing keys, simpler",
    #     category="idfk3",
    #     timeline=[
    #         # load "X" on the 2nd, as normal
    #         ("2025-01-02", "2025-01-02", "X", 2),
    #         # load "O" on the 1st, as normal
    #         ("2025-01-01", "2025-01-01", "O", 1),
    #     ],
    #     expected_ranges=[
    #         ("2025-01-02", None, "X", 2, "2025-01-02", "?"),
    #         ("2025-01-01", None, "O", 1, "2025-01-01", "?"),
    #     ],
    # )
    # # This scenario fails. But if you reverse the load order (rows 3 and 4
    # # before rows 1 and 2), you'll get a different result that passes. (The X
    # # will be bounded above rather than being open).
    # scenarios["idfk4"] = Scenario(
    #     name="idfk4",
    #     description="patches with time value filtering",
    #     category="idfk4",
    #     timeline=[
    #         # Load initial data.
    #         ("2025-01-10", "2025-01-10", "Y", 1),
    #         ("2025-01-10", "2025-01-10", "X", 2),
    #         # Load next data drop.
    #         ("2025-01-11", "2025-01-11", "Z", 11),
    #         ("2025-01-11", "2025-01-11", "Y", 12),
    #     ],
    #     expected_ranges=[
    #         ("2025-01-10", None, "X", 2, "2025-01-10", "?"),
    #         ("2025-01-10", "2025-01-11", "Y", 2, "2025-01-11", "?"),
    #         ("2025-01-11", None, "Y", 12, "2025-01-11", "?"),
    #         ("2025-01-11", None, "Z", 11, "2025-01-11", "?"),
    #     ],
    # )

    # The next two test cases are linked: they have different timelines, but the
    # same expected output. This is to test that the order of patches doesn't
    # affect the final result, as long as the timestamps are the same.
    scenarios["patch_order_invariance11"] = Scenario(
        name="patch_order_invariance11",
        description="Forward data -> patch -> forward data -> patch -> ... ",
        category="category_b",
        timeline=[
            # Forward: insert multiple values
            ("2025-01-01", "2025-01-01", "A", 1),
            ("2025-01-05", "2025-01-02", "A", 2),
            # Patch 1: update in the middle
            ("2025-01-02", "2025-01-03", "A", 3),
            # Patch 2: update again
            ("2025-01-03", "2025-01-04", "A", 4),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-02", "A", 1, "2025-01-03", "?"),
            ("2025-01-02", "2025-01-03", "A", 3, "2025-01-04", "?"),
            ("2025-01-03", "2025-01-05", "A", 4, "2025-01-04", "?"),
            ("2025-01-05", None, "A", 2, "2025-01-02", "?"),
        ],
    )
    scenarios["patch_order_invariance12"] = Scenario(
        name="patch_order_invariance12",
        description="Forward data -> patch -> forward data -> patch -> ... ",
        category="category_b",
        timeline=[
            # Forward: insert multiple values
            ("2025-01-01", "2025-01-01", "A", 1),
            ("2025-01-05", "2025-01-02", "A", 2),
            # Patch 2: update again
            ("2025-01-03", "2025-01-03", "A", 4),
            # Patch 1: update in the middle
            ("2025-01-02", "2025-01-04", "A", 3),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-02", "A", 1, "2025-01-04", "?"),
            ("2025-01-02", "2025-01-03", "A", 3, "2025-01-04", "?"),
            ("2025-01-03", "2025-01-05", "A", 4, "2025-01-03", "?"),
            ("2025-01-05", None, "A", 2, "2025-01-02", "?"),
        ],
    )

    # A similar case to the above, but here the patch has the same data, so has
    # a chance to be filtered out. This test crucially depends on patch
    # "validity semantics": does a patch last until the next changed value or
    # until the next pipeline run? If the former, then we will get a different
    # result, depending on the order of the patches. If the latter, then we are
    # order in variant. For this reason, we choose the latter semantics.
    scenarios["patch_order_invariance21"] = Scenario(
        name="patch_order_invariance21",
        description="Forward data -> patch -> forward data -> patch -> ... ",
        category="category_b",
        timeline=[
            # Forward: insert multiple values
            ("2025-01-01", "2025-01-01", "A", 1),
            # Patch 1: a duplicate value (should be no-op)
            ("2025-01-05", "2025-01-02", "A", 1),
            # Patch 2: update in the middle
            ("2025-01-03", "2025-01-04", "A", 4),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-03", "A", 1, "2025-01-04", "?"),
            ("2025-01-03", "2025-01-05", "A", 4, "2025-01-04", "?"),
            ("2025-01-05", None, "A", 1, "2025-01-04", "?"),
        ],
    )
    scenarios["patch_order_invariance22"] = Scenario(
        name="patch_order_invariance22",
        description="Forward data -> patch -> forward data -> patch -> ... ",
        category="category_b",
        timeline=[
            # Forward: insert multiple values
            ("2025-01-01", "2025-01-01", "A", 1),
            # Patch 1: update in the middle
            ("2025-01-03", "2025-01-02", "A", 4),
            # Patch 2: update at the end
            ("2025-01-05", "2025-01-04", "A", 1),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-01-03", "A", 1, "2025-01-02", "?"),
            ("2025-01-03", "2025-01-05", "A", 4, "2025-01-04", "?"),
            ("2025-01-05", None, "A", 1, "2025-01-04", "?"),
        ],
    )
    scenarios["forward_repeats_and_absences"] = Scenario(
        name="forward_repeats_and_absences",
        description="Forward only: repeated values, a key missing from some files, a key in one file",
        category="category_a",
        timeline=[
            ("2025-01-01", "2025-01-01", "A", 1),
            ("2025-01-01", "2025-01-01", "B", 5),
            ("2025-02-01", "2025-02-01", "A", 1),
            ("2025-03-01", "2025-03-01", "A", 2),
            ("2025-03-01", "2025-03-01", "C", 7),
            ("2025-04-01", "2025-04-01", "A", 2),
            ("2025-04-01", "2025-04-01", "B", 5),
            ("2025-05-01", "2025-05-01", "A", 1),
            ("2025-05-01", "2025-05-01", "B", 6),
        ],
        expected_ranges=[
            ("2025-01-01", "2025-03-01", "A", 1, "2025-03-01", "split_left"),
            ("2025-03-01", "2025-05-01", "A", 2, "2025-05-01", "split_left"),
            ("2025-05-01", None, "A", 1, "2025-05-01", "split_left"),
            ("2025-01-01", "2025-05-01", "B", 5, "2025-05-01", "split_left"),
            ("2025-05-01", None, "B", 6, "2025-05-01", "split_left"),
            ("2025-03-01", None, "C", 7, "2025-03-01", "new_key"),
        ],
    )
    # fmt: on

    return scenarios

