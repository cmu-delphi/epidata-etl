"""Canonical long schema — the frozen output contract.

Every pipeline's `to_canonical()` returns frames conforming to
`CANONICAL_SCHEMA`: one row per
`(measure, geo_level, geo, stratum, time_type, reference_time, report_time)`.

Rationale (AGENTS.md): variance in *output*
silently corrupts the store, so the output shape is fixed here and never
per-source. The messy per-source work stays in `parse()`; `to_canonical()` is
a declarative-ish mapping on top of it.

Design decisions worth knowing:

- **`reference_time` is the period END date** (week-ending for weekly
  sources). Sources reporting week-start are shifted by `+6` days at
  conversion; sources reporting MMWR week numbers go through
  `epiweek_ending()`. This makes cross-source comparison a plain join.
- **`report_time` is when the *data* was published, not when we fetched**,
  where the source exposes it. Most sources overwrite in place and carry no
  version axis, so the pull itself is the version: `report_time` is the UTC time
  of the pull (naive datetime, `snapshot_at_fetch` in notes/spec-schema.md) for
  pipelines with `report_time_is_pull_time`, and the run date `as_of` otherwise.
- **Units live in the measure name**, not a column: a measure ends in one of
  `MEASURE_UNIT_SUFFIXES`. One column fewer, and it makes an accidental
  count/rate mixup a name collision rather than a silent unit error.
- **Stratification is one nullable `stratum` string**, canonically formatted
  `"age=0-17;sex=female"` (sorted keys, see `stratum()`), not a column per
  dimension. The fleet's dimensions are long-tailed (age, sex, race, pathogen
  subtype, facility type); a column each would be mostly-null sprawl and
  every new dimension would be a schema migration. `None` means "all" /
  unstratified.
- **Categorical measures use `value_text`**, numeric ones use `value`;
  exactly one is non-null per row. Activity levels ("Minimal"/"High") are
  real published measures and coercing them to numbers invents an ordering
  the source never claimed.
"""

from __future__ import annotations

import datetime as _dt
import logging
import re
from collections.abc import Iterable, Mapping

import polars as pl

logger = logging.getLogger("fiftystate.schema")

# --- the contract -------------------------------------------------------

CANONICAL_SCHEMA: dict[str, pl.DataType] = {
    "state": pl.String,  # publishing jurisdiction, lowercase 2-letter ("ca", "dc", "pr")
    "source": pl.String,  # pipeline source slug, e.g. "respiratory_dashboard"
    "measure": pl.String,  # canonical signal name, see MEASURE_UNIT_SUFFIXES
    "geo_level": pl.String,  # one of GEO_LEVELS
    "geo": pl.String,  # canonical code within geo_level
    "stratum": pl.String,  # nullable; "age=0-17;sex=female" or None for "all"
    "time_type": pl.String,  # one of TIME_TYPES
    "reference_time": pl.Date,  # period END date (week-ending for weekly)
    # Date when only the run date is known; Datetime (naive UTC) when it is the UTC time of the pull, which is
    # what a pipeline with `report_time_is_pull_time` writes. validate_canonical accepts both.
    "report_time": pl.Date,
    "value": pl.Float64,  # nullable; numeric measures
    "value_text": pl.String,  # nullable; categorical measures (activity levels)
}

CANONICAL_COLUMNS: tuple[str, ...] = tuple(CANONICAL_SCHEMA)

#: The natural key. Duplicates on this tuple mean the conversion lost a
#: dimension (usually an un-encoded stratification) — `validate_canonical`
#: treats them as an error rather than silently letting the last row win.
KEY_COLUMNS: tuple[str, ...] = (
    "state",
    "source",
    "measure",
    "geo_level",
    "geo",
    "stratum",
    "time_type",
    "reference_time",
    "report_time",
)

GEO_LEVELS: frozenset[str] = frozenset(
    {
        "nation",
        "state",  # whole jurisdiction; geo == the state code
        "hhs_region",  # federal region, "1".."10"
        "state_region",  # state-defined region (CA RPHO, TX PHR, PA district…)
        "county",  # 5-digit FIPS preferred; else canonical county name
        # Below county, at whatever granularity the source publishes — town,
        # municipality, or census tract. Deliberately one level rather than
        # three: sources that publish here (DE's `location`) mix the kinds in a
        # single column, and the source's own label is the geo value, so
        # splitting them would require attribution the source does not give.
        # Consumers comparing sub-county values across states must check the
        # geo values, not just the level.
        "sub_county",
        "facility",  # single hospital / reporting facility
        "wastewater_site",  # single treatment plant
    }
)

#: Granularity of `reference_time`, which is always the period END date:
#: Dec 31 for "year", the month's last day for "month", the Saturday for
#: "week", the season's end for "season".
TIME_TYPES: frozenset[str] = frozenset({"day", "week", "month", "season", "year"})

#: Every measure name must end in one of these — the unit is part of the name.
MEASURE_UNIT_SUFFIXES: tuple[str, ...] = (
    "_count",  # raw counts (cases, admissions, deaths, tests)
    "_pct",  # 0-100 percentage
    "_rate",  # per-100k unless the name says otherwise
    "_ratio",
    "_level",  # categorical activity level -> value_text
    "_copies_per_person",  # wastewater gene copies normalized by population served
    "_copies_per_liter",  # wastewater gene copies as measured, un-normalized
    #   (distinct from _copies_per_person: not comparable across sites, since
    #   it does not account for the population or dilution behind the sample)
    "_index",  # unitless composite index
)

_MEASURE_RE = re.compile(r"^[a-z0-9]+(?:_[a-z0-9]+)*$")


def empty_canonical() -> pl.DataFrame:
    """An empty frame with the canonical schema — safe to concat against."""
    return pl.DataFrame(schema=CANONICAL_SCHEMA)


# --- time normalization -------------------------------------------------


def epiweek_ending(year: int, week: int) -> _dt.date:
    """MMWR (year, week) -> the Saturday that ends that week.

    MMWR week 1 ends on the first Saturday of the year that falls at least 4
    days into January; equivalently, the Saturday of the ISO-style week
    containing Jan 4. Weeks run Sunday..Saturday.
    """
    if not 1 <= week <= 53:
        raise ValueError(f"MMWR week out of range: {week}")
    jan4 = _dt.date(year, 1, 4)
    # Saturday ending the week containing Jan 4 (weekday(): Mon=0 .. Sat=5).
    week1_end = jan4 + _dt.timedelta(days=(5 - jan4.weekday()) % 7)
    return week1_end + _dt.timedelta(weeks=week - 1)


def epiweek_of(day: _dt.date) -> tuple[int, int]:
    """Inverse of `epiweek_ending`: a date -> the MMWR (year, week) holding it."""
    week_end = day + _dt.timedelta(days=(5 - day.weekday()) % 7)
    for year in (week_end.year, week_end.year - 1):
        start = epiweek_ending(year, 1)
        if week_end >= start:
            return year, (week_end - start).days // 7 + 1
    raise ValueError(f"could not place {day} in an MMWR week")  # pragma: no cover


def epiweek_ending_expr(year: str | pl.Expr, week: str | pl.Expr) -> pl.Expr:
    """Column-wise `epiweek_ending` — MMWR (year, week) columns -> week-ending Date.

    Mainly useful for *cross-checking* a source that publishes both an epiweek
    label and a week-ending date: where they disagree, one of them is wrong,
    and that is a silent-drift signal worth acting on rather than averaging
    over (CA publishes 28 such rows labelled with a 2024 week 53 that does not
    exist). Out-of-range weeks yield null.
    """
    year_expr = (pl.col(year) if isinstance(year, str) else year).cast(pl.Int32, strict=False)
    week_expr = (pl.col(week) if isinstance(week, str) else week).cast(pl.Int32, strict=False)
    jan4 = pl.date(year_expr, 1, 4)
    # Saturday ending the week containing Jan 4; dt.weekday() is 1=Mon..7=Sun.
    week1_end = jan4 + pl.duration(days=(6 - jan4.dt.weekday()) % 7)
    valid = week_expr.is_between(1, 53)
    return (
        pl.when(valid & year_expr.is_not_null())
        .then(week1_end + pl.duration(days=(week_expr - 1) * 7))
        .otherwise(None)
        .cast(pl.Date)
    )


def week_ending_expr(col: str | pl.Expr, *, reported: str = "end") -> pl.Expr:
    """Normalize a date column to the week-ENDING (Saturday) date.

    `reported="start"` shifts a week-start (Sunday) column forward 6 days;
    `reported="end"` snaps to the containing week's Saturday, which is a no-op
    for columns that are already week-ending.
    """
    expr = pl.col(col) if isinstance(col, str) else col
    if reported == "start":
        return expr.dt.offset_by("6d").cast(pl.Date)
    if reported == "end":
        # Saturday of the containing Sun..Sat week: weekday() is 1=Mon..7=Sun.
        return (expr + pl.duration(days=(6 - expr.dt.weekday() % 7))).cast(pl.Date)
    raise ValueError(f"reported must be 'start' or 'end', got {reported!r}")


def month_ending_expr(col: str | pl.Expr) -> pl.Expr:
    """Any date in a month -> that month's LAST day (`time_type="month"`)."""
    expr = pl.col(col) if isinstance(col, str) else col
    return expr.dt.month_end().cast(pl.Date)


def year_ending_expr(year: str | pl.Expr) -> pl.Expr:
    """A year number/column -> December 31 of that year (`time_type="year"`)."""
    year_expr = (pl.col(year) if isinstance(year, str) else year).cast(pl.Int32, strict=False)
    return pl.when(year_expr.is_not_null()).then(pl.date(year_expr, 12, 31)).otherwise(None).cast(pl.Date)


def parse_date_expr(col: str, *, formats: Iterable[str] = ()) -> pl.Expr:
    """Best-effort string -> Date, trying the common upstream formats.

    Coalesces over `formats` (then a default list), so a column mixing
    `2026-01-03` and `1/3/2026` still lands. Unparseable values become null,
    which `validate_canonical` then rejects — better a loud null than a
    silently wrong date.
    """
    candidates = tuple(formats) or ("%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y", "%d-%b-%Y", "%Y/%m/%d", "%b %d, %Y")
    stripped = pl.col(col).cast(pl.String).str.strip_chars()
    # `%Y` also accepts a two-digit year ("07/12/20" -> year 20 AD), so drop
    # any parse before year 1000 and let `%y` pick it up as 20YY.
    attempts = []
    for fmt in candidates:
        parsed = stripped.str.to_date(fmt, strict=False)
        attempts.append(pl.when(parsed.dt.year() >= 1000).then(parsed))
    # Last resort: ISO datetime of any precision ("2022-04-30T00:00:00.000",
    # "2022-04-30 00:00:00"). Socrata CSVs — which most of the federal-source
    # pipelines pull — always date columns this way, and none of the formats
    # above match it, so several pipelines had hand-rolled `.str.slice(0, 10)`
    # instead. Tried last so a real format never loses to the truncation.
    attempts.append(
        pl.when(stripped.str.contains(r"^\d{4}-\d{2}-\d{2}[T ]"))
        .then(stripped.str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False))
        .otherwise(None)
    )
    return pl.coalesce(attempts)


def epoch_ms_to_date_expr(col: str) -> pl.Expr:
    """ArcGIS/Tableau epoch-milliseconds column -> Date (TX and friends)."""
    return (pl.col(col).cast(pl.Int64) * 1000).cast(pl.Datetime("us")).dt.date()


# --- stratification -----------------------------------------------------


def stratum(**dims: str | None) -> str | None:
    """Canonical stratum string: `stratum(age="0-17", sex="female")`.

    Keys are sorted so the same stratification always renders identically
    (the value is part of KEY_COLUMNS, so formatting drift would fragment the
    key space). Empty / None / "all" values are dropped; all-dropped -> None,
    meaning unstratified.
    """
    parts = []
    for key in sorted(dims):
        raw = dims[key]
        if raw is None:
            continue
        value = str(raw).strip()
        if not value or value.lower() in {"all", "all ages", "total", "overall", "unstratified"}:
            continue
        if ";" in value or "=" in value:
            raise ValueError(f"stratum value may not contain ';' or '=': {value!r}")
        parts.append(f"{key}={value}")
    return ";".join(parts) or None


def stratum_expr(**dims: str | pl.Expr | None) -> pl.Expr:
    """Column-wise `stratum()`: values come from columns/exprs, keys are literal.

    Produces the same sorted `k=v;k=v` encoding, dropping null/"all" parts,
    and yields null when every part drops out.
    """
    parts: list[pl.Expr] = []
    for key in sorted(dims):
        source = dims[key]
        if source is None:
            continue
        expr = pl.col(source) if isinstance(source, str) else source
        cleaned = expr.cast(pl.String).str.strip_chars()
        keep = cleaned.is_not_null() & (cleaned.str.len_chars() > 0) & ~cleaned.str.to_lowercase().is_in(
            ["all", "all ages", "total", "overall", "unstratified"]
        )
        parts.append(pl.when(keep).then(pl.lit(f"{key}=") + cleaned).otherwise(None))
    if not parts:
        return pl.lit(None, dtype=pl.String)
    joined = pl.concat_str(parts, separator=";", ignore_nulls=True)
    return pl.when(joined.str.len_chars() > 0).then(joined).otherwise(None)


# --- wide -> long -------------------------------------------------------


def melt_to_canonical(
    df: pl.DataFrame,
    *,
    state: str,
    source: str,
    measures: Mapping[str, str],
    reference_time: str | pl.Expr,
    report_time: _dt.date | str | pl.Expr,
    geo: str | pl.Expr,
    geo_level: str | pl.Expr,
    time_type: str = "week",
    stratum: str | pl.Expr | None = None,
    categorical: Iterable[str] = (),
) -> pl.DataFrame:
    """Melt a wide source frame into the canonical long schema.

    `measures` maps source column -> canonical measure name; columns absent
    from the map are dropped (explicitly: an unmapped column is a column
    nobody has decided the meaning of yet). `geo`, `reference_time` and
    `stratum` each take either a column name or an expression, so a source
    that carries no geo column passes `pl.lit("ca")`.

    Measures named in `categorical` land in `value_text`; the rest are cast to
    Float64 in `value`, stripping `%` and thousands separators first.
    """
    if isinstance(geo_level, str) and geo_level not in GEO_LEVELS:
        raise ValueError(f"unknown geo_level {geo_level!r}; expected one of {sorted(GEO_LEVELS)}")
    if time_type not in TIME_TYPES:
        raise ValueError(f"unknown time_type {time_type!r}; expected one of {sorted(TIME_TYPES)}")
    missing = [column for column in measures if column not in df.columns]
    if missing:
        raise KeyError(f"{state}/{source}: measure columns absent from frame: {missing}")

    categorical_set = set(categorical)
    as_expr = lambda spec: pl.col(spec) if isinstance(spec, str) else spec  # noqa: E731

    dims = {
        "state": pl.lit(state.lower()),
        "source": pl.lit(source),
        # A source may mix levels in one frame (a statewide row alongside its
        # regions), so geo_level accepts an expression as well as a literal;
        # expression values are checked by validate_canonical instead.
        "geo_level": pl.lit(geo_level) if isinstance(geo_level, str) else geo_level.cast(pl.String),
        "geo": as_expr(geo).cast(pl.String),
        "stratum": pl.lit(None, dtype=pl.String) if stratum is None else as_expr(stratum).cast(pl.String),
        "time_type": pl.lit(time_type),
        "reference_time": as_expr(reference_time).cast(pl.Date),
        # A literal covers snapshot_at_fetch (most sources); a column/expression
        # supports sources that publish a genuine per-row publish date.
        "report_time": (
            pl.lit(report_time, dtype=pl.Datetime("us"))
            if isinstance(report_time, _dt.datetime)
            else pl.lit(report_time, dtype=pl.Date)
            if isinstance(report_time, _dt.date)
            else as_expr(report_time).cast(pl.Date)
        ),
    }

    frames = []
    for column, measure in measures.items():
        text = pl.col(column).cast(pl.String).str.strip_chars()
        is_categorical = measure in categorical_set or column in categorical_set
        numeric = (
            text.str.replace_all(r"[,$%\s]", "").str.replace_all(r"^\((.*)\)$", "-$1").cast(pl.Float64, strict=False)
        )
        frames.append(
            df.select(
                **dims,
                measure=pl.lit(measure),
                value=pl.lit(None, dtype=pl.Float64) if is_categorical else numeric,
                value_text=text if is_categorical else pl.lit(None, dtype=pl.String),
            )
        )
    if not frames:
        return empty_canonical()
    return pl.concat(frames, how="vertical").select(*CANONICAL_COLUMNS)


def long_to_canonical(
    df: pl.DataFrame,
    *,
    state: str,
    source: str,
    measure: str | pl.Expr,
    value: str | pl.Expr | None = None,
    value_text: str | pl.Expr | None = None,
    reference_time: str | pl.Expr,
    report_time: _dt.date | str | pl.Expr,
    geo: str | pl.Expr,
    geo_level: str | pl.Expr,
    time_type: str | pl.Expr = "week",
    stratum: str | pl.Expr | None = None,
) -> pl.DataFrame:
    """Canonicalize an ALREADY-LONG source, where `measure` comes from the data.

    `melt_to_canonical` handles the wide case, mapping each source *column* to
    one fixed measure name. It cannot express the very common long shape where
    the measure name depends on a row-level label — a `pathogen` column, or a
    pathogen x care-setting pair — because the name varies per row, not per
    column. Those conversions previously hand-rolled
    `df.select(...).select(*CANONICAL_COLUMNS)`, duplicating the column list and
    the dtype casts in every pipeline.

    Pass `measure` as an expression (typically
    `pl.col("pathogen").replace_strict(MAP, default=None)`); rows whose measure
    resolves to null are dropped, which is how you filter out labels you have
    deliberately not mapped.

    Supply `value` for numeric measures, `value_text` for categorical ones, or
    both when the frame carries a mix (each row must populate exactly one —
    `validate_canonical` enforces that).
    """
    if value is None and value_text is None:
        raise ValueError(f"{state}/{source}: long_to_canonical needs value and/or value_text")
    as_expr = lambda spec: pl.col(spec) if isinstance(spec, str) else spec  # noqa: E731
    numeric = (
        pl.lit(None, dtype=pl.Float64)
        if value is None
        else as_expr(value)
        .cast(pl.String)
        .str.strip_chars()
        .str.replace_all(r"[,$%\s]", "")
        .cast(pl.Float64, strict=False)
    )
    out = df.select(
        state=pl.lit(state.lower()),
        source=pl.lit(source),
        measure=as_expr(measure).cast(pl.String),
        geo_level=pl.lit(geo_level) if isinstance(geo_level, str) else geo_level.cast(pl.String),
        geo=as_expr(geo).cast(pl.String),
        stratum=pl.lit(None, dtype=pl.String) if stratum is None else as_expr(stratum).cast(pl.String),
        time_type=pl.lit(time_type) if isinstance(time_type, str) else time_type.cast(pl.String),
        reference_time=as_expr(reference_time).cast(pl.Date),
        report_time=(
            pl.lit(report_time, dtype=pl.Datetime("us"))
            if isinstance(report_time, _dt.datetime)
            else pl.lit(report_time, dtype=pl.Date)
            if isinstance(report_time, _dt.date)
            else as_expr(report_time).cast(pl.Date)
        ),
        value=numeric,
        value_text=(
            pl.lit(None, dtype=pl.String) if value_text is None else as_expr(value_text).cast(pl.String).str.strip_chars()
        ),
    ).select(*CANONICAL_COLUMNS)
    # An unmapped label is an intentional omission, not a row with a null name.
    return out.filter(pl.col("measure").is_not_null())


def finalize_canonical(df: pl.DataFrame) -> pl.DataFrame:
    """Drop all-null-value rows, dedupe exact repeats, sort deterministically.

    Upstream wide frames are usually sparse (a metric column populated only
    for some regions/ages), and a row with neither `value` nor `value_text` is
    noise rather than a reported absence — it carries no information the key
    doesn't already imply. Sorting makes the parquet byte-stable across runs,
    which is what lets golden-file diffs be meaningful.
    """
    return (
        df.select(*CANONICAL_COLUMNS)
        .filter(pl.col("value").is_not_null() | pl.col("value_text").is_not_null())
        .unique(keep="first")
        .sort(list(KEY_COLUMNS))
    )


def drop_key_conflicts(df: pl.DataFrame, *, name: str = "frame") -> pl.DataFrame:
    """Drop every row in a key group that carries conflicting values.

    Run AFTER `finalize_canonical` (which already removes exact repeats), so
    what reaches here is a source publishing two *different* values for the
    same `(measure, geo, stratum, time, report_time)` key — e.g. CA emits a
    duplicated week whose ED-visit percentages differ by 0.1.

    Deliberately drops *all* rows in a conflicting group rather than picking a
    winner: with no version axis to order them by, "first" and "max" are both
    fabrications, and a wrong value that validates is worse than a missing one.
    The drop is logged at WARNING with counts — a rising number means upstream
    duplication is getting worse and deserves a look.

    Call this explicitly, per pipeline, only where the conflict is known and
    documented. It is not folded into `finalize_canonical` because a silent
    fleet-wide conflict sink would hide exactly the corruption the key
    uniqueness check exists to surface.
    """
    conflicts = (
        df.group_by(KEY_COLUMNS)
        .agg(pl.len().alias("_n"))
        .filter(pl.col("_n") > 1)
        .drop("_n")
    )
    if not conflicts.height:
        return df
    # nulls_equal: `stratum` is null for unstratified rows, and the default
    # null-never-matches join semantics would silently drop nothing there.
    clean = df.join(conflicts, on=list(KEY_COLUMNS), how="anti", nulls_equal=True)
    logger.warning(
        "%s: dropped %d rows across %d conflicting key groups (upstream published "
        "differing values for the same key)",
        name,
        df.height - clean.height,
        conflicts.height,
    )
    return clean


def drop_in_progress_weeks(df: pl.DataFrame, *, name: str = "frame") -> pl.DataFrame:
    """Drop rows whose period ends after `report_time`.

    Some dashboards publish a partial count for the week still in progress.
    Those counts aren't a completed observation, and `validate_canonical`
    rejects a `reference_time` after `report_time`. Call explicitly, per
    pipeline, where upstream is known to do this.
    """
    clean = df.filter(pl.col("reference_time") <= pl.col("report_time"))
    if dropped := df.height - clean.height:
        logger.info("%s: dropped %d row(s) for the in-progress current week", name, dropped)
    return clean


# --- validation ---------------------------------------------------------


class CanonicalSchemaError(ValueError):
    """Raised when a frame violates the canonical contract."""


def validate_canonical(df: pl.DataFrame, *, name: str = "frame") -> pl.DataFrame:
    """Assert the canonical contract, returning `df` unchanged on success.

    Checks the things that would silently corrupt a shared store: column set
    and dtypes, enum membership for `geo_level`/`time_type`, measure naming
    (lowercase snake_case with a unit suffix), exactly-one-of
    `value`/`value_text`, non-null keys, and uniqueness on `KEY_COLUMNS`.
    """
    errors: list[str] = []

    if tuple(df.columns) != CANONICAL_COLUMNS:
        errors.append(f"columns are {tuple(df.columns)}, expected {CANONICAL_COLUMNS}")
    else:
        for column, dtype in CANONICAL_SCHEMA.items():
            allowed = (pl.Date, pl.Datetime("us")) if column == "report_time" else (dtype,)
            if df.schema[column] not in allowed:
                errors.append(f"column {column!r} has dtype {df.schema[column]}, expected {dtype}")

    if errors:  # dtype/shape problems make the row-level checks meaningless
        raise CanonicalSchemaError(f"{name}: " + "; ".join(errors))

    if df.height:
        bad_levels = set(df["geo_level"].unique().to_list()) - GEO_LEVELS
        if bad_levels:
            errors.append(f"unknown geo_level values: {sorted(bad_levels)}")
        bad_times = set(df["time_type"].unique().to_list()) - TIME_TYPES
        if bad_times:
            errors.append(f"unknown time_type values: {sorted(bad_times)}")

        bad_measures = sorted(
            m
            for m in df["measure"].unique().to_list()
            if m is None or not _MEASURE_RE.match(m) or not m.endswith(MEASURE_UNIT_SUFFIXES)
        )
        if bad_measures:
            errors.append(
                f"measure names must be snake_case and end in one of {MEASURE_UNIT_SUFFIXES}: {bad_measures[:10]}"
            )

        both = df.filter(pl.col("value").is_not_null() & pl.col("value_text").is_not_null()).height
        if both:
            errors.append(f"{both} rows set both value and value_text (exactly one must be non-null)")
        neither = df.filter(pl.col("value").is_null() & pl.col("value_text").is_null()).height
        if neither:
            errors.append(f"{neither} rows set neither value nor value_text (call finalize_canonical)")

        for column in KEY_COLUMNS:
            if column == "stratum":  # nullable by design: null == unstratified
                continue
            nulls = df[column].null_count()
            if nulls:
                errors.append(f"{nulls} null values in key column {column!r}")

        duplicates = df.height - df.select(KEY_COLUMNS).n_unique()
        if duplicates:
            sample = (
                df.group_by(KEY_COLUMNS)
                .len()
                .filter(pl.col("len") > 1)
                .sort("len", descending=True)
                .head(3)
                .to_dicts()
            )
            errors.append(f"{duplicates} duplicate rows on KEY_COLUMNS; worst: {sample}")

        # A season's reference_time is its scheduled end, which is still ahead while it is in progress.
        report_date = pl.col("report_time").dt.date() if df.schema["report_time"] != pl.Date else pl.col("report_time")
        future = df.filter((pl.col("reference_time") > report_date) & (pl.col("time_type") != "season")).height
        if future:
            errors.append(f"{future} rows have reference_time after report_time")

    if errors:
        raise CanonicalSchemaError(f"{name}: " + "; ".join(errors))
    return df
