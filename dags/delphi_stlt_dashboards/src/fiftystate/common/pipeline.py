"""Base pipeline abstraction — Airflow-friendly, idempotent runs.

Target contract (AGENTS.md): pipelines implement
`pull_raw` (fetch upstream bytes) and `parse` (bytes -> DataFrame); `run()`
owns fetch -> checksum -> persist raw -> skip-if-unchanged -> parse ->
transform -> load, so the fetch/dedup/persist dance isn't copy-pasted into
every pipeline's own `run()` override.

Migration note: 129 pipelines predate this split and fully override `run()`
themselves (they never call the base implementation below), implementing only
`extract`/`transform` and their own inline fetch+checksum+write block. `extract`
is kept as a concrete method (not abstract) with a shim default of
`parse(pull_raw(as_of))` so already-migrated pipelines don't need to implement
it, while unmigrated pipelines keep overriding it exactly as before — nothing
about their instantiation or behavior changes. `pull_raw`/`parse` are
intentionally NOT abstractmethods, for the same reason: making them abstract
would break instantiation (`pipeline = XPipeline()` at import time) for every
pipeline that hasn't migrated yet, since ABC blocks instantiation of any
subclass with unimplemented abstractmethods regardless of whether `run()` is
overridden. Only `transform` remains a true abstractmethod (all pipelines,
migrated or not, implement it).
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, ClassVar

import polars as pl

from fiftystate.common.io import write_parquet
from fiftystate.common.paths import ensure_data_dirs, parquet_path, pipeline_output_dir
from fiftystate.common.raw import RawArtifact, read_last_success_digest, write_last_success_digest

logger = logging.getLogger("fiftystate.pipeline")


@dataclass
class Pipeline(ABC):
    """One extract-transform-load unit for a single state data source."""

    state: str
    source: str
    output_name: str = "data"
    output_layer: str = "processed"
    skip_by_default: bool = False
    # --- validation config (deterministic checks, see fiftystate.validation).
    # History-derived bands need no per-source tuning; these are the only
    # static knobs and their defaults suit most weekly sources.
    cadence_days: int = 7  # expected data-update cadence (data max-date, not run)
    # The weekday the source says it updates (0 = Monday), when its page or README says so. Informational:
    # the run log carries it so a reader can tell "not due yet" from "overdue".
    update_weekday: int | None = None
    # How the scheduler looks at this source (docs/STLT_LOCAL_SCHEDULE.md). Every pipeline must choose:
    # "change_check": `change_token` is implemented, so every run asks for it and pulls only on a change;
    # "daily": there is no cheap check, so the source is pulled once a day.
    schedule: str | None = None
    staleness_days: int | None = None  # yellow when max data date older; default 2*cadence+7
    date_column: str | None = None  # override auto-detection of the data-date column
    validate_on_run: bool = True
    # True: canonical `report_time` is the UTC time the data was pulled (a naive UTC datetime), and the
    # run date `as_of` (an Eastern date) only names folders and files. False: `report_time` stays whatever
    # `to_canonical` wrote, normally the run date.
    report_time_is_pull_time: bool = False
    # Reviewer links, name -> URL. Rules in projects/README.md.
    dashboard_urls: ClassVar[dict[str, str]] = {}

    @property
    def pipeline_id(self) -> str:
        return f"{self.state.lower()}/{self.source.lower()}"

    def change_token(self) -> str | None:
        """A cheap fingerprint of upstream's current state, or None when the source has no cheap check.

        Implementations make one or a few small metadata requests (`fiftystate.common.change`) and
        return text that changes when the data does. A scheduler (`tools/stlt_scheduled.py`) pulls
        only when the token differs from the one seen at its last pull; `run()` itself ignores it.
        """
        return None

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        """Fetch upstream bytes, returned unmodified as a RawArtifact.

        New pipelines implement this instead of `extract`. Not abstract (see
        module docstring) — the default raises so a pipeline that implements
        neither `pull_raw` nor `extract` fails loudly at run() time.
        """
        raise NotImplementedError(f"{type(self).__name__} must implement pull_raw() or extract()")

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> pl.DataFrame | dict[str, pl.DataFrame]:
        """Decode a RawArtifact into a DataFrame. Pairs with `pull_raw`.

        Most sources return a single DataFrame. Sources whose raw fetch
        genuinely yields several independent tables (e.g. nc/respiratory_dashboard's
        9 Tableau story-point tabs) may return dict[str, pl.DataFrame] instead —
        `run()`/`load()` handle both shapes uniformly (see `load()`).
        """
        raise NotImplementedError(f"{type(self).__name__} must implement parse() or extract()")

    def extract(self, as_of: date | None = None) -> pl.DataFrame:
        """Fetch or read raw inputs. No side effects outside data/ unless documented.

        Temporary migration shim: default implementation is
        `parse(pull_raw(as_of))`. Unmigrated pipelines override this method
        directly (as a plain concrete override — no abstractmethod requirement
        blocks that) and never hit this default.
        """
        return self.parse(self.pull_raw(as_of), as_of)

    @abstractmethod
    def transform(
        self, raw: pl.DataFrame | dict[str, pl.DataFrame], as_of: date | None = None
    ) -> pl.DataFrame | dict[str, pl.DataFrame]:
        """Normalize to the project's canonical schema for this source.

        Receives whatever `parse()` returned (single frame or named dict) and
        must return the same shape it was given — multi-output pipelines are
        responsible for their own per-frame logic (e.g. only transforming one
        of several tabs, passing the rest through unchanged).
        """

    def to_canonical(
        self, frames: dict[str, pl.DataFrame], as_of: date | None = None
    ) -> pl.DataFrame | None:
        """Map this source's own shape onto the canonical long schema.

        Receives `transform()`'s output normalized to a name->frame mapping
        (single-frame pipelines get `{output_name: df}`), and returns ONE
        canonical frame (see `fiftystate.common.schema`) covering every
        measure this source publishes — canonical rows carry `measure`, so
        multi-frame sources collapse into a single frame here.

        Returning `None` (the default) means "not converted yet"; `run()` then
        writes no canonical output and `scripts/canonicalize.py` reports the
        pipeline as unconverted. Deliberately not abstract: conversion is
        landing incrementally across 131 pipelines, and an unconverted
        pipeline must keep producing its processed parquet meanwhile.

        Implementations should return `finalize_canonical(...)` output; `run()`
        validates against the contract and refuses to write a frame that
        violates it.
        """
        del frames, as_of
        return None

    def _write_canonical(
        self, frames: dict[str, pl.DataFrame], as_of: date | None, pulled_at: datetime | None = None
    ) -> str | None:
        """Convert + validate + persist the canonical frame, if implemented.

        Validation failure here is fatal to the run, unlike `_validate()`'s
        soft verdicts: a frame that breaks the schema contract is exactly the
        silent-corruption case the contract exists to prevent, and the
        processed parquet is already safely on disk by this point.
        """
        from fiftystate.common.schema import validate_canonical

        canonical = self.to_canonical(frames, as_of=as_of)
        if canonical is None:
            return None
        if self.report_time_is_pull_time:
            pulled_at = pulled_at or datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
            canonical = canonical.with_columns(report_time=pl.lit(pulled_at, dtype=pl.Datetime("us")))
        validate_canonical(canonical, name=f"{self.pipeline_id} canonical")
        as_of_str = as_of.isoformat() if as_of else None
        path = str(parquet_path(self.state, self.source, layer="canonical", name="canonical", as_of=as_of_str))
        write_parquet(canonical, path)
        logger.info("wrote %s canonical rows to %s", canonical.height, path)
        return path

    def _path_for(self, name: str, as_of: date | None) -> str:
        as_of_str = as_of.isoformat() if as_of else None
        return str(parquet_path(self.state, self.source, layer=self.output_layer, name=name, as_of=as_of_str))

    def output_path(self, as_of: date | None = None) -> str:
        return self._path_for(self.output_name, as_of)

    def load(self, df: pl.DataFrame | dict[str, pl.DataFrame], as_of: date | None = None) -> str:
        """Write parsed/transformed output to the processed layer.

        Single-frame case (unchanged from before): write to `output_path()`,
        return that file's path.

        Multi-frame case (dict[str, pl.DataFrame]): write each entry to
        parquet_path(..., name=key) under the same layer, return the
        containing directory (there's no single "the" output file).
        """
        if isinstance(df, dict):
            if not df:
                raise ValueError(f"{self.pipeline_id}: load() received an empty frame mapping")
            for name, frame in df.items():
                path = self._path_for(name, as_of)
                write_parquet(frame, path)
                logger.info("wrote %s rows to %s", frame.height, path)
            directory = str(pipeline_output_dir(self.state, self.source, layer=self.output_layer))
            logger.info("wrote %d frames to %s", len(df), directory)
            return directory
        path = self.output_path(as_of)
        write_parquet(df, path)
        logger.info("wrote %s rows to %s", df.height, path)
        return path

    def _existing_output_for(self, as_of: date | None) -> str | None:
        """Processed output already on disk for THIS SPECIFIC as_of, if any.

        Single-frame pipelines: the well-known output_path(as_of). Multi-frame
        pipelines have no single "the" output file, so any parquet stamped
        with this as_of's suffix in the processed dir counts — the directory
        itself stands in for "already there". Deliberately as_of-scoped (not
        "any output ever written"): dedup must not skip a NEW as_of just
        because some OLDER as_of's output happens to exist.
        """
        single = self.output_path(as_of)
        if Path(single).exists():
            return single
        as_of_str = as_of.isoformat() if as_of else None
        if as_of_str is None:
            return None
        directory = pipeline_output_dir(self.state, self.source, layer=self.output_layer)
        if any(directory.glob(f"*_{as_of_str}.parquet")):
            return str(directory)
        return None

    def run(self, as_of: date | None = None, **kwargs: Any) -> str:
        """
        Execute the full pipeline. Safe to call from Airflow PythonOperator.

        Extra kwargs are ignored by default; subclasses may use them for overrides.
        `as_of` defaults to today when not given, so every run — including ad
        hoc/manual invocations — archives under a dated `data/raw/.../{as_of}/`
        directory rather than the undated `unknown/` bucket.

        Migrated pipelines (pull_raw/parse implemented): fetch -> checksum ->
        persist raw -> skip parse only if BOTH the raw digest matches the last
        digest that completed load() successfully AND processed output for
        this as_of already exists -> else parse -> transform -> load to
        data/processed/.

        Unmigrated pipelines override run() entirely and never reach this
        implementation.
        """
        # The pull time stamps the version; callers (tests, replays) may pass one in.
        pulled_at = kwargs.get("pulled_at") or datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
        as_of = as_of or date.today()
        ensure_data_dirs()
        logger.info("starting pipeline %s as_of=%s", self.pipeline_id, as_of)
        if not type(self).dashboard_urls:
            logger.warning("%s declares no dashboard_urls (reviewer source links)", self.pipeline_id)
        raw = self.pull_raw(as_of=as_of)
        digest = raw.checksum()
        # Read the last digest to *successfully complete load()* — not the
        # digest of the most recently persisted artifact dir. persist() below
        # writes bytes unconditionally (even if parse/load later fails), so a
        # crashed run must not advance this baseline: the next run should
        # retry parse/load and fail loudly again rather than being skipped.
        previous_digest = read_last_success_digest(self.state, self.source)
        raw.persist(self.state, self.source, as_of)
        existing = self._existing_output_for(as_of)
        if digest == previous_digest and existing is not None:
            logger.info("raw unchanged and output exists for as_of=%s, skipping", as_of)
            # Still validate: staleness (max data date not advancing while
            # pulls succeed) is exactly the case an unchanged raw can hide.
            self._validate(raw, None, as_of)
            return existing
        if digest == previous_digest:
            logger.info("raw unchanged but no output for as_of=%s, parsing", as_of)
        transformed = self.transform(self.parse(raw, as_of=as_of), as_of=as_of)
        path = self.load(transformed, as_of=as_of)
        frames = transformed if isinstance(transformed, dict) else {self.output_name: transformed}
        self._write_canonical(frames, as_of, pulled_at)
        # Only now — after load() and the canonical conversion have succeeded —
        # does this digest become the dedup baseline, so a failed conversion is
        # retried on the next run instead of skipped.
        write_last_success_digest(self.state, self.source, digest)
        self._validate(raw, frames, as_of)
        return path

    def _validate(
        self,
        raw: RawArtifact | None,
        frames: dict[str, pl.DataFrame] | None,
        as_of: date | None,
    ) -> None:
        """Post-load deterministic validation. Never fails the run — a broken
        validator must not block ingestion; problems surface as red verdicts."""
        if not self.validate_on_run:
            return
        try:
            from fiftystate.validation import validate_pipeline

            validate_pipeline(self, raw=raw, frames=frames, as_of=as_of)
        except Exception:
            logger.exception("validation errored for %s (non-fatal)", self.pipeline_id)
