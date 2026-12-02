"""Signal mapping — the versioned pairing of scraped signals to federal signals.

This is the layer's primary artifact (see notes/STATE.md):
one machine-readable TOML file, strictly validated on load. The human report and
the weekly divergence metrics are both renderings of this mapping — never let a
second representation of the pairing exist.

Pairs with status ``no_federal_match`` are first-class: they record that we
*looked* and found nothing usable, so agents must not force comparisons against
weak matches (the alert-fatigue generator).
"""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_MAP_PATH = Path(__file__).parent / "signal_map.toml"

# Pairing lifecycle, not a health verdict. Health verdicts (ok/diverged/...)
# live in the comparison output, keyed by pair id.
PAIR_STATUSES = frozenset({"candidate", "confirmed", "no_federal_match", "retired"})
CONFIDENCE_TIERS = frozenset({"low", "medium", "high"})
GEO_LEVELS = frozenset({"state", "county"})
CADENCES = frozenset({"daily", "weekly"})
# How the state series' dates map onto epi weeks when resampling/aligning.
WEEK_CONVENTIONS = frozenset({"mmwr", "iso", "week_ending_sat", "week_ending_sun"})
TRANSFORMS = frozenset({"level", "diff", "log"})
AGGS = frozenset({"mean", "sum", "last"})


class MappingError(ValueError):
    """signal_map.toml failed validation."""


@dataclass(frozen=True)
class StateSignal:
    """One column of one pipeline's parquet output — the locally scraped side."""

    state: str
    source: str
    signal: str  # value column name in the parquet
    output: str = "data"  # parquet basename (multi-frame pipelines have several)
    date_col: str = "report_date"
    geo_level: str = "state"
    geo_col: str | None = None  # required when geo_level == "county"
    cadence: str = "weekly"
    week_convention: str = "week_ending_sat"

    @property
    def id(self) -> str:
        return f"{self.state}/{self.source}/{self.output}:{self.signal}"


@dataclass(frozen=True)
class FederalSignal:
    """A federal reference signal, fetched via the Delphi Epidata API."""

    data_source: str  # e.g. "nssp", "nhsn", "fluview"
    signal: str
    endpoint: str = "covidcast"
    geo_type: str = "state"
    cadence: str = "weekly"

    @property
    def id(self) -> str:
        return f"{self.endpoint}/{self.data_source}:{self.signal}@{self.geo_type}"


@dataclass(frozen=True)
class CompareConfig:
    """Per-pair knobs for the comparison; defaults suit weekly state-level rates."""

    # Search band for lag optimization, in days, as (state minus federal).
    # State dashboards typically lead federal aggregation by days–weeks.
    lag_band_days: tuple[int, int] = (-14, 7)
    # Expected log10(state/federal) after alignment; None = unknown (scale
    # check then only monitors stability, not the level itself).
    expected_log10_ratio: float | None = None
    per_capita: bool = False
    transform: str = "diff"  # correlate on differences by default, not levels
    agg: str = "mean"  # daily -> weekly resampling


@dataclass(frozen=True)
class SignalPair:
    id: str
    state_signal: StateSignal
    status: str = "candidate"
    confidence: str = "low"
    # None iff status == "no_federal_match"
    federal_signal: FederalSignal | None = None
    compare: CompareConfig = field(default_factory=CompareConfig)
    # Geo alignment method, e.g. "direct" (same level) or "sum_to_state"
    # (county signal vs its state aggregate — record explicitly, per the note).
    geo_alignment: str = "direct"
    notes: str = ""

    @property
    def comparable(self) -> bool:
        return self.status in ("candidate", "confirmed") and self.federal_signal is not None


@dataclass(frozen=True)
class SignalMap:
    version: int
    pairs: tuple[SignalPair, ...]

    def by_id(self, pair_id: str) -> SignalPair:
        for pair in self.pairs:
            if pair.id == pair_id:
                return pair
        raise KeyError(pair_id)

    @property
    def comparable_pairs(self) -> tuple[SignalPair, ...]:
        return tuple(p for p in self.pairs if p.comparable)

    @property
    def federal_signals(self) -> tuple[FederalSignal, ...]:
        """Deduplicated federal signals needed to run the comparisons."""
        seen: dict[str, FederalSignal] = {}
        for pair in self.comparable_pairs:
            assert pair.federal_signal is not None
            seen.setdefault(pair.federal_signal.id, pair.federal_signal)
        return tuple(seen.values())


def _require_keys(table: dict, allowed: set[str], required: set[str], where: str) -> None:
    unknown = set(table) - allowed
    if unknown:
        raise MappingError(f"{where}: unknown keys {sorted(unknown)}")
    missing = required - set(table)
    if missing:
        raise MappingError(f"{where}: missing required keys {sorted(missing)}")


def _check(value: str, allowed: frozenset[str], what: str, where: str) -> str:
    if value not in allowed:
        raise MappingError(f"{where}: {what} must be one of {sorted(allowed)}, got {value!r}")
    return value


def _parse_state_signal(table: dict, where: str) -> StateSignal:
    _require_keys(
        table,
        allowed={"state", "source", "signal", "output", "date_col", "geo_level", "geo_col", "cadence", "week_convention"},
        required={"state", "source", "signal"},
        where=where,
    )
    sig = StateSignal(**table)
    _check(sig.geo_level, GEO_LEVELS, "geo_level", where)
    _check(sig.cadence, CADENCES, "cadence", where)
    _check(sig.week_convention, WEEK_CONVENTIONS, "week_convention", where)
    if sig.geo_level == "county" and not sig.geo_col:
        raise MappingError(f"{where}: county-level signals must set geo_col")
    return sig


def _parse_federal_signal(table: dict, where: str) -> FederalSignal:
    _require_keys(
        table,
        allowed={"data_source", "signal", "endpoint", "geo_type", "cadence"},
        required={"data_source", "signal"},
        where=where,
    )
    sig = FederalSignal(**table)
    _check(sig.cadence, CADENCES, "cadence", where)
    return sig


def _parse_compare(table: dict, where: str) -> CompareConfig:
    _require_keys(
        table,
        allowed={"lag_band_days", "expected_log10_ratio", "per_capita", "transform", "agg"},
        required=set(),
        where=where,
    )
    if "lag_band_days" in table:
        band = table["lag_band_days"]
        if not (isinstance(band, list) and len(band) == 2 and all(isinstance(x, int) for x in band) and band[0] <= band[1]):
            raise MappingError(f"{where}: lag_band_days must be [lo, hi] with lo <= hi")
        table = {**table, "lag_band_days": (band[0], band[1])}
    cfg = CompareConfig(**table)
    _check(cfg.transform, TRANSFORMS, "transform", where)
    _check(cfg.agg, AGGS, "agg", where)
    return cfg


def _parse_pair(table: dict, index: int) -> SignalPair:
    where = f"pair[{index}]"
    _require_keys(
        table,
        allowed={"id", "status", "confidence", "state", "federal", "compare", "geo_alignment", "notes"},
        required={"id", "state"},
        where=where,
    )
    where = f"pair {table['id']!r}"
    status = _check(table.get("status", "candidate"), PAIR_STATUSES, "status", where)
    confidence = _check(table.get("confidence", "low"), CONFIDENCE_TIERS, "confidence", where)

    federal = None
    if "federal" in table:
        federal = _parse_federal_signal(table["federal"], where)
    if status == "no_federal_match" and federal is not None:
        raise MappingError(f"{where}: status no_federal_match must not carry a federal signal")
    if status in ("candidate", "confirmed") and federal is None:
        raise MappingError(f"{where}: status {status!r} requires a [pair.federal] table")

    return SignalPair(
        id=table["id"],
        status=status,
        confidence=confidence,
        state_signal=_parse_state_signal(table["state"], where),
        federal_signal=federal,
        compare=_parse_compare(table.get("compare", {}), where),
        geo_alignment=table.get("geo_alignment", "direct"),
        notes=table.get("notes", ""),
    )


def load_signal_map(path: Path | None = None) -> SignalMap:
    path = path or DEFAULT_MAP_PATH
    with open(path, "rb") as f:
        doc = tomllib.load(f)

    _require_keys(doc, allowed={"version", "pair"}, required={"version"}, where=str(path))
    pairs = tuple(_parse_pair(t, i) for i, t in enumerate(doc.get("pair", [])))

    ids = [p.id for p in pairs]
    dupes = {i for i in ids if ids.count(i) > 1}
    if dupes:
        raise MappingError(f"duplicate pair ids: {sorted(dupes)}")
    return SignalMap(version=doc["version"], pairs=pairs)
