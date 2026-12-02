"""RawArtifact — unmodified upstream bytes, archived and checksummed before parsing.

Part of the raw/processed split (AGENTS.md): `data/raw/`
holds byte-for-byte upstream artifacts keyed by as_of; `data/processed/` holds
the parsed/normalized parquet. Checksumming happens here, on raw bytes, not on
the parsed frame — that's the whole point of the split (detect "200 OK but
garbage", support replay-backfill after a parser fix, distinguish upstream
drift from a parser bug).
"""

from __future__ import annotations

import hashlib
import logging
import shutil
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from fiftystate.common.paths import RAW_DIR

logger = logging.getLogger("fiftystate.raw")

_SIDECAR_NAME = "_artifact.sha256"
_LAST_SUCCESS_NAME = "_last_success.sha256"


@dataclass
class RawArtifact:
    """A thin wrapper over dict[str, bytes]: part-name -> raw bytes.

    Single-file sources use one part (e.g. {"data.csv": b"..."}). Multi-part
    sources (Tableau story-point tabs, Power BI query responses) use one entry
    per part, so each can later be persisted/replayed independently.
    """

    parts: dict[str, bytes] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Reject non-bytes parts at construction, naming the offending part.

        The failure mode this prevents is real: a fetch helper that decodes or
        parses before returning (mt/tableau.py once returned decoded
        DataFrames from its raw-fetch path) puts a non-bytes value into a raw
        part, and without this the error surfaces much later and much less
        legibly — a TypeError inside `checksum()`, or a str silently
        re-encoded on write, defeating the byte-for-byte archive guarantee.
        """
        bad = {name: type(value).__name__ for name, value in self.parts.items() if not isinstance(value, bytes)}
        if bad:
            raise TypeError(
                f"RawArtifact parts must be raw bytes; got {bad}. "
                "A fetch helper is decoding or parsing before returning — "
                "return the undecoded body and decode in parse() instead."
            )

    def checksum(self) -> str:
        """Sha256 over parts sorted by name — stable regardless of fetch order."""
        digest = hashlib.sha256()
        for name in sorted(self.parts):
            digest.update(name.encode("utf-8"))
            digest.update(b"\0")
            digest.update(self.parts[name])
        return digest.hexdigest()

    @staticmethod
    def _dir(state: str, source: str, as_of: date | str | None) -> Path:
        as_of_str = as_of.isoformat() if isinstance(as_of, date) else (as_of or "unknown")
        return RAW_DIR / state.lower() / source.lower() / as_of_str

    def persist(self, state: str, source: str, as_of: date | None) -> Path:
        """Write each part unmodified under data/raw/{state}/{source}/{as_of}/{part},
        plus a whole-artifact .sha256 sidecar. Idempotent: re-persisting the same
        as_of overwrites in place (Airflow-safe backfill re-runs) -- any stale
        parts left over from a previous persist of this as_of (e.g. a source
        that renamed/dropped a part) are cleared first, so the directory always
        contains exactly this artifact's parts."""
        directory = self._dir(state, source, as_of)
        if directory.exists():
            shutil.rmtree(directory)
        directory.mkdir(parents=True, exist_ok=True)
        for name, content in self.parts.items():
            (directory / name).write_bytes(content)
        digest = self.checksum()
        (directory / _SIDECAR_NAME).write_text(digest)
        logger.info(
            "persisted raw artifact %s/%s as_of=%s (%d parts, digest=%s)",
            state,
            source,
            as_of.isoformat() if as_of else "unknown",
            len(self.parts),
            digest[:12],
        )
        return directory

    @classmethod
    def load(cls, state: str, source: str, as_of: date | str) -> "RawArtifact":
        """Read a persisted artifact back (needed for replay-backfill)."""
        directory = cls._dir(state, source, as_of)
        if not directory.is_dir():
            raise FileNotFoundError(f"no raw artifact at {directory}")
        parts = {p.name: p.read_bytes() for p in directory.iterdir() if p.is_file() and p.name != _SIDECAR_NAME}
        return cls(parts=parts)


def _source_dir(state: str, source: str) -> Path:
    return RAW_DIR / state.lower() / source.lower()


def read_last_success_digest(state: str, source: str) -> str | None:
    """Digest of the raw artifact that most recently made it all the way
    through load() successfully. Lives one level above the as_of dirs (not a
    per-as_of sidecar) so dedup never has to reason about as_of ordering, and
    a crash between persist() and load() leaves it untouched -- the next run
    still sees the last *known-good* digest, retries parse, and fails loudly
    again instead of silently treating the crashed pull as "already handled".
    """
    sidecar = _source_dir(state, source) / _LAST_SUCCESS_NAME
    if not sidecar.exists():
        return None
    return sidecar.read_text().strip()


def write_last_success_digest(state: str, source: str, digest: str) -> None:
    """Record `digest` as the last digest to complete load() successfully.
    Call ONLY after load() returns -- see read_last_success_digest()."""
    directory = _source_dir(state, source)
    directory.mkdir(parents=True, exist_ok=True)
    (directory / _LAST_SUCCESS_NAME).write_text(digest)
