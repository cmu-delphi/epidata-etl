"""Training exclusions shared by more than one nowcast pipeline.

An exclusion is part of the artifact ID (see ``registry_params``), so a change to
one of these rules gives every config that uses it a new artifact.
Text must be ASCII (see ``nowcast/AGENTS.md``).
"""

GOVERNMENT_SHUTDOWN_2025: dict = {
    "reason": "Government shutdown: CDC stopped publishing data",
    "start": "2025-09-27",
    "end": "2025-11-13",
    "geo_type": None,
    "geo_values": None,
}
