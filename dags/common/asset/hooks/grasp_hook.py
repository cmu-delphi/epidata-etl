"""Hook for fetching data from CDC's GRASP platform (currently used by FluSurv-NET).

GRASP ("Geospatial Research, Analysis, and Services Program") is the CDC's
internal API backing several GIS-hosted flu dashboards, of which FluSurv-NET
is one. Unlike Socrata, there's no ready-made dataset download: callers must
first fetch a metadata blob (available locations/seasons/strata) via an empty
POST, then fetch weekly rate observations per catchment via a second POST
carrying `{networkid, catchmentid, seasonid}` triples.

NOTE: CDC dropped the `/GRASP/` path segment from these GIS-hosted apps at
some point in 2025/2026 -- the same class of break already fixed for the
sibling `fluview` dashboard in delphi-epidata commit ea58dd77, which wasn't
extended to flusurv. Verified live 2026-08-24:
  POST https://gis.cdc.gov/GRASP/Flu3/PostPhase03DataTool -> 404
  POST https://gis.cdc.gov/Flu3/PostPhase03DataTool       -> 200
Do not restore the `/GRASP/` prefix here without re-verifying against the
live API first.
"""

from __future__ import annotations

import json
from typing import Any

import requests
import structlog
from airflow.sdk.bases.hook import BaseHook

from dags.common.core.constants import USER_AGENT

GRASP_BASE_URL = "https://gis.cdc.gov/Flu3/"


class GraspHook(BaseHook):
    """Minimal client for CDC's GRASP `PostPhase03DataTool` endpoint (FluSurv-NET)."""

    def __init__(self, base_url: str = GRASP_BASE_URL, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.base_url = base_url
        self.slogger = structlog.get_logger("grasp_hook")

    def _post(self, payload: dict[str, Any]) -> dict[str, Any]:
        headers = {
            "Accept-Encoding": "gzip",
            "User-Agent": USER_AGENT,
            "Content-Type": "application/json;charset=UTF-8",
        }
        r = requests.post(
            f"{self.base_url}PostPhase03DataTool",
            headers=headers,
            data=json.dumps(payload),
            timeout=30,
        )
        r.raise_for_status()
        if "application/json" not in r.headers.get("Content-Type", ""):
            raise ValueError(f"GRASP response was not JSON (content-type: {r.headers.get('Content-Type')!r})")
        return r.json()

    def get_metadata(self) -> dict[str, Any]:  # pragma: no cover
        """Fetch top-level GRASP metadata: catchments, seasons, strata labels, and last-update date."""
        return self._post({"appversion": "Public", "key": "", "injson": []})

    def get_location_data(
        self, network_id: int, catchment_id: int, season_ids: list[int]
    ) -> dict[str, Any]:  # pragma: no cover
        """Fetch weekly rate observations for one catchment across the given seasons.

        A `seasonid` that doesn't exist for this catchment is silently ignored by
        the API rather than erroring. If none of the requested seasons have data
        for this catchment, the response is `{"default_data": {"response": "No Data"}}`
        instead of the usual `{"default_data": [...]}` list.
        """
        return self._post(
            {
                "appversion": "Public",
                "key": "getdata",
                "injson": [
                    {"networkid": network_id, "catchmentid": catchment_id, "seasonid": season_id}
                    for season_id in season_ids
                ],
            }
        )
