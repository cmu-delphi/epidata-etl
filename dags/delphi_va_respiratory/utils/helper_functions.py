"""helper function for va_respiratory dags"""

import re
from typing import List

from airflow.exceptions import AirflowFailException
from airflow.providers.http.hooks.http import HttpHook

from dags.common.core.constants import USER_AGENT
from dags.delphi_va_respiratory.utils.constants import HTTP_CONN_ID


def scrape_csv_filename(raw_file_suffix, log) -> List[str]:
    """
    Scrape CSV file paths from the VA Seasonal Disease Review webpage.

    Args:
        raw_file_suffix (str): Filename suffix (excluding `.csv`) to match against page content.
        log: Structured logger with an `info()` method.

    Returns:
        List[str]: Matched CSV file paths found on the page.

    Raises:
        requests.HTTPError: If the HTTP request fails.
        AirflowFailException: If no matching filenames are found.
    """
    log.info("Fetching VA website to check for updates")
    http_hook = HttpHook(http_conn_id=HTTP_CONN_ID)
    response = http_hook.run("/Healthcare/SeasonalDiseaseReview", headers={"User-Agent": USER_AGENT})
    response.raise_for_status()

    pattern = r'filePath=([^"\'&\s]+' + raw_file_suffix + r"\.csv)"
    matches = re.findall(pattern, response.text)
    if not matches:
        raise AirflowFailException("Could not find expected filename pattern on VA website — filename may have changed")

    log.info("Found filename matches on VA website", matches=matches)
    return matches
