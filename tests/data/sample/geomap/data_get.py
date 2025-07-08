# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "epidatpy",
#     "polars",
#     "pyarrow",
# ]
#
# [tool.uv.sources]
# epidatpy = { git = "https://github.com/cmu-delphi/epidatpy" }
# ///

"""Generate sample covidcast data for testing."""

from pathlib import Path

import polars as pl
from epidatpy import EpiDataContext, EpiRange

test_file_path = Path(__file__).parent

epidata = EpiDataContext(use_cache=True, cache_max_age_days=7)
df = epidata.pub_covidcast("fb-survey", "smoothed_cli", "county", "day", "06031,17031", EpiRange(20210101, 20210601)).df()
(
    pl.from_pandas(df)
    .cast({"time_value": pl.Date()})
    .select(["signal", "geo_value", "time_value", "value"])
    .write_csv(test_file_path / "covidcast_data.csv")
)
