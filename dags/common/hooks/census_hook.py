"""hook for census api

See https://api.census.gov/data.html for a list of all the possible surveys; at the moment we are only pulling from acs5, where you can find
- the relevant `dataset_ids` here (`selected variables` has the actual values, these are just the group prefixes): https://api.census.gov/data/2009/acs/acs5/groups.html
- the relevant `geo_level`s here: https://api.census.gov/data/2023/acs/acs5/subject/examples.html
An additional option for `dataset_ids` that is not in that list is `"NAME"`, which includes the english language name of the geography.
"""

from airflow.hooks.base import BaseHook
from census import Census


class CensusHook(BaseHook):
    """Pull data from the Census API using the census package.

    Parameters
    ----------
    conn_id: string
        The census connection ID. It should contain the census_token, acquired here: https://api.census.gov/data/key_signup.html
    Returns
    -------
    None
    """

    conn_name_attr = "census_id"
    default_conn_name = "census_default"
    conn_type = "general"
    hook_name = "CensusHook"

    def __init__(self, census_id: str = "census_api", *args, **kwargs) -> None:
        # initialize the parent hook
        super().__init__(*args, **kwargs)
        # assign class variables
        self.census_id = census_id
        # (optional) call the '.get_conn()' method upon initialization
        self.get_conn()

    def get_conn(self):
        """initiate a new connection to the census API."""
        conn_id = getattr(self, self.conn_name_attr)
        conn = self.get_connection(conn_id)
        self.census = Census(conn.get_password())
        return conn

    def get_acs5_data(
        self,
        dataset_ids: dict[str, str],
        geo_level: tuple[str, str],
        geo_limit: str = "*",
        year: tuple[int, ...] | None = None,
    ) -> list[tuple[int, list]]:
        """`get` raw acs5 data, adding in years and standardizing columns

        :param dataset_ids:  a map between the census variable names and a human readable name, e.g. `{"B01003_001E": "population"}`. Up to 50 `datset_ids` pairs are accepted.
        :param geo_level: Similarly, `geo_level` lists the census form, and then the one used in `epi_data`, e.g. `("metropolitan statistical area/micropolitan statistical area", "msa")`. Only one `geo_level` pair is accepted at a time, while

        The release dates come from here: https://www.census.gov/programs-surveys/acs/news/data-releases.html
        """
        return [
            year,
            self.census.acs5.get(
                tuple(dataset_ids.keys()),
                geo={"for": f"{geo_level[0]}:{geo_limit}"},
                year=year,
            ),
        ]
