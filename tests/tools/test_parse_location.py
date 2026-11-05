"""parse_location: profile prefixes resolve, local paths pass through, unknown bare prefixes fail."""

import pytest
import typer

from tools.etlkit.s3_sync import parse_location
from tools.etlkit.profiles import Profile


@pytest.mark.parametrize(
    ("loc", "expected"),
    [
        ("prod:nhsn/", (Profile.prod, "nhsn/")),
        ("experimental:geomap/", (Profile.experimental, "geomap/")),
        ("local:", (Profile.local, "")),
        ("tests/data/full/geomap", (None, "tests/data/full/geomap")),
        ("./experimental:geomap", (None, "./experimental:geomap")),
        ("/abs/dir:with/colon", (None, "/abs/dir:with/colon")),
        ("data/a:b", (None, "data/a:b")),
    ],
)
def test_resolves(loc, expected):
    assert parse_location(loc) == expected


@pytest.mark.parametrize("loc", ["porde:nhsn/", "staging:geomap/", ":nhsn/"])
def test_unknown_profile_is_an_error(loc):
    with pytest.raises(typer.Exit):
        parse_location(loc)
