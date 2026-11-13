"""Helpers for the `delphi_derived` metadata column. See docs/DERIVED.md."""


def is_derived_geo(geo_res: str, source_geos: list[str] | set[str]) -> bool:
    """True when `geo_res` is produced by Delphi geomapping rather than read from the source."""
    return geo_res not in source_geos


def sql_bool(value: bool) -> str:
    """Render a Python bool as a SQL literal for stamping into an INSERT ... SELECT."""
    return "TRUE" if value else "FALSE"


def fill_method_for_geo(geo_res: str, source_geos: list[str] | set[str]) -> str:
    """The one fill method each geo gets: 'source' if the source reports it, else 'ave'."""
    return "ave" if is_derived_geo(geo_res, source_geos) else "source"
