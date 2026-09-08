"""The geomap operator must recognize the geo types the crosswalk schema carries."""

from dags.common.pipeline.operators.geomap_operator import geo_key_types, geo_value_types


def test_va_facility_is_a_geo_key_type():
    assert "va_facility" in geo_key_types
    assert "va_facility_name" in geo_value_types
