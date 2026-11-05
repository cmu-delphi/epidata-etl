"""The geomap operator must recognize the geo types the crosswalk schema carries."""

from dags.common.pipeline.operators.geomap_operator import geo_key_types, geo_value_types


def test_vha_catchment_is_a_geo_key_type():
    assert "vha_catchment" in geo_key_types
    assert "vha_catchment_name" in geo_value_types
