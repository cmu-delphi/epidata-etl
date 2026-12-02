from fiftystate.common.paths import parquet_path


def test_parquet_path_with_as_of():
    path = parquet_path("CA", "flu", as_of="2024-01-15")
    assert path.name == "data_2024-01-15.parquet"
    assert "ca" in str(path).lower()
    assert "flu" in str(path).lower()
