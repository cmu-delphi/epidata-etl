from unittest.mock import MagicMock
import pytest
import pendulum
from dags.delphi_claims.utils.claims_utils import parse_claims_ftp_filename

@pytest.mark.parametrize(
    "filename, expected_source, expected_chunk, expected_date, expected_table_postfix",
    [
        (
            "EDI_AGG_OUTPATIENT_3_06022020_0352CDT.csv.gz",
            "outpatient_ov",
            3,
            pendulum.datetime(2020, 6, 2, 3, 52, tz="America/Chicago"),
            "outpatient_ov__2020_06_02t08_52",
        ),
        (
            "EDI_AGG_INPATIENT_20201125_1451CDT.csv.gz",
            "inpatient_adm",
            None,
            pendulum.datetime(2020, 11, 25, 14, 51, tz="America/Chicago"),
            "inpatient_adm__2020_11_25t20_51",
        ),
        (
            "EDI_AGG_OUTPATIENT_20201125_1451UTC.csv.gz",
            "outpatient_ov",
            None,
            pendulum.datetime(2020, 11, 25, 14, 51, tz="UTC"),
            "outpatient_ov__2020_11_25t14_51",
        ),
    ],
)
def test_parse_claims_ftp_filename_success(
    filename, expected_source, expected_chunk, expected_date, expected_table_postfix
):
    file_obj = MagicMock()
    file_obj.filename = filename
    
    result = parse_claims_ftp_filename(file_obj)
    
    assert result["source"] == expected_source
    assert result["chunk"] == expected_chunk
    assert result["date"] == expected_date
    assert result["table_postfix"] == expected_table_postfix

@pytest.mark.parametrize(
    "filename, expected_error_match",
    [
        ("invalid_format.csv.gz", "is a csv.gz, but doesn't contain a date"),
        ("UNKNOWN_SOURCE_123_06022020_0352UTC.csv.gz", "source is an unexpected value of unknown_source"),
    ],
)
def test_parse_claims_ftp_filename_errors(filename, expected_error_match):
    file_obj = MagicMock()
    file_obj.filename = filename
    with pytest.raises(ValueError, match=expected_error_match):
        parse_claims_ftp_filename(file_obj)

@pytest.mark.parametrize(
    "filename",
    [
        "some_other_file.txt",
        "EDI_AGG_OUTPATIENT_3_06022020_0352CDT.csv.gz.filepart",
    ],
)
def test_parse_claims_ftp_filename_ignored(filename):
    file_obj = MagicMock()
    file_obj.filename = filename
    assert parse_claims_ftp_filename(file_obj) is None
