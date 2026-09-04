import io
import zipfile

import pytest
from airflow.sdk.exceptions import AirflowFailException

from dags.delphi_fluview.utils.constants import RESP_LAB_PH_COLUMNS
from dags.delphi_fluview.utils.fluview_tasks import read_zip_sheets, reshape_sheet


def test_reshape_sheet_maps_header_and_pads_absent_columns():
    # No "A (H5)" column, and "BVic " carries a stray trailing space.
    text = (
        "Public Health Laboratories preamble\n"
        "REGION TYPE,REGION,YEAR,WEEK,TOTAL SPECIMENS,A (2009 H1N1),A (H3),"
        "A (Subtyping not Performed),B,BVic ,BYam,H3N2v\n"
        "National,National,2024,1,100,1,2,3,4,5,6,7\n"
    )
    rows = reshape_sheet(text, RESP_LAB_PH_COLUMNS)

    assert len(rows) == 1
    row = dict(zip(RESP_LAB_PH_COLUMNS, rows[0]))
    assert row["region_type"] == "National"
    assert row["total_specimens"] == "100"
    assert row["b_vic"] == "5"
    assert row["a_h5"] == ""
    assert row["season"] == ""


def test_reshape_sheet_raises_on_unknown_column():
    text = "preamble\nREGION TYPE,REGION,NOT A REAL COLUMN\nNational,National,1\n"
    with pytest.raises(AirflowFailException):
        reshape_sheet(text, RESP_LAB_PH_COLUMNS)


def test_read_zip_sheets_maps_members_by_suffix_and_ignores_unrecognized():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ILINet.csv", "ilinet content")
        zf.writestr("WHO_NREVSS_Clinical_Labs.csv", "clinical content")
        zf.writestr("readme.txt", "not a sheet")

    sheets = read_zip_sheets(buf.getvalue())

    assert sheets == {"ilinet": "ilinet content", "resp_lab_clinical": "clinical content"}
