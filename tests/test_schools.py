"""
Unit tests for src/service_layers/schools.py.

These tests run offline: they point CCD_SCHOOLS at a hand-built CSV and never
read the CCD file in data/raw/.
"""
import pandas as pd

from service_layers import schools


def test_load_candidate_schools_excludes_rikers(tmp_path, monkeypatch):
    """The Rose M. Singer Center is dropped though it passes every filter."""
    row = {column: "" for column in schools.CCD_COLUMNS}
    row.update({"SY_STATUS_TEXT": "Open", "G_9_OFFERED": "Yes",
                "LZIP": "11370"})
    source = tmp_path / "ccd.csv"
    pd.DataFrame([
        {**row, "NCESSCH": "360009806544"},
        {**row, "NCESSCH": "000000000001"},
    ]).to_csv(source, index=False)
    monkeypatch.setattr(schools, "CCD_SCHOOLS", source)

    result = schools.load_candidate_schools()

    assert list(result["NCESSCH"]) == ["000000000001"]
