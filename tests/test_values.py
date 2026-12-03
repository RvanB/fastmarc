"""get_all_values() and foreach()."""

import pytest

from conftest import RECORDS


def test_get_all_values_one_list_per_record(reader):
    assert reader.get_all_values("650$a") == [
        ["Music", "History"], ["Physics"], ["Music", "Theory", "Mathematics"], [],
        ["Études"], ["Coffee"], [],
    ]
    assert reader.get_all_values("001") == [[r["001"].data] for r in RECORDS]


def test_get_all_values_decodes_marc8(reader):
    assert reader.get_all_values("245$a")[5] == ["café culture"]


def test_get_all_values_missing_field(reader):
    assert reader.get_all_values("999$z") == [[]] * len(RECORDS)


def test_foreach_passes_each_requested_spec(reader):
    seen = []
    reader.foreach(["001", "035$a"], seen.append)
    assert len(seen) == len(RECORDS)
    assert seen[1] == {"001": ["rec1"], "035$a": ["(CaOOAMICUS)xyz", "(OCoLC)ocm222"]}


def test_foreach_rejects_a_bare_string(reader):
    with pytest.raises(TypeError, match="list of field specs"):
        reader.foreach("245$a", print)
