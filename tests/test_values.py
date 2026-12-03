"""get_all_values() and foreach()."""

import io

import pytest

from conftest import RECORDS, _record
from fastmarc import MARCReader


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


def test_marc8_escape_sequences_are_decoded():
    # Regression: ASCII-only MARC-8 values skipped decoding, leaving escapes in place.
    # ESC ( B (switch G0 to ASCII) is written over a same-length placeholder.
    raw = _record("m8", ["XXXabc"], marc8=True).as_marc().replace(b"XXX", b"\x1b(B")
    reader = MARCReader(io.BytesIO(raw)).add_index("245$a", kind="exact")
    assert reader.get_all_values("245$a") == [["abc"]]
    assert reader.lookup("245$a", "abc") == [0]


def test_closing_the_reader_inside_foreach_raises(reader):
    # Regression: closing from the callback freed the record table mid-loop (crash).
    with pytest.raises(ValueError, match="closed"):
        reader.foreach(["001"], lambda fields: reader.close())
