"""Record access, lifecycle and input handling."""

import io

import pytest

from conftest import RECORDS
from fastmarc import MARCReader


def test_len_is_record_count(reader):
    assert len(reader) == len(RECORDS)


def test_records_are_counted_once_even_if_len_or_foreach_called_first(open_reader):
    # Regression: len()/foreach() before build_index() used to double the record table.
    reader = open_reader()
    assert len(reader) == len(RECORDS)
    reader.foreach(["001"], lambda fields: None)
    reader.add_index("001", kind="exact").build_index()
    assert len(reader) == len(RECORDS)
    assert reader.lookup("001", "rec1") == [1]


def test_getitem_returns_pymarc_records_in_file_order(reader):
    assert [reader[i]["001"].data for i in range(len(reader))] == [r["001"].data for r in RECORDS]
    assert reader[-1]["001"].data == "ocm123456"
    assert reader.get_record(2)["245"]["a"] == "Music theory: 2nd ed."


def test_getitem_out_of_range(reader):
    with pytest.raises(IndexError):
        reader[len(RECORDS)]
    with pytest.raises(IndexError):
        reader[-len(RECORDS) - 1]


def test_iteration_yields_every_record_and_can_be_nested(reader):
    ids = [rec["001"].data for rec in reader]
    assert ids == [r["001"].data for r in RECORDS]
    pairs = [(a["001"].data, b["001"].data) for a in reader for b in reader]
    assert len(pairs) == len(RECORDS) ** 2


def test_seek_map_points_at_each_record(reader, marc_bytes):
    offsets = reader.get_seek_map()
    assert offsets[0] == 0
    assert offsets == sorted(offsets)
    for i, off in enumerate(offsets):
        assert marc_bytes[off:off + 5] == RECORDS[i].as_marc()[:5]


def test_marc8_record_is_decoded(reader):
    assert reader[5]["245"]["a"] == "café culture"


def test_close_is_idempotent_and_blocks_further_use(open_reader):
    reader = open_reader()
    reader.close()
    reader.close()
    assert len(reader) == 0
    for call in (lambda: reader[0], lambda: reader.search("245$a", "x"),
                 lambda: reader.lookup("001", "x"), lambda: reader.get_all_values("001")):
        with pytest.raises(ValueError, match="closed"):
            call()


def test_context_manager_closes(marc_path):
    with open(marc_path, "rb") as f:
        with MARCReader(f) as reader:
            assert len(reader) == len(RECORDS)
        with pytest.raises(ValueError, match="closed"):
            reader[0]


def test_empty_input():
    assert len(MARCReader(io.BytesIO(b""))) == 0


def test_trailing_padding_is_ignored(marc_bytes):
    assert len(MARCReader(io.BytesIO(marc_bytes + b"\n\x1a"))) == len(RECORDS)


def test_truncated_or_garbage_data_fails_loudly(marc_bytes):
    with pytest.raises(ValueError, match="Malformed MARC data"):
        MARCReader(io.BytesIO(marc_bytes[:-10]))
    with pytest.raises(ValueError, match="Malformed MARC data"):
        MARCReader(io.BytesIO(marc_bytes + b"garbage"))


def test_text_mode_stream_is_rejected():
    with pytest.raises(TypeError, match="binary mode"):
        MARCReader(io.StringIO("00010"))


def test_text_mode_file_is_rejected(marc_path):
    # Regression: a real text-mode file has a fileno, so it used to be memory-mapped anyway.
    with open(marc_path, "r", encoding="latin-1") as f:
        with pytest.raises(TypeError, match="binary mode"):
            MARCReader(f)
