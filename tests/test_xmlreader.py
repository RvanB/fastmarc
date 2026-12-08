import io

import pymarc
import pytest

from fastmarc import MARCReader, MARCXMLReader
from fastmarc._xmlscan import build_index


@pytest.fixture(params=["file", "bytesio"])
def xml_reader(request, tmp_path, marc_bytes):
    output = io.BytesIO()
    writer = pymarc.XMLWriter(output)
    with MARCReader(io.BytesIO(marc_bytes)) as binary:
        for record in binary:
            writer.write(record)
    writer.close(close_fh=False)
    data = output.getvalue()
    if request.param == "file":
        path = tmp_path / "records.xml"
        path.write_bytes(data)
        fp = path.open("rb")
    else:
        fp = io.BytesIO(data)
    with fp, MARCXMLReader(fp) as reader:
        yield reader, data


def test_xml_record_access_and_offsets(xml_reader, marc_bytes):
    reader, data = xml_reader
    with MARCReader(io.BytesIO(marc_bytes)) as binary:
        assert len(reader) == len(binary)
        assert [rec.as_dict() for rec in reader] == [rec.as_dict() for rec in binary]
        assert reader[-1].as_dict() == binary[-1].as_dict()
        assert reader.get_record(1).as_dict() == binary.get_record(1).as_dict()
    with pytest.raises(IndexError):
        reader[len(reader)]
    assert reader.get_seek_map() == [i for i in range(len(data)) if data.startswith(b"<record>", i)]
    first = iter(reader)
    second = iter(reader)
    assert next(first)["001"].data == next(second)["001"].data


def test_xml_and_binary_queries_match_before_and_after_indexing(xml_reader, marc_bytes):
    reader, _ = xml_reader
    specs = ["001", "245", "245$a", "035$a", "650$a", "999$z"]
    with MARCReader(io.BytesIO(marc_bytes)) as binary:
        for spec in specs:
            assert reader.get_all_values(spec) == binary.get_all_values(spec)
        whole_title = "10\x1facafé culture"
        for source in (reader, binary):
            source.add_index("001", kind="exact")
            assert source.lookup("001", "rec0") == [0, 4]  # lazy build
            assert source.get_index("001")["rec0"] == [0, 4]
            assert source.lookup("245", whole_title) == [5]
            assert source.search("245", "\x1facafé culture") == [5]
        for indexed in (False, True):
            if indexed:
                for source in (reader, binary):
                    assert source.add_index("245$a", kind="contains", charset="cafoe") is source
                    assert source.add_index("245$a", kind="exact").build_index() is source
                    source.add_index("245", kind="contains").add_index("245", kind="exact")
                    assert source.lookup("245", whole_title) == [5]
                    assert source.search("245", "\x1facafé culture") == [5]
                assert reader.get_index("245$a") == binary.get_index("245$a")
            assert reader.lookup("245$a", "café culture") == binary.lookup("245$a", "café culture") == [5]
            assert reader.search("035$a", "(OCoLC)") == binary.search("035$a", "(OCoLC)")
            for options in ({}, {"ignore_case": False}, {"ignore_diacritics": True},
                            {"ignore_case": False, "ignore_diacritics": True}):
                for text in ("CAFÉ", "cafe", "history", "Z"):
                    assert reader.search("245$a", text, **options) == binary.search("245$a", text, **options)
        actual, expected = [], []
        reader.foreach(iter(specs), actual.append)
        binary.foreach(specs, expected.append)
        assert actual == expected


def test_xml_field_fast_path_preserves_repeated_and_escaped_values():
    data = f"""<m:record xmlns:m="{pymarc.MARC_XML_NS}">
    <m:datafield tag="&#57;55" ind1=" " ind2="0">
      <m:subfield code="b">café</m:subfield><m:subfield code="b">café</m:subfield>
    </m:datafield>
    <m:datafield tag='&#57;55'><m:subfield code="b"/></m:datafield>
    </m:record>""".encode()
    with MARCXMLReader(io.BytesIO(data)) as reader:
        assert reader.get_all_values("955$b") == [["café", "café", ""]]
        assert reader.get_all_values("955") == [[" 0\x1fbcafé\x1fbcafé", "  \x1fb"]]
        reader.add_index("955$b", kind="exact").add_index("955$b", kind="contains")
        assert reader.lookup("955$b", "café") == [0]
        assert reader.search("955$b", "cafe", ignore_diacritics=True) == [0]


def test_xml_field_fragments_and_full_record_parsing_agree():
    data = f"""<collection xmlns="{pymarc.MARC_XML_NS}" xmlns:x="urn:extension">
      <record>
        <controlfield tag="001">same</controlfield>
        <datafield tag="955" ind1="1" x:flag="example">
          <subfield code="b">café &amp; tea</subfield><subfield code="b"/>
        </datafield>
        <datafield tag="955"><subfield code="b">second</subfield></datafield>
      </record>
      <record>
        <controlfield tag='001'>same</controlfield>
        <datafield ind1="1" tag="&#57;55">
          <subfield code="b">café &amp; tea</subfield><subfield code="b"/>
        </datafield>
        <ignored xmlns="urn:extension">
          <datafield tag="955"><subfield code="b">foreign</subfield></datafield>
        </ignored>
        <!-- <datafield tag="955"><subfield code="b">fake</subfield></datafield> -->
        <datafield tag="955"><subfield code="b">second</subfield></datafield >
      </record>
    </collection>""".encode()
    assert list(build_index(data)[2]) == [1, 0]
    expected = ["café & tea", "", "second"]
    with MARCXMLReader(io.BytesIO(data)) as reader:
        assert reader.get_all_values("955$b") == [expected, expected]
        assert reader.get_all_values("955") == [["1 \x1fbcafé & tea\x1fb", "  \x1fbsecond"]] * 2
        rows = []
        reader.foreach(["001", "955$b"], rows.append)
        assert rows == [{"001": ["same"], "955$b": expected}] * 2
        reader.add_index("955$b", kind="exact").add_index("955$b", kind="contains")
        assert reader.lookup("955$b", "second") == [0, 1]
        assert reader.search("955$b", "CAFE", ignore_diacritics=True) == [0, 1]


def test_xml_legacy_namespace_option_and_empty_input():
    fp = io.BytesIO(b'<record><controlfield tag="001">123</controlfield></record>')
    with MARCXMLReader(fp) as reader:
        assert len(reader) == 0
    with MARCXMLReader(fp, allow_unnamespaced=True) as reader:
        assert reader[0]["001"].data == "123"
    with MARCXMLReader(io.BytesIO()) as reader:
        assert len(reader) == 0
        assert reader.get_seek_map() == []
        assert reader.lookup("001", "123") == []


def test_xml_lifecycle_and_argument_validation(xml_reader):
    reader, _ = xml_reader
    with pytest.raises(ValueError, match="Invalid field spec"):
        reader.get_all_values("001$a")
    with pytest.raises(ValueError, match="charset"):
        reader.add_index("001", kind="exact", charset="12")
    with pytest.raises(ValueError, match="must not be empty"):
        reader.search("001", "")
    with pytest.raises(ValueError, match="once diacritics are removed"):
        reader.search("001", "\u0301", ignore_diacritics=True)
    with pytest.raises(TypeError, match="field_specs"):
        reader.foreach("001", lambda fields: None)
    with pytest.raises(ValueError, match="closed"):
        reader.foreach(["001"], lambda fields: reader.close())
    reader.close()
    assert len(reader) == 0
    assert reader.get_seek_map() == []
    assert not reader.fp.closed


@pytest.mark.parametrize("data", [b"garbage", b"<collection/><collection/>", b"<collection>"])
def test_xml_rejects_invalid_document_boundaries(data):
    with pytest.raises(ValueError):
        MARCXMLReader(io.BytesIO(data))


def test_xml_requires_a_binary_stream():
    with pytest.raises(TypeError, match="binary mode"):
        MARCXMLReader(io.StringIO("<collection/>"))
