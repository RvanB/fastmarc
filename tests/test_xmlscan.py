import io
import os
from pathlib import Path

import pymarc
import pytest

from fastmarc import MARCXMLReader
from fastmarc._xmlscan import NeedsParser, build_index, record_element

MARC_NS = pymarc.MARC_XML_NS
DEFAULT_LEADER = str(pymarc.Record().leader)


def _xml_record(element):
    namespace = element.tag.removesuffix("record")
    fields = []
    for field in element:
        if field.tag == namespace + "controlfield":
            fields.append((field.attrib["tag"], field.text or ""))
        elif field.tag == namespace + "datafield":
            subfields = tuple(
                (subfield.attrib["code"], subfield.text or "")
                for subfield in field.findall(namespace + "subfield")
            )
            indicators = field.get("ind1", " "), field.get("ind2", " ")
            fields.append((field.attrib["tag"], indicators, subfields))
    return element.findtext(namespace + "leader", DEFAULT_LEADER), fields


def _pymarc_record(record):
    return str(record.leader), [
        (field.tag, field.data) if field.control_field else (
            field.tag,
            tuple(field.indicators),
            tuple((subfield.code, subfield.value) for subfield in field.subfields),
        )
        for field in record.fields
    ]


def _assert_records_match(data, index, expected):
    offsets, contexts, _ = index
    assert len(offsets) == 2 * len(contexts)
    assert len(contexts) == len(expected)
    for position, record in enumerate(expected):
        assert _xml_record(record_element(data, index, position)) == _pymarc_record(record), (
            f"record at position {position}"
        )


def test_index_preserves_namespace_scope_and_ignores_tag_like_text():
    data = f"""<?xml version="1.0" encoding="UTF-8"?>
    <collection xmlns:m="http://www.loc.gov/MARC21/&#115;lim" xmlns:x="urn:foreign">
      <!-- <m:record><m:datafield tag="955"/></m:record> -->
      <?example <m:record> ?>
      <x:note><![CDATA[<m:record>]]></x:note>
      <x:record>
        <m:record
          type="Bibliographic" id="a>b">
          <m:controlfield tag="001">first</m:controlfield>
          <m:datafield ind2=" " tag='955' ind1=" ">
            <m:subfield code="b">café &amp; tea</m:subfield>
            <m:subfield code="b"><![CDATA[</m:record>]]></m:subfield>
          </m:datafield>
          <m:datafield tag="955"><m:subfield code="b"/></m:datafield>
        </m:record>
      </x:record>
      <branch xmlns="{MARC_NS}" xmlns:m="urn:foreign">
        <m:record/>
        <record><controlfield tag="001">second</controlfield></record>
        <m:record xmlns:m="{MARC_NS}" />
      </branch>
      <m:record><m:controlfield tag="001">last</m:controlfield></m:record>
    </collection>""".encode()
    index = build_index(data)
    expected = pymarc.parse_xml_to_array(io.BytesIO(data), strict=True)
    _assert_records_match(data, index, expected)
    offsets, _, _ = index
    assert offsets[::2].tolist() == [
        data.index(b"<m:record\n"),
        data.index(b"<record><controlfield"),
        data.index(b"<m:record xmlns:m"),
        data.index(b"<m:record><m:controlfield"),
    ]
    assert offsets[1::2].tolist() == [
        data.index(b"\n        </m:record>") + len(b"\n        </m:record>"),
        data.index(b"</record>") + len(b"</record>"),
        data.index(b" />") + len(b" />"),
        data.rindex(b"</m:record>") + len(b"</m:record>"),
    ]
    assert _xml_record(record_element(data, index, -1)) == _pymarc_record(expected[-1])


def test_single_unnamespaced_record_is_opt_in():
    data = b'\xef\xbb\xbf<record><controlfield tag="001">123</controlfield></record>'
    assert len(build_index(data)[0]) == 0
    index = build_index(data, allow_unnamespaced=True)
    assert index[0].tolist() == [3, len(data)]
    _assert_records_match(data, index, pymarc.parse_xml_to_array(io.BytesIO(data)))
    with pytest.raises(IndexError):
        record_element(data, index, 1)


@pytest.mark.parametrize(
    ("data", "message"),
    [
        (b"<!DOCTYPE collection><collection/>", "DOCTYPE"),
        ('<?xml version="1.0" encoding="UTF-16"?><collection/>'.encode("utf-16"), "UTF-8"),
        (b'<?xml version="1.0" encoding="ISO-8859-1"?><collection/>', "UTF-8"),
        (b"<collection><record/>", "Unclosed"),
    ],
)
def test_fast_path_reports_unsupported_input(data, message):
    with pytest.raises(NeedsParser, match=message):
        build_index(data)


def _corpus_files():
    directory = os.environ.get("FASTMARC_XML_CORPUS")
    if not directory:
        return [pytest.param(None, marks=pytest.mark.skip(reason="set FASTMARC_XML_CORPUS"))]
    root = Path(directory).expanduser()
    files = sorted(root.rglob("*.xml"))
    if not files:
        raise ValueError(f"FASTMARC_XML_CORPUS contains no XML files: {root}")
    return [pytest.param(path, id=str(path.relative_to(root))) for path in files]


@pytest.mark.parametrize("path", _corpus_files())
def test_corpus_matches_pymarc(path):
    expected = pymarc.parse_xml_to_array(str(path))
    with path.open("rb") as fp, MARCXMLReader(fp, allow_unnamespaced=True) as reader:
        assert len(reader) == len(expected)
        for position, (actual, record) in enumerate(zip(reader, expected, strict=True)):
            assert _pymarc_record(actual) == _pymarc_record(record), f"record at position {position}"
        assert reader.get_all_values("955$b") == [
            [value for field in record.get_fields("955") for value in field.get_subfields("b")]
            for record in expected
        ]
