"""lookup() / search() semantics, and that indexes never change results."""

import io

import pytest

from conftest import _record
from fastmarc import MARCReader

QUERIES = [
    ("035$a", "(OCoLC)"),
    ("035$a", "ocm222"),
    ("245$a", "music"),
    ("245$a", "MUSIC"),
    ("245$a", "6789"),          # digits 6-9 used to hit an overflowing 32-bit shift
    ("245$a", "2nd ed."),       # punctuation
    ("245$a", "[microform]"),
    ("245$a", "café"),          # matches NFD UTF-8 and MARC-8 records
    ("650$a", "history"),
    ("650$a", "ÉTUDES"),        # non-ASCII case folding
    ("650$a", "theory"),
    ("001", "rec"),
    ("001", "zzz"),
]


def test_search_checks_every_occurrence_of_a_repeated_field(reader):
    # Regression: only the first 035 used to be checked.
    assert reader.search("035$a", "ocm222") == [1]
    assert reader.search("650$a", "theory") == [2]


def test_search_is_case_insensitive_substring(reader):
    assert reader.search("245$a", "MUSIC") == [0, 2]
    assert reader.search("001", "rec") == [0, 1, 2, 3, 4, 5]


def test_search_normalises_unicode_and_decodes_marc8(reader):
    assert reader.search("245$a", "café") == [4, 5]
    assert reader.search("650$a", "ÉTUDES") == [4]


def test_lookup_is_exact(reader):
    assert reader.lookup("001", "rec0") == [0, 4]
    assert reader.lookup("001", "rec") == []
    assert reader.lookup("650$a", "Music") == [0, 2]
    assert reader.lookup("650$a", "music") == []


@pytest.mark.parametrize("charset", [None, "0123456789", "aeiou", "abcdefghijklmnopqrstuvwxyz0123456789()"])
def test_contains_index_never_changes_search_results(open_reader, charset):
    plain = open_reader()
    indexed = open_reader()
    for spec in {spec for spec, _ in QUERIES}:
        indexed.add_index(spec, kind="contains", charset=charset)
    for spec, text in QUERIES:
        assert indexed.search(spec, text) == plain.search(spec, text), (spec, text)


def test_exact_index_never_changes_lookup_results(open_reader):
    plain = open_reader()
    indexed = open_reader()
    for spec in ("001", "035$a", "650$a"):
        indexed.add_index(spec, kind="exact")
    for spec, value in [("001", "rec0"), ("001", "ocm123456"), ("035$a", "(OCoLC)ocm222"),
                        ("650$a", "Music"), ("650$a", "Études"), ("001", "missing")]:
        assert indexed.lookup(spec, value) == plain.lookup(spec, value), (spec, value)


def test_exact_index_does_not_affect_search(open_reader):
    reader = open_reader().add_index("001", kind="exact")
    assert reader.search("001", "rec") == [0, 1, 2, 3, 4, 5]


def test_readers_with_different_charsets_are_independent(open_reader):
    # Regression: the charset table used to be a module global shared by all readers.
    a = open_reader().add_index("245$a", kind="contains")
    expected = a.search("245$a", "music")
    open_reader().add_index("245$a", kind="contains", charset="xyz").build_index()
    assert a.search("245$a", "music") == expected == [0, 2]


def test_indexes_can_be_added_after_building(reader):
    reader.add_index("001", kind="exact").build_index()
    reader.add_index("245$a", kind="contains")
    assert reader.search("245$a", "physics") == [1]
    assert reader.lookup("001", "rec1") == [1]


def test_get_index_returns_exact_map(reader):
    index = reader.add_index("001", kind="exact").get_index("001")
    assert index["rec0"] == [0, 4]
    assert index["ocm123456"] == [6]


def test_get_index_errors(reader):
    reader.add_index("245$a", kind="contains")
    with pytest.raises(ValueError, match="'contains' index"):
        reader.get_index("245$a")
    with pytest.raises(ValueError, match="No index"):
        reader.get_index("650$a")


@pytest.mark.parametrize("spec", ["245", "245a", "245$", "245$ab", "24$a", "001$a", " 245$a", "245$A"])
def test_invalid_field_specs_are_rejected(reader, spec):
    if spec == "245":
        reader.search(spec, "x")  # valid: whole field
        return
    with pytest.raises(ValueError, match="Invalid field spec"):
        reader.search(spec, "x")


def test_add_index_requires_kind(reader):
    with pytest.raises(TypeError):
        reader.add_index("001")
    with pytest.raises(ValueError, match="kind must be"):
        reader.add_index("001", kind="map")


def test_add_index_validation(reader):
    reader.add_index("001", kind="exact")
    with pytest.raises(ValueError, match="already exists"):
        reader.add_index("001", kind="exact")
    reader.add_index("001", kind="contains")  # both kinds on one field is fine
    with pytest.raises(ValueError, match="charset only applies"):
        reader.add_index("245$a", kind="exact", charset="abc")
    with pytest.raises(ValueError, match="ASCII"):
        reader.add_index("245$a", kind="contains", charset="é")
    with pytest.raises(ValueError, match="maximum is 63"):
        reader.add_index("245$a", kind="contains", charset="".join(chr(c) for c in range(33, 127)))


def test_query_argument_validation(reader):
    with pytest.raises(ValueError, match="must not be empty"):
        reader.search("245$a", "")
    with pytest.raises(TypeError):
        reader.lookup("001", 123)


def _reader_of(*records, **index):
    reader = MARCReader(io.BytesIO(b"".join(rec.as_marc() for rec in records)))
    for spec, kind in index.items():
        reader.add_index(spec.replace("_", "$"), kind=kind)
    return reader


UNICODE_TITLES = [
    _record("u0", ["Straße"]),        # ß: casefolds to "ss"
    _record("u1", ["Café"]),           # precomposed é
    _record("u2", ["Café"]),          # decomposed é
    _record("u3", ["ſéance"]),    # long s: casefolds to "s"
    _record("u4", ["cafe au lait"]),
]


@pytest.mark.parametrize("index", [{}, {"245_a": "contains"}], ids=["no-index", "contains-index"])
@pytest.mark.parametrize("text, expected", [
    ("STRASSE", [0]),       # ASCII query, non-ASCII data
    ("straße", [0]),
    ("cafe", [4]),          # accents matter, whatever the composition of the data
    ("CAFÉ", [1, 2]),       # case and composition don't
    ("Café", [1, 2]),
    ("SÉ", [3]),            # the raw bytes of "ſé" contain no ASCII "s"
])
def test_search_compares_normalised_casefolded_text(index, text, expected):
    # Regression: ASCII queries were matched byte-wise against non-ASCII data, and
    # contains-index masks were built from raw bytes, so results depended on both.
    assert _reader_of(*UNICODE_TITLES, **index).search("245$a", text) == expected


OPTION_TITLES = UNICODE_TITLES + [
    _record("o5", ["Łódź"]),        # Łódź: stroked Ł does not decompose
    _record("o6", ["Ørsted"]),                # Ørsted
    _record("o7", ["Music theory"]),
    _record("o8", ["MÜNCHEN"]),               # MÜNCHEN
]
OPTIONS = [
    {},
    {"ignore_case": False},
    {"ignore_diacritics": True},
    {"ignore_case": False, "ignore_diacritics": True},
]


@pytest.mark.parametrize("options", OPTIONS, ids=lambda o: ",".join(f"{k}={v}" for k, v in o.items()) or "defaults")
def test_contains_index_never_changes_results_for_any_option(options):
    plain = _reader_of(*OPTION_TITLES)
    indexed = _reader_of(*OPTION_TITLES, **{"245_a": "contains"})
    for text in ["cafe", "CAFÉ", "Café", "lodz", "LÓDŹ", "Łódź", "orsted", "Ørsted", "music",
                 "Music", "münchen", "MUNCHEN", "STRASSE", "Straße", "sé", "SEANCE", "ſ"]:
        assert indexed.search("245$a", text, **options) == plain.search("245$a", text, **options), text


@pytest.mark.parametrize("text, options, expected", [
    ("music", {}, [7]),
    ("music", {"ignore_case": False}, []),
    ("Music", {"ignore_case": False}, [7]),
    ("cafe", {}, [4]),                                   # accents count by default
    ("cafe", {"ignore_diacritics": True}, [1, 2, 4]),    # precomposed, decomposed and plain
    ("CAFE", {"ignore_diacritics": True}, [1, 2, 4]),
    ("CAFE", {"ignore_case": False, "ignore_diacritics": True}, []),
    ("Cafe", {"ignore_case": False, "ignore_diacritics": True}, [1, 2]),
    ("lodz", {"ignore_diacritics": True}, [5]),          # Ł -> L, ó -> o, ź -> z
    ("orsted", {"ignore_diacritics": True}, [6]),        # Ø -> O
    ("MUNCHEN", {"ignore_case": False, "ignore_diacritics": True}, [8]),
    ("munchen", {"ignore_case": False, "ignore_diacritics": True}, []),
    ("STRASSE", {"ignore_case": False}, []),
])
def test_search_options(text, options, expected):
    assert _reader_of(*OPTION_TITLES).search("245$a", text, **options) == expected


def test_search_options_apply_to_marc8_records(reader):
    assert reader.search("245$a", "cafe culture", ignore_diacritics=True) == [5]


def test_text_that_is_only_diacritics_is_rejected_when_ignoring_them(reader):
    with pytest.raises(ValueError, match="empty once diacritics are removed"):
        reader.search("245$a", "́", ignore_diacritics=True)


def test_search_options_are_keyword_only(reader):
    with pytest.raises(TypeError):
        reader.search("245$a", "music", False)
