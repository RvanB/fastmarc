"""Shared fixtures: a small generated MARC file, so tests need no external data."""

import io
import os
from pathlib import Path

import pymarc
import pytest
from pymarc import Field, Indicators, Subfield

from fastmarc import MARCReader


def _record(control, titles=(), oclc=(), subjects=(), marc8=False):
    rec = pymarc.Record(force_utf8=not marc8, to_unicode=not marc8)
    if marc8:
        rec.leader = rec.leader[:9] + " " + rec.leader[10:]
    rec.add_field(Field(tag="001", data=control))
    for value in oclc:
        rec.add_field(Field(tag="035", indicators=Indicators(" ", " "), subfields=[Subfield("a", value)]))
    for title in titles:
        rec.add_field(Field(tag="245", indicators=Indicators("1", "0"), subfields=[Subfield("a", title)]))
    for subject in subjects:
        rec.add_field(Field(tag="650", indicators=Indicators(" ", "0"), subfields=[Subfield("a", subject)]))
    return rec


# Index -> notable property, referenced by the tests.
RECORDS = [
    _record("rec0", ["History of music"], ["(OCoLC)ocm111"], ["Music", "History"]),
    # OCLC number only in the *second* 035: regression for first-occurrence-only search.
    _record("rec1", ["Physics 6789"], ["(CaOOAMICUS)xyz", "(OCoLC)ocm222"], ["Physics"]),
    _record("rec2", ["Music theory: 2nd ed."], [], ["Music", "Theory", "Mathematics"]),
    _record("rec3", []),  # no 245, no 650
    # Same 001 as rec0 (duplicate), and an NFD "é" (e + combining acute), as MARC21 UTF-8 data often has.
    _record("rec0", ["Café society"], ["(OCoLC)ocm333"], ["Études"]),
    # MARC-8 encoded record (leader/09 blank); "\x00" is swapped for 0xE2, the MARC-8
    # combining acute, after serialising (see marc_bytes), since pymarc writes UTF-8.
    _record("rec5", ["caf\x00e culture"], [], ["Coffee"], marc8=True),
    _record("ocm123456", ["Numbers 1968-1999 [microform]"], ["(OCoLC)123456"], []),
]


@pytest.fixture(scope="session")
def marc_bytes():
    return b"".join(rec.as_marc() for rec in RECORDS).replace(b"caf\x00e", b"caf\xe2e")


@pytest.fixture(scope="session")
def marc_path(tmp_path_factory, marc_bytes):
    path = tmp_path_factory.mktemp("marc") / "records.mrc"
    path.write_bytes(marc_bytes)
    return path


@pytest.fixture(params=["file", "bytesio"])
def open_reader(request, marc_path, marc_bytes):
    """Factory: open a fresh reader over the sample data from a real file (mmap) or BytesIO."""
    readers, files = [], []

    def make(**kwargs):
        if request.param == "file":
            fp = open(marc_path, "rb")
            files.append(fp)
        else:
            fp = io.BytesIO(marc_bytes)
        reader = MARCReader(fp, **kwargs)
        readers.append(reader)
        return reader

    yield make
    for reader in readers:
        reader.close()
    for fp in files:
        fp.close()


@pytest.fixture
def reader(open_reader):
    return open_reader()


@pytest.fixture(scope="session")
def large_marc_file():
    """Optional real-world file for the smoke test (FASTMARC_LARGE_FILE or the repo-root .mrc)."""
    path = Path(os.environ.get("FASTMARC_LARGE_FILE",
                               Path(__file__).parent.parent / "CUY.UCB_serials_test_combined.mrc"))
    if not path.exists():
        pytest.skip(f"large MARC file not found: {path}")
    return path
