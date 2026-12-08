"""Type stubs for the fastmarc.reader Cython extension."""

from collections.abc import Callable, Iterable, Iterator
from typing import BinaryIO, Literal, Self, SupportsIndex

import pymarc

KINDS: tuple[Literal["exact"], Literal["contains"]]

class _Reader:
    """Random-access MARC reader with optional field indexes.

    Records are located when the reader is created, so len(), reader[i],
    iteration, lookup() and search() work immediately. Indexes are optional
    and only make lookup() / search() faster; they never change results.

    Field specs are a 3-character tag, optionally followed by "$" and one
    subfield code: "001", "245$a". A bare data-field tag ("245") means the
    whole field, including indicators and subfield delimiters.
    """

    @property
    def fp(self) -> BinaryIO: ...
    def close(self) -> None:
        """Release the memory map and buffers. Safe to call more than once."""
    def __enter__(self) -> Self: ...
    def __exit__(self, *exc: object) -> None: ...

    # Record access
    def __len__(self) -> int: ...
    def __getitem__(self, idx: SupportsIndex) -> pymarc.Record:
        """The record at position idx (negative indices allowed)."""
    def get_record(self, idx: SupportsIndex) -> pymarc.Record:
        """Same as reader[idx]."""
    def __iter__(self) -> Iterator[pymarc.Record]: ...
    def get_seek_map(self) -> list[int]:
        """Byte offset of every record."""

    # Indexing
    def add_index(
        self,
        field_spec: str,
        *,
        kind: Literal["exact", "contains"],
        charset: str | None = None,
    ) -> Self:
        """Register an index on a field.

        Args:
            kind: "exact" speeds up lookup(); "contains" speeds up search().
            charset: ("contains" only) ASCII characters that get their own mask
                bit; all others share one. Up to 63. Default: a-z and 0-9.

        Raises:
            ValueError: Invalid field spec, kind or charset, or the index exists.
        """
    def build_index(self) -> Self:
        """Build registered indexes now, in one pass (otherwise done on first use)."""
    def get_index(self, field_spec: str) -> dict[str, list[int]]:
        """The 'exact' index on field_spec: value -> record indices. Do not modify it.

        Raises:
            ValueError: field_spec has no 'exact' index.
        """

    # Queries
    def lookup(self, field_spec: str, value: str) -> list[int]:
        """Indices of records where some occurrence of field_spec equals value exactly."""
    def search(
        self,
        field_spec: str,
        text: str,
        *,
        ignore_case: bool = True,
        ignore_diacritics: bool = False,
    ) -> list[int]:
        """Indices of records where some occurrence of field_spec contains text.

        Both are NFC-normalised, so Unicode composition never matters.

        Args:
            ignore_case: compare case-folded ("STRASSE" matches "Straße").
            ignore_diacritics: drop combining marks and map Ł Ø Đ Ħ to L O D H
                ("lodz" matches "Łódź").

        Raises:
            ValueError: text is empty, or empty once diacritics are removed.
        """
    def get_all_values(self, field_spec: str) -> list[list[str]]:
        """Every value of field_spec, one list per record (empty if the field is absent)."""
    def foreach(
        self,
        field_specs: Iterable[str],
        fn: Callable[[dict[str, list[str]]], object],
    ) -> None:
        """Call fn({field_spec: [values]}) once per record, in file order."""


class MARCReader(_Reader):
    """Random-access reader for binary MARC (ISO 2709)."""

    def __init__(self, fp: BinaryIO, *, force_utf8: bool = False) -> None:
        """
        Args:
            fp: File object opened in binary mode. Real files are memory-mapped;
                other file-like objects (e.g. io.BytesIO) are read into memory.
            force_utf8: Decode every record as UTF-8, ignoring leader/09.

        Raises:
            ValueError: The data is not a sequence of MARC records (bytes that
                are not whitespace padding follow the last valid record).
            TypeError: fp is opened in text mode.
        """


class MARCXMLReader(_Reader):
    """Random-access reader for well-formed UTF-8 MARCXML."""

    def __init__(self, fp: BinaryIO, *, allow_unnamespaced: bool = False) -> None:
        """Open a binary XML stream with optional support for unnamespaced exports."""
