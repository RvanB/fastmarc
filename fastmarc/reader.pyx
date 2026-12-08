# cython: language_level=3, boundscheck=False, wraparound=False, cdivision=True, initializedcheck=False
"""Fast, index-backed access to ISO 2709 and MARCXML files."""

import io
import mmap
import operator
import re
import unicodedata

import pymarc
from pymarc.marc8 import marc8_to_unicode
from xml.etree import ElementTree as ET

from . import _xmlscan

from libc.stdlib cimport calloc, realloc, free
from libc.stdint cimport uint8_t, uint16_t, uint32_t, uint64_t

# ============================================================================
# MARC structure constants
# ============================================================================

cdef enum:
    LEADER_LEN = 24
    DIR_ENTRY_LEN = 12
    FIELD_TERMINATOR = 0x1E
    SUBFIELD_DELIMITER = 0x1F

KINDS = ("exact", "contains")

_FIELD_SPEC_RE = re.compile(r"([0-9A-Za-z]{3})(?:\$([0-9a-z]))?")


cdef tuple _parse_spec(object field_spec):
    """Validate a field spec ("001", "245$a") and return (tag_bytes, subfield_code)."""
    if not isinstance(field_spec, str):
        raise TypeError(f"field_spec must be a str, got {type(field_spec).__name__}")
    m = _FIELD_SPEC_RE.fullmatch(field_spec)
    if m is None:
        raise ValueError(
            f"Invalid field spec {field_spec!r}: expected a 3-character tag, "
            f"optionally followed by '$' and one subfield code (e.g. '001', '245$a')"
        )
    tag, code = m.group(1), m.group(2)
    if code and tag.startswith("00"):
        raise ValueError(f"Invalid field spec {field_spec!r}: control field {tag} has no subfields")
    return tag.encode("ascii"), (ord(code) if code else 0)


# ============================================================================
# Low-level record parsing (no Python objects, no GIL)
# ============================================================================

cdef inline bint _digits(const unsigned char* p, int n) noexcept nogil:
    cdef int i
    for i in range(n):
        if p[i] < 48 or p[i] > 57:
            return 0
    return 1

cdef inline Py_ssize_t _atoi(const unsigned char* p, int n) noexcept nogil:
    """Parse n ASCII digits (caller has checked them with _digits)."""
    cdef Py_ssize_t v = 0
    cdef int i
    for i in range(n):
        v = v * 10 + (p[i] - 48)
    return v

cdef inline unsigned char _lower(unsigned char ch) noexcept nogil:
    if 65 <= ch <= 90:
        return ch + 32
    return ch

cdef inline bint _memmem(const unsigned char* hay, Py_ssize_t hlen,
                         const unsigned char* needle, Py_ssize_t nlen, bint icase) noexcept nogil:
    """Substring search. With icase, ASCII case is ignored and `needle` must be lowercase."""
    cdef Py_ssize_t i, j
    if nlen > hlen:
        return 0
    for i in range(hlen - nlen + 1):
        j = 0
        while j < nlen and (_lower(hay[i + j]) if icase else hay[i + j]) == needle[j]:
            j += 1
        if j == nlen:
            return 1
    return 0


cdef struct _OccIter:
    # Walks every occurrence of tag (or tag$code) in one record.
    const unsigned char* rec
    Py_ssize_t reclen
    Py_ssize_t base         # start of data area; 0 if the record is unusable
    Py_ssize_t d            # offset of the next directory entry
    const unsigned char* tag
    unsigned char code      # subfield code, or 0 for the whole field
    const unsigned char* field   # data field currently being scanned for subfields
    Py_ssize_t flen
    Py_ssize_t j


cdef inline void _occ_init(_OccIter* it, const unsigned char* rec, Py_ssize_t reclen,
                           const unsigned char* tag, unsigned char code) noexcept nogil:
    cdef Py_ssize_t base
    it.rec = rec
    it.reclen = reclen
    it.tag = tag
    it.code = code
    it.field = NULL
    it.flen = 0
    it.j = 0
    it.d = LEADER_LEN
    it.base = 0
    if reclen >= LEADER_LEN and _digits(rec + 12, 5):
        base = _atoi(rec + 12, 5)
        if LEADER_LEN < base <= reclen:
            it.base = base


cdef inline bint _occ_next(_OccIter* it, const unsigned char** out,
                           Py_ssize_t* out_len) noexcept nogil:
    """Advance to the next occurrence. Malformed directory entries are skipped."""
    cdef const unsigned char* e
    cdef const unsigned char* f
    cdef Py_ssize_t flen, pos, start, k
    while True:
        # 1. Continue scanning subfields of the current data field.
        if it.field != NULL:
            while it.j < it.flen:
                if it.field[it.j] == SUBFIELD_DELIMITER and it.j + 1 < it.flen:
                    if it.field[it.j + 1] == it.code:
                        start = it.j + 2
                        k = start
                        while (k < it.flen and it.field[k] != SUBFIELD_DELIMITER
                               and it.field[k] != FIELD_TERMINATOR):
                            k += 1
                        it.j = k
                        out[0] = it.field + start
                        out_len[0] = k - start
                        return 1
                    it.j += 2
                elif it.field[it.j] == FIELD_TERMINATOR:
                    break
                else:
                    it.j += 1
            it.field = NULL

        # 2. Find the next directory entry with a matching tag.
        f = NULL
        while it.d + DIR_ENTRY_LEN <= it.base and it.rec[it.d] != FIELD_TERMINATOR:
            e = it.rec + it.d
            it.d += DIR_ENTRY_LEN
            if e[0] != it.tag[0] or e[1] != it.tag[1] or e[2] != it.tag[2]:
                continue
            if not (_digits(e + 3, 4) and _digits(e + 7, 5)):
                continue
            flen = _atoi(e + 3, 4)
            pos = _atoi(e + 7, 5)
            if flen <= 0 or it.base + pos + flen > it.reclen:
                continue
            f = it.rec + it.base + pos
            break
        if f == NULL:
            return 0

        if it.code == 0:
            # Control field, or whole data field requested.
            k = 0
            while k < flen and f[k] != FIELD_TERMINATOR:
                k += 1
            out[0] = f
            out_len[0] = k
            return 1

        it.field = f
        it.flen = flen
        it.j = 2  # skip indicators


cdef list _occurrences(const unsigned char* rec, Py_ssize_t reclen,
                       const unsigned char* tag, unsigned char code):
    """All occurrences of tag/code in a record, as raw bytes."""
    cdef _OccIter it
    cdef const unsigned char* p
    cdef Py_ssize_t n
    cdef list out = []
    _occ_init(&it, rec, reclen, tag, code)
    while _occ_next(&it, &p, &n):
        out.append(<bytes> p[:n])
    return out


cdef inline bint _plain_ascii(const unsigned char* p, Py_ssize_t n) noexcept nogil:
    """True if bytes decode to the same ASCII text in UTF-8 and MARC-8.

    ESC (0x1B) is excluded because MARC-8 escape sequences are ASCII-range bytes
    that change the meaning of what follows. For plain ASCII, _fold(text) is
    simply the lowercase text, so it can be matched byte-wise.
    """
    cdef Py_ssize_t i
    for i in range(n):
        if p[i] >= 0x80 or p[i] == 0x1B:
            return 0
    return 1


cdef str _decode(bytes raw, bint utf8, bint whole_field=False):
    if utf8:
        return raw.decode("utf-8", "replace")
    if _plain_ascii(raw, len(raw)):
        return raw.decode("ascii")
    if whole_field and b"\x1f" in raw:
        # MARC-8 text decoding drops control characters. Decode each subfield
        # separately so its delimiter and code retain their structural meaning.
        prefix, *subfields = raw.split(b"\x1f")
        return _decode(prefix, False) + "".join(
            "\x1f" + sub[:1].decode("ascii", "replace") + _decode(sub[1:], False)
            for sub in subfields
        )
    return marc8_to_unicode(raw)


# Letters whose diacritic is part of the glyph, so Unicode decomposition can't remove it.
_STROKED = str.maketrans("ŁłØøĐđĦħ", "LlOoDdHh")


cdef str _fold(str s, bint ignore_case=True, bint ignore_diacritics=False):
    """The form search() compares text in: NFC, optionally case-folded and/or without diacritics."""
    s = unicodedata.normalize("NFC", s)
    if ignore_case:
        s = unicodedata.normalize("NFC", s.casefold())
    if ignore_diacritics:
        s = unicodedata.normalize("NFD", s.translate(_STROKED))
        s = unicodedata.normalize("NFC", "".join(c for c in s if not unicodedata.combining(c)))
    return s


# ============================================================================
# "contains" index: one bitmask per record, used as a prefilter
# ============================================================================

cdef class _ContainsIndex:
    """Per-record character-presence bitmask for one field spec.

    A record can only contain the query text if its mask has every bit of the
    query's mask, so most records are rejected without touching their data.
    """
    cdef uint8_t charmap[256]   # byte -> bit number
    cdef int width              # bytes per record mask: 1, 2, 4 or 8
    cdef void* masks
    cdef Py_ssize_t n

    def __cinit__(self, Py_ssize_t n, charset):
        cdef int i, bit, bits
        self.masks = NULL
        self.n = n
        if charset is None:
            # a-z (case-insensitive) -> 0..25, 0-9 -> 26..35, everything else -> 63
            for i in range(256):
                bit = _lower(i)
                if 97 <= bit <= 122:
                    self.charmap[i] = bit - 97
                elif 48 <= bit <= 57:
                    self.charmap[i] = 26 + bit - 48
                else:
                    self.charmap[i] = 63
            self.width = 8
        else:
            if not isinstance(charset, str) or not charset:
                raise ValueError("charset must be a non-empty str")
            if not charset.isascii():
                raise ValueError("charset must contain only ASCII characters")
            chars = sorted(set(charset.lower()))
            if len(chars) > 63:
                raise ValueError(f"charset has {len(chars)} distinct characters; the maximum is 63")
            bits = len(chars) + 1  # +1: shared bit for every character not in charset
            for i in range(256):
                self.charmap[i] = bits - 1
            for bit, c in enumerate(chars):
                i = ord(c)
                self.charmap[i] = bit
                if 97 <= i <= 122:
                    self.charmap[i - 32] = bit
            self.width = 1 if bits <= 8 else 2 if bits <= 16 else 4 if bits <= 32 else 8
        if n > 0:
            self.masks = calloc(<size_t> n, <size_t> self.width)
            if self.masks == NULL:
                raise MemoryError("Unable to allocate index masks")

    def __dealloc__(self):
        free(self.masks)

    cdef inline uint64_t mask_of(self, const unsigned char* p, Py_ssize_t n) noexcept nogil:
        cdef uint64_t m = 0
        cdef Py_ssize_t i
        for i in range(n):
            m |= (<uint64_t> 1) << self.charmap[p[i]]
        return m

    cdef inline void put(self, Py_ssize_t i, uint64_t m) noexcept nogil:
        if self.width == 8:
            (<uint64_t*> self.masks)[i] = m
        elif self.width == 4:
            (<uint32_t*> self.masks)[i] = <uint32_t> m
        elif self.width == 2:
            (<uint16_t*> self.masks)[i] = <uint16_t> m
        else:
            (<uint8_t*> self.masks)[i] = <uint8_t> m

    cdef inline uint64_t get(self, Py_ssize_t i) noexcept nogil:
        if self.width == 8:
            return (<uint64_t*> self.masks)[i]
        elif self.width == 4:
            return (<uint32_t*> self.masks)[i]
        elif self.width == 2:
            return (<uint16_t*> self.masks)[i]
        return (<uint8_t*> self.masks)[i]


# ============================================================================
# MARCReader
# ============================================================================

cdef object _load(object fp):
    """Memory-map fp if possible, otherwise read it fully into memory."""
    if isinstance(fp, io.TextIOBase):
        raise TypeError("fp must be a file object opened in binary mode ('rb')")
    try:
        fileno = fp.fileno()
    except (AttributeError, OSError, ValueError):
        fileno = None
    if fileno is not None:
        try:
            return mmap.mmap(fileno, 0, access=mmap.ACCESS_READ)
        except (OSError, ValueError):  # empty file, pipe, ...
            pass
    if getattr(fp, "seekable", lambda: False)():
        fp.seek(0)
    data = fp.read()
    if not isinstance(data, (bytes, bytearray)):
        raise TypeError("fp must be a file object opened in binary mode ('rb')")
    return bytes(data)


cdef inline bint _is_padding(unsigned char ch) noexcept nogil:
    # Whitespace, NUL and DOS end-of-file, commonly found after the last record.
    return ch == 0 or ch == 0x1A or ch == 9 or ch == 10 or ch == 13 or ch == 32


cdef inline void _append_hit(dict index, str value, Py_ssize_t position):
    cdef list hits = index.get(value)
    if hits is None:
        index[value] = [position]
    elif hits[len(hits) - 1] != position:
        hits.append(position)


cdef inline uint64_t _text_mask(_ContainsIndex index, str value):
    cdef bytes folded = _fold(value).encode("utf-8")
    cdef uint64_t mask = index.mask_of(folded, len(folded))
    folded = _fold(value, True, True).encode("utf-8")
    return mask | index.mask_of(folded, len(folded))


cdef class _Reader:
    cdef readonly object fp
    cdef object _buf  # mmap.mmap or bytes
    cdef Py_ssize_t _n
    cdef dict _exact
    cdef dict _contains
    cdef list _pending

    cdef void _open(self, object fp) except *:
        self.fp = fp
        self._exact = {}
        self._contains = {}
        self._pending = []
        self._buf = _load(fp)

    def close(self):
        """Release the memory map and buffers. Safe to call more than once."""
        self._release_records()
        if isinstance(self._buf, mmap.mmap):
            self._buf.close()
        self._buf = None
        self._n = 0
        self._exact = {}
        self._contains = {}
        self._pending = []

    cdef void _release_records(self) noexcept:
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    cdef inline void _check_open(self) except *:
        if self._buf is None:
            raise ValueError(f"I/O operation on closed {type(self).__name__}")

    cdef object _record(self, Py_ssize_t i):
        raise NotImplementedError

    cdef list _values(self, Py_ssize_t i, const unsigned char* tag, unsigned char code):
        raise NotImplementedError

    cdef void _build_indexes(self, list exact, list contains) except *:
        raise NotImplementedError

    cdef dict _record_values(self, Py_ssize_t i, list specs):
        return {spec: self._values(i, tag, code) for spec, tag, code in specs}

    cdef bint _folded_contains(self, Py_ssize_t i, const unsigned char* tag, unsigned char code,
                               str folded, bytes needle, bint ignore_case,
                               bint ignore_diacritics) except -1:
        return any(folded in _fold(value, ignore_case, ignore_diacritics)
                   for value in self._values(i, tag, code))

    def __len__(self):
        return self._n

    def __getitem__(self, idx):
        """Return the pymarc.Record at position idx (negative indices allowed)."""
        self._check_open()
        cdef Py_ssize_t i = operator.index(idx)
        if i < 0:
            i += self._n
        if i < 0 or i >= self._n:
            raise IndexError("record index out of range")
        return self._record(i)

    def get_record(self, idx):
        """Same as ``reader[idx]``."""
        return self[idx]

    def __iter__(self):
        """Yield every record as a pymarc.Record, in file order."""
        cdef Py_ssize_t i
        for i in range(self._n):
            yield self._record(i)

    # ---------------------------------------------------------------- indexing

    def add_index(self, field_spec, *, kind, charset=None):
        """Register an index on a field. Returns self, so calls can be chained.

        Args:
            field_spec: "001", "245$a", ...
            kind: "exact" to speed up lookup(), "contains" to speed up search().
            charset: ("contains" only) characters that get their own mask bit;
                every other character shares one bit. Fewer characters means
                less memory but a weaker prefilter. Default: a-z and 0-9.

        Indexes are built together, in one pass, by build_index() or by the
        first lookup()/search()/get_index() call.
        """
        self._check_open()
        _parse_spec(field_spec)
        if kind not in KINDS:
            raise ValueError(f"kind must be 'exact' or 'contains', got {kind!r}")
        if charset is not None:
            if kind != "contains":
                raise ValueError("charset only applies to kind='contains'")
            _ContainsIndex(0, charset)  # validate now rather than at build time
        built = self._exact if kind == "exact" else self._contains
        if field_spec in built or any(p[0] == field_spec and p[1] == kind for p in self._pending):
            raise ValueError(f"A {kind!r} index on {field_spec!r} already exists")
        self._pending.append((field_spec, kind, charset))
        return self

    def build_index(self):
        """Build every registered index now (otherwise done on first use). Returns self."""
        self._check_open()
        self._ensure_built()
        return self

    cdef void _ensure_built(self) except *:
        cdef list exact = []      # (spec, tag, code, dict)
        cdef list contains = []   # (spec, tag, code, _ContainsIndex)
        if not self._pending:
            return
        for spec, kind, charset in self._pending:
            tag, code = _parse_spec(spec)
            if kind == "exact":
                exact.append((spec, tag, code, {}))
            else:
                contains.append((spec, tag, code, _ContainsIndex(self._n, charset)))

        self._build_indexes(exact, contains)

        for spec, tag, code, d in exact:
            self._exact[spec] = d
        for spec, tag, code, cidx in contains:
            self._contains[spec] = cidx
        self._pending = []

    def get_index(self, field_spec):
        """Return the 'exact' index for field_spec: {value: [record indices]}.

        The dict is the reader's own index; do not modify it.
        """
        self._check_open()
        _parse_spec(field_spec)
        self._ensure_built()
        if field_spec in self._exact:
            return self._exact[field_spec]
        if field_spec in self._contains:
            raise ValueError(
                f"{field_spec!r} has a 'contains' index; only 'exact' indexes can be "
                f"returned. Add one with add_index({field_spec!r}, kind='exact')"
            )
        raise ValueError(f"No index on {field_spec!r}. Add one with add_index({field_spec!r}, kind='exact')")

    # ------------------------------------------------------------------ queries

    def lookup(self, field_spec, value):
        """Indices of records where some occurrence of field_spec equals value exactly.

        Uses an 'exact' index on field_spec if there is one, otherwise scans every record.
        """
        self._check_open()
        tag, code = _parse_spec(field_spec)
        if not isinstance(value, str):
            raise TypeError(f"value must be a str, got {type(value).__name__}")
        self._ensure_built()
        index = self._exact.get(field_spec)
        if index is not None:
            return list(index.get(value, ()))
        cdef Py_ssize_t i
        return [i for i in range(self._n) if value in self._values(i, tag, code)]

    def search(self, field_spec, text, *, bint ignore_case=True, bint ignore_diacritics=False):
        """Indices of records where some occurrence of field_spec contains text.

        Both sides are compared NFC-normalised, so Unicode composition never matters.
        ignore_case: compare case-folded ("STRASSE" matches "Straße").
        ignore_diacritics: drop accents and other combining marks, and map
            Ł Ø Đ Ħ (and lowercase) to L O D H ("lodz" matches "Łódź").

        Uses a 'contains' index on field_spec as a prefilter if there is one,
        otherwise checks every record. Results are the same either way.
        """
        self._check_open()
        tag, code = _parse_spec(field_spec)
        if not isinstance(text, str):
            raise TypeError(f"text must be a str, got {type(text).__name__}")
        if not text:
            raise ValueError("search text must not be empty")
        self._ensure_built()

        cdef const unsigned char* tag_p = <bytes> tag
        cdef unsigned char code_c = code
        cdef _ContainsIndex cidx = self._contains.get(field_spec)
        cdef str folded = _fold(text, ignore_case, ignore_diacritics)
        cdef bytes needle = folded.encode("ascii") if folded.isascii() else None
        cdef bytes mask_chars
        cdef uint64_t qmask = 0
        cdef Py_ssize_t i
        cdef list out = []
        if not folded:
            raise ValueError("search text is empty once diacritics are removed")

        if cidx is not None:
            # Record masks hold the ASCII characters of every field value, folded with
            # and without diacritics, ignoring case. Whatever the options, each ASCII
            # character of a folded match is among them; non-ASCII ones may not be.
            mask_chars = "".join(c for c in folded if c.isascii()).encode("ascii")
            qmask = cidx.mask_of(mask_chars, len(mask_chars))

        for i in range(self._n):
            if cidx is not None and (cidx.get(i) & qmask) != qmask:
                continue
            if self._folded_contains(i, tag_p, code_c, folded, needle, ignore_case, ignore_diacritics):
                out.append(i)
        return out

    def get_all_values(self, field_spec):
        """Every value of field_spec, as one list per record (empty if absent)."""
        self._check_open()
        tag, code = _parse_spec(field_spec)
        cdef Py_ssize_t i
        return [self._values(i, tag, code) for i in range(self._n)]

    def foreach(self, field_specs, fn):
        """Call fn({field_spec: [values]}) once per record, in file order.

        Uses less memory than get_all_values() because nothing is accumulated.
        """
        self._check_open()
        if isinstance(field_specs, str):
            raise TypeError("field_specs must be a list of field specs, e.g. ['245$a'], not a str")
        specs = [(spec,) + _parse_spec(spec) for spec in field_specs]
        cdef Py_ssize_t i
        for i in range(self._n):
            fn(self._record_values(i, specs))


cdef class MARCReader(_Reader):
    """Random-access reader for a binary MARC (ISO 2709) file."""

    cdef const unsigned char[:] _view
    cdef Py_ssize_t* _offsets
    cdef int* _lengths
    cdef Py_ssize_t _cap
    cdef bint _force_utf8

    def __init__(self, fp, *, bint force_utf8=False):
        """Open a binary stream. force_utf8 overrides leader position 09."""
        self._open(fp)
        try:
            self._force_utf8 = force_utf8
            self._view = self._buf
            self._scan()
        except BaseException:
            self.close()
            raise

    cdef void _release_records(self) noexcept:
        self._view = None
        free(self._offsets)
        free(self._lengths)
        self._offsets = NULL
        self._lengths = NULL
        self._cap = 0

    def __dealloc__(self):
        free(self._offsets)
        free(self._lengths)

    # ------------------------------------------------------------- record table

    cdef void _append(self, Py_ssize_t pos, int length) except *:
        cdef Py_ssize_t new_cap
        cdef void* p
        if self._n >= self._cap:
            new_cap = self._cap * 2 if self._cap else 4096
            p = realloc(self._offsets, <size_t> new_cap * sizeof(Py_ssize_t))
            if p == NULL:
                raise MemoryError("Unable to allocate record offsets")
            self._offsets = <Py_ssize_t*> p
            p = realloc(self._lengths, <size_t> new_cap * sizeof(int))
            if p == NULL:
                raise MemoryError("Unable to allocate record lengths")
            self._lengths = <int*> p
            self._cap = new_cap
        self._offsets[self._n] = pos
        self._lengths[self._n] = length
        self._n += 1

    cdef void _scan(self) except *:
        """Record the offset and length of every record (reads 5 bytes per record)."""
        cdef const unsigned char[:] v = self._view
        cdef Py_ssize_t size = v.shape[0]
        cdef Py_ssize_t i = 0, j, length
        while i + 5 <= size and _digits(&v[i], 5):
            length = _atoi(&v[i], 5)
            if length < LEADER_LEN or i + length > size:
                break
            self._append(i, <int> length)
            i += length
        for j in range(i, size):
            if not _is_padding(v[j]):
                raise ValueError(
                    f"Malformed MARC data at byte {i} (after record {self._n}): "
                    f"expected a 5-digit record length"
                )

    cdef inline const unsigned char* _rec(self, Py_ssize_t i) noexcept nogil:
        return &self._view[self._offsets[i]]

    cdef inline bint _is_utf8(self, Py_ssize_t i) noexcept nogil:
        return self._force_utf8 or (self._lengths[i] > 9 and self._view[self._offsets[i] + 9] == 97)

    cdef object _record(self, Py_ssize_t i):
        self._check_open()
        cdef Py_ssize_t p = self._offsets[i]
        return pymarc.Record(data=self._buf[p:p + self._lengths[i]], force_utf8=self._force_utf8)

    cdef list _values(self, Py_ssize_t i, const unsigned char* tag, unsigned char code):
        self._check_open()  # a foreach() callback may have closed the reader
        cdef bint utf8 = self._is_utf8(i)
        return [_decode(raw, utf8, code == 0)
                for raw in _occurrences(self._rec(i), self._lengths[i], tag, code)]

    cdef uint64_t _folded_mask(self, Py_ssize_t i, const unsigned char* tag, unsigned char code,
                               _ContainsIndex cidx) except? 0:
        """Mask of the characters of every occurrence, folded with and without diacritics.

        Covering both forms keeps one index valid for every search() option.
        """
        cdef _OccIter it
        cdef const unsigned char* p
        cdef Py_ssize_t n
        cdef uint64_t m = 0
        cdef str value
        _occ_init(&it, self._rec(i), self._lengths[i], tag, code)
        while _occ_next(&it, &p, &n):
            if _plain_ascii(p, n):
                m |= cidx.mask_of(p, n)  # the charmap already ignores ASCII case
            else:
                value = _decode(<bytes> p[:n], self._is_utf8(i), code == 0)
                m |= _text_mask(cidx, value)
        return m

    cdef bint _folded_contains(self, Py_ssize_t i, const unsigned char* tag, unsigned char code,
                               str folded, bytes needle, bint ignore_case,
                               bint ignore_diacritics) except -1:
        """True if _fold() of some occurrence, with the given options, contains `folded`.

        `needle` is `folded` as ASCII bytes, or None if `folded` is not ASCII.
        """
        cdef _OccIter it
        cdef const unsigned char* p
        cdef Py_ssize_t n
        _occ_init(&it, self._rec(i), self._lengths[i], tag, code)
        while _occ_next(&it, &p, &n):
            if _plain_ascii(p, n):
                # Folding plain ASCII at most lowercases it, and it can never contain
                # a non-ASCII query.
                if needle is not None and _memmem(p, n, needle, len(needle), ignore_case):
                    return 1
            elif folded in _fold(_decode(<bytes> p[:n], self._is_utf8(i), code == 0),
                                 ignore_case, ignore_diacritics):
                return 1
        return 0

    # ----------------------------------------------------------- record access

    def get_seek_map(self):
        """Return the byte offset of every record."""
        return [self._offsets[i] for i in range(self._n)]

    cdef void _build_indexes(self, list exact, list contains) except *:
        cdef Py_ssize_t i
        cdef const unsigned char* rec
        cdef _ContainsIndex cidx
        cdef bytes tag
        cdef dict d
        cdef bint utf8

        for i in range(self._n):
            rec = self._rec(i)
            for spec, tag, code, cidx in contains:
                cidx.put(i, self._folded_mask(i, tag, code, cidx))
            if exact:
                utf8 = self._is_utf8(i)
                for spec, tag, code, d in exact:
                    for raw in _occurrences(rec, self._lengths[i], tag, code):
                        _append_hit(d, _decode(raw, utf8, code == 0), i)


# ============================================================================
# MARCXMLReader
# ============================================================================

cdef inline str _xml_namespace(object element, Py_ssize_t local_length):
    cdef str name = element.tag
    return name[:len(name) - local_length]


cdef void _append_xml_subfields(list values, object field, str subfield, str code) except *:
    if code is None:
        indicators = field.get("ind1", " ") + field.get("ind2", " ")
        values.append(indicators + "".join(
            "\x1f" + sub.attrib["code"] + (sub.text or "") for sub in field.iterfind(subfield)
        ))
    else:
        values.extend(sub.text or "" for sub in field.iterfind(subfield) if sub.get("code") == code)


cdef list _xml_values(object element, str tag, str code):
    """Extract values directly from an XML element without building pymarc objects."""
    cdef str namespace = _xml_namespace(element, 6)
    cdef str control = namespace + "controlfield"
    cdef str data = namespace + "datafield"
    cdef str subfield = namespace + "subfield"
    cdef list values = []
    for field in element:
        if field.get("tag") != tag:
            continue
        if field.tag == control:
            if code is None:
                values.append(field.text or "")
        elif field.tag == data:
            _append_xml_subfields(values, field, subfield, code)
    return values


cdef class MARCXMLReader(_Reader):
    """Random-access reader for well-formed UTF-8 MARCXML."""

    cdef tuple _xml_index  # paired byte offsets, namespace wrappers, field layout flags

    def __init__(self, fp, *, bint allow_unnamespaced=False):
        """Open a binary XML stream. Opt in to exports without a namespace."""
        self._open(fp)
        try:
            if len(self._buf):
                self._xml_index = _xmlscan.build_index(
                    self._buf, allow_unnamespaced=allow_unnamespaced
                )
                self._n = len(self._xml_index[1])
        except BaseException:
            self.close()
            raise

    cdef void _release_records(self) noexcept:
        self._xml_index = None

    cdef object _element(self, Py_ssize_t i):
        self._check_open()
        try:
            return _xmlscan.record_element(self._buf, self._xml_index, i)
        except ET.ParseError as error:
            raise ValueError(f"Malformed MARCXML record at position {i}: {error}") from error

    cdef object _record(self, Py_ssize_t i):
        element = self._element(i)
        cdef str namespace = _xml_namespace(element, 6)
        cdef str leader = namespace + "leader"
        cdef str control = namespace + "controlfield"
        cdef str data = namespace + "datafield"
        cdef str subfield = namespace + "subfield"
        record = pymarc.Record()
        for field in element:
            if field.tag == leader:
                record.leader = pymarc.Leader(field.text or "")
            elif field.tag == control:
                record.add_field(pymarc.Field(tag=field.attrib["tag"], data=field.text or ""))
            elif field.tag == data:
                record.add_field(pymarc.Field(
                    tag=field.attrib["tag"],
                    indicators=pymarc.Indicators(field.get("ind1", " "), field.get("ind2", " ")),
                    subfields=[pymarc.Subfield(sub.attrib["code"], sub.text or "")
                               for sub in field.iterfind(subfield)],
                ))
        return record

    def get_seek_map(self):
        """Return the byte offset of every record in the source XML."""
        if self._xml_index is None:
            return []
        return self._xml_index[0][::2].tolist()

    cdef list _field_values(self, Py_ssize_t i, object element, bytes tag, str code):
        if element is not None:
            return _xml_values(element, tag.decode("ascii"), code)

        # The offset scanner has verified that the direct fields in this
        # record can be found by their literal tags, with stable namespaces.
        cdef bint control = tag.startswith(b"00")
        cdef bytes token = (b'<controlfield tag="' if control else b'<datafield tag="') + tag + b'"'
        cdef bytes end_tag = b"</controlfield>" if control else b"</datafield>"
        cdef object offsets = self._xml_index[0]
        cdef Py_ssize_t start = offsets[2 * i], stop = offsets[2 * i + 1], end
        cdef bytes context = self._xml_index[1][i]
        cdef list values = []
        while (start := self._buf.find(token, start, stop)) >= 0:
            end = self._buf.find(end_tag, start, stop)
            if end < 0:
                return _xml_values(self._element(i), tag.decode("ascii"), code)
            end += len(end_tag)
            try:
                field = ET.fromstring(context + self._buf[start:end] + b"</context>")[0]
            except ET.ParseError as error:
                raise ValueError(f"Malformed MARCXML field at record position {i}: {error}") from error
            if control:
                values.append(field.text or "")
            else:
                _append_xml_subfields(values, field, _xml_namespace(field, 9) + "subfield", code)
            start = end
        return values

    cdef list _values(self, Py_ssize_t i, const unsigned char* tag, unsigned char code):
        self._check_open()
        cdef bytes tag_bytes = tag[:3]
        cdef str subfield = chr(code) if code else None
        if self._xml_index[2][i]:
            return self._field_values(i, None, tag_bytes, subfield)
        cdef object offsets = self._xml_index[0]
        cdef Py_ssize_t start = offsets[2 * i], stop = offsets[2 * i + 1]
        # An ASCII tag attribute must appear literally or contain a numeric
        # character reference. A byte check can skip records with neither.
        if (self._buf.find(b'"' + tag_bytes + b'"', start, stop) < 0
                and self._buf.find(b"'" + tag_bytes + b"'", start, stop) < 0
                and self._buf.find(b"&#", start, stop) < 0):
            return []
        return self._field_values(i, self._element(i), tag_bytes, subfield)

    cdef dict _record_values(self, Py_ssize_t i, list specs):
        self._check_open()
        if not specs:
            return {}
        element = None if self._xml_index[2][i] else self._element(i)
        return {spec: self._field_values(i, element, tag, chr(code) if code else None)
                for spec, tag, code in specs}

    cdef void _build_indexes(self, list exact, list contains) except *:
        cdef Py_ssize_t i
        cdef uint64_t mask
        cdef _ContainsIndex index
        cdef dict hits
        exact_specs = [(tag, chr(code) if code else None, hits)
                       for _, tag, code, hits in exact]
        contains_specs = [(tag, chr(code) if code else None, index)
                          for _, tag, code, index in contains]
        for i in range(self._n):
            self._check_open()
            element = None if self._xml_index[2][i] else self._element(i)
            for tag, code, hits in exact_specs:
                for value in self._field_values(i, element, tag, code):
                    _append_hit(hits, value, i)
            for tag, code, index in contains_specs:
                mask = 0
                for value in self._field_values(i, element, tag, code):
                    mask |= _text_mask(index, value)
                index.put(i, mask)
