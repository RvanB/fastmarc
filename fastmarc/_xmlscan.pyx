# cython: language_level=3, boundscheck=False, wraparound=False
"""Byte ranges and inherited namespaces for well-formed MARCXML."""

import re
from array import array
from xml.etree import ElementTree as ET
from xml.sax.saxutils import quoteattr

from libc.string cimport memchr, memcmp

MARC_NS = "http://www.loc.gov/MARC21/slim"
DECLARATION_ENCODING = re.compile(rb"""\bencoding\s*=\s*(['"])([^'"]+)\1""")

class NeedsParser(ValueError):
    """Input outside the well-formed UTF-8 fast path."""

cdef inline bint space(unsigned char ch) noexcept:
    return ch == 32 or ch == 9 or ch == 10 or ch == 13

cdef inline bint name_ends(unsigned char ch) noexcept:
    return space(ch) or ch == 47 or ch == 62

cdef inline bint tag_character(unsigned char ch) noexcept:
    return 48 <= ch <= 57 or 65 <= ch <= 90 or 97 <= ch <= 122

cdef inline bint literal_field_tag(
    const unsigned char* attrs, const unsigned char* end, bint control
) noexcept:
    if end - attrs < 11 or memcmp(attrs, ' tag="', 6) != 0:
        return False
    cdef const unsigned char* tag = attrs + 6
    return (tag_character(tag[0]) and tag_character(tag[1]) and tag_character(tag[2])
            and tag[3] == 34 and control == (tag[0] == 48 and tag[1] == 48))

cdef const unsigned char* skip_markup(
    object data, const unsigned char* base, const unsigned char* start, bytes marker
) except NULL:
    cdef Py_ssize_t stop = data.find(marker, start - base)
    if stop < 0:
        raise NeedsParser("Unterminated XML markup")
    return base + stop + len(marker)

def build_index(data, *, bint allow_unnamespaced=False):
    """Index MARC records in well-formed, DTD-free UTF-8 bytes or an mmap.

    Return paired start/end offsets, namespace wrappers, and field layout flags.
    Set allow_unnamespaced for exports that omit the MARCXML namespace.
    """
    cdef const unsigned char[::1] view = data
    cdef Py_ssize_t size = view.shape[0]
    cdef object offsets = array('Q')
    cdef list contexts = []
    cdef bytearray fragment_fields = bytearray()
    cdef dict bindings = {}
    cdef list scopes = []
    cdef dict context_cache = {}
    cdef bytes context = None
    cdef Py_ssize_t depth = 0, scope_depth = -1, record_depth = -1
    cdef const unsigned char* base
    cdef const unsigned char* end
    cdef const unsigned char* cursor
    cdef const unsigned char* start
    cdef const unsigned char* qname
    cdef const unsigned char* local
    cdef const unsigned char* name_end
    cdef const unsigned char* namespace_name
    cdef const unsigned char* value
    cdef const unsigned char* quote_end
    cdef const unsigned char* outside_end
    cdef unsigned char quote, ch
    cdef bint closing, empty, datafield, controlfield
    cdef bint seen_root = False, literal_fields = False

    if size == 0:
        raise NeedsParser("Empty XML")
    base = &view[0]
    end = base + size
    cursor = base
    leading = data[:4]
    if b'\0' in leading or leading[:2] in (b'\xff\xfe', b'\xfe\xff'):
        raise NeedsParser("Fast indexing requires UTF-8")
    if leading[:3] == b'\xef\xbb\xbf':
        cursor += 3

    while cursor < end:
        start = <const unsigned char*>memchr(cursor, 60, end - cursor)
        if depth == 0:
            outside_end = end if start == NULL else start
            while cursor < outside_end:
                if not space(cursor[0]):
                    raise NeedsParser("Unexpected text outside the XML root")
                cursor += 1
        if start == NULL:
            break
        cursor = start + 1
        if cursor == end:
            raise NeedsParser("Incomplete XML tag")

        if cursor[0] == 63:
            literal_fields = False
            if end-cursor > 4 and memcmp(cursor, '?xml', 4) == 0 and space(cursor[4]):
                quote_end = skip_markup(data, base, cursor + 4, b'?>')
                declared = DECLARATION_ENCODING.search(cursor[:quote_end-cursor])
                if declared and declared[2].lower() not in (b'utf-8', b'utf8', b'us-ascii'):
                    raise NeedsParser("Fast indexing requires UTF-8")
                cursor = quote_end
            else:
                cursor = skip_markup(data, base, cursor + 1, b'?>')
            continue
        if cursor[0] == 33:
            literal_fields = False
            if end-cursor >= 3 and memcmp(cursor, '!--', 3) == 0:
                cursor = skip_markup(data, base, cursor + 3, b'-->')
            elif end-cursor >= 8 and memcmp(cursor, '![CDATA[', 8) == 0:
                if depth == 0:
                    raise NeedsParser("CDATA outside the XML root")
                cursor = skip_markup(data, base, cursor + 8, b']]>')
            else:
                raise NeedsParser("XML declarations such as DOCTYPE need the parser")
            continue

        closing = cursor[0] == 47
        if closing:
            cursor += 1
        else:
            if depth == 0:
                if seen_root:
                    raise NeedsParser("Multiple XML root elements")
                seen_root = True
            depth += 1
        local = qname = cursor
        while cursor < end and not name_ends(cursor[0]):
            if cursor[0] == 58:
                local = cursor + 1
            cursor += 1
        name_end = cursor
        if name_end == qname:
            raise NeedsParser("Missing element name")

        while cursor < end:
            ch = cursor[0]
            if ch == 62:
                break
            if ch == 34 or ch == 39:
                quote_end = <const unsigned char*>memchr(cursor + 1, ch, end-cursor-1)
                if quote_end == NULL:
                    raise NeedsParser("Incomplete attribute value")
                cursor = quote_end + 1
                continue

            if not closing and ch == 120 and space((cursor-1)[0]) and end-cursor > 5 and memcmp(cursor, 'xmlns', 5) == 0:
                namespace_name = cursor + 5
                if namespace_name[0] == 58 or namespace_name[0] == 61 or space(namespace_name[0]):
                    value = namespace_name
                    if namespace_name[0] == 58:
                        value += 1
                        while value < end and value[0] != 61 and not space(value[0]):
                            value += 1
                        prefix = namespace_name[1:value-namespace_name].decode('utf-8')
                    else:
                        prefix = ''
                    while value < end and space(value[0]):
                        value += 1
                    if value == end or value[0] != 61:
                        raise NeedsParser("Invalid namespace declaration")
                    value += 1
                    while value < end and space(value[0]):
                        value += 1
                    if value == end or (value[0] != 34 and value[0] != 39):
                        raise NeedsParser("Invalid namespace URI")
                    quote = value[0]
                    quote_end = <const unsigned char*>memchr(value+1, quote, end-value-1)
                    if quote_end == NULL:
                        raise NeedsParser("Incomplete namespace URI")
                    # Apply XML's attribute normalization only to namespace declarations.
                    uri = ET.fromstring(b'<n v=' + value[:quote_end-value+1] + b'/>').get('v')
                    if scope_depth != depth:
                        scope_depth = depth
                        scopes.append((depth, []))
                    scopes[len(scopes)-1][1].append((prefix, bindings.get(prefix)))
                    bindings[prefix] = uri
                    context = None
                    cursor = quote_end + 1
                    continue
            cursor += 1
        if cursor == end:
            raise NeedsParser("Incomplete element tag")
        empty = not closing and (cursor-1)[0] == 47
        cursor += 1

        if literal_fields:
            if local != qname or scope_depth > record_depth:
                literal_fields = False
            else:
                datafield = name_end-qname == 9 and memcmp(qname, 'datafield', 9) == 0
                controlfield = name_end-qname == 12 and memcmp(qname, 'controlfield', 12) == 0
                if datafield or controlfield:
                    # Only direct children with searchable tag attributes and
                    # unambiguous closing markers can be read as field fragments.
                    if depth != record_depth + 1 or empty:
                        literal_fields = False
                    elif closing:
                        literal_fields = name_end[0] == 62
                    else:
                        literal_fields = literal_field_tag(name_end, cursor, controlfield)

        if not closing and record_depth < 0 and name_end-local == 6 and memcmp(local, 'record', 6) == 0:
            prefix = qname[:local-qname-1].decode('utf-8') if local != qname else ''
            uri = bindings.get(prefix, '')
            if uri == MARC_NS or (allow_unnamespaced and not prefix and uri == ''):
                if context is None:
                    cache_key = tuple(sorted(bindings.items()))
                    context = context_cache.get(cache_key)
                    if context is None:
                        attrs = [(' xmlns:' + p if p else ' xmlns') + '=' + quoteattr(uri)
                                 for p, uri in cache_key]
                        context = ('<context' + ''.join(attrs) + '>').encode('utf-8')
                        context_cache[cache_key] = context
                record_depth = depth
                literal_fields = local == qname
                offsets.append(start-base)
                contexts.append(context)

        if closing or empty:
            if depth == record_depth:
                offsets.append(cursor-base)
                fragment_fields.append(literal_fields)
                record_depth = -1
                literal_fields = False
            if depth == scope_depth:
                _, declarations = scopes.pop()
                for prefix, previous in reversed(declarations):
                    if previous is None:
                        del bindings[prefix]
                    else:
                        bindings[prefix] = previous
                scope_depth = scopes[len(scopes)-1][0] if scopes else -1
                context = None
            depth -= 1
            if depth < 0:
                raise NeedsParser("Unbalanced XML")
    if depth != 0:
        raise NeedsParser("Unclosed XML elements")
    if not seen_root:
        raise NeedsParser("Missing XML root")
    return offsets, contexts, fragment_fields


def record_element(data, index, position):
    """Parse one indexed record with the namespace bindings it inherited."""
    offsets, contexts, _ = index
    context = contexts[position]
    if position < 0:
        position += len(contexts)
    start = offsets[2 * position]
    end = offsets[2 * position + 1]
    return ET.fromstring(context + data[start:end] + b"</context>")[0]
