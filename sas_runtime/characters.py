# MIT License
#
# Copyright (c) 2026 Abhishek Ulayil
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

"""Scalar character kernels with SAS-style blank and position handling."""

import codecs
import html
import math
from numbers import Number
import re
import string
from urllib.parse import quote_plus, unquote_plus

from ._scalar import scalar


def _text(value):
    return value or ""


def _bytes(value):
    return _text(value).encode("utf-8")


def _decoded(value):
    return value.decode("utf-8", errors="ignore")


@scalar("string")
def left(value, width=None):
    data = _bytes(value)
    return _decoded(data.lstrip(b" ").ljust(int(width) if width is not None else len(data)))


@scalar("string")
def right(value, width=None):
    data = _bytes(value)
    return _decoded(data.rstrip(b" ").rjust(int(width) if width is not None else len(data)))


@scalar("string")
def trim(value):
    return _text(value).rstrip(" ") or " "


@scalar("string")
def trimn(value):
    return _text(value).rstrip(" ")


@scalar("string")
def strip(value):
    return _text(value).strip(" ")


@scalar("string")
def upcase(value):
    return _text(value).upper()


@scalar("string")
def lowcase(value):
    return _text(value).lower()


@scalar("string")
def propcase(value, delimiters=" \t/-(."):
    text = _text(value).lower()
    delimiters = _text(delimiters)
    output = []
    capitalize = True
    for char in text:
        output.append(char.upper() if capitalize else char)
        capitalize = char in delimiters
    return "".join(output)


def _cat_item(value):
    if value is None:
        return ""
    from .dynamic_formats import _convert
    return value if isinstance(value, str) else _convert(value, "BEST12.", False, False).strip()


@scalar("string")
def cat_number(value):
    return "." if value is None else _cat_item(value)


@scalar("string")
def cat_column_value(value, data_type):
    numeric = data_type in {"tinyint", "smallint", "int", "bigint", "float", "double"} or data_type.startswith("decimal(")
    return "." if value is None and numeric else _cat_item(value)


@scalar("string")
def char_fit(value, width):
    """Return a blank when a CAT or QUOTE result exceeds storage."""
    return _text(value) if len(_bytes(value)) <= int(width) else ""


@scalar("string")
def char_pad(value, width):
    size = int(width)
    text = _decoded(_bytes(value)[:size])
    return text + " " * (size - len(text.encode("utf-8")))


@scalar("string")
def cat(*values):
    return "".join(map(_cat_item, values))


@scalar("string")
def cats(*values):
    return "".join(_cat_item(value).strip(" ") for value in values)


@scalar("string")
def catt(*values):
    return "".join(_cat_item(value).rstrip(" ") for value in values)


@scalar("string")
def catx(delimiter, *values):
    items = (_cat_item(value).strip(" ") for value in values)
    return _text(delimiter).join(item for item in items if item)


def _needs_quotes(text, delimiter):
    # Also catch a separator that starts inside the field and ends in the
    # following separator, e.g. a trailing "|" with delimiter "||".
    return ('"' in text or '\n' in text or '\r' in text
            or (text + delimiter).find(delimiter) < len(text))


@scalar("string")
def catx_missing(delimiter, marker, *values):
    """Preserve positions before CATX's numeric conversion can turn NULL into '.'."""
    def field(value):
        if value is None or (isinstance(value, float) and math.isnan(value)):
            return marker
        text = _cat_item(value).strip(" ")
        if not text:
            return marker
        if text == marker or _needs_quotes(text, delimiter):
            return '"' + text.replace('"', '""') + '"'
        return text

    return delimiter.join(field(value) for value in values)


@scalar("string")
def ifc(test, when_true, when_false, *missing):
    if test is None:
        return _text(missing[0] if missing else when_false)
    return _text(when_true if test else when_false)


@scalar("string")
def choosec(position, *values):
    index = int(position) if position is not None else 0
    if not index or abs(index) > len(values):
        return ""
    return _text(values[index - 1 if index > 0 else index])


@scalar()
def length(value):
    return max(1, lengthn.__wrapped__(value))


@scalar()
def lengthn(value):
    return 12 if isinstance(value, Number) else len(_bytes(value).rstrip(b" "))


@scalar()
def lengthc(value, width=None):
    if width is not None:
        return width
    return 12 if isinstance(value, Number) else max(1, len(_bytes(value)))


@scalar()
def lengthm(value, width=None):
    return lengthc.__wrapped__(value, width)


@scalar("string")
def compbl(value):
    return re.sub(r" +", " ", _text(value))


@scalar("string")
def substr(value, start, length=None):
    data = _bytes(value)
    if start is None or not 1 <= int(start) <= len(data):
        return ""
    begin = int(start) - 1
    end = begin + int(length) if length is not None and length >= 1 else len(data)
    return _decoded(data[begin:end])


@scalar("string")
def substrn(value, start, *counts):
    if start is None or counts and counts[0] is None:
        return ""
    if value is not None and not isinstance(value, str):
        value = format(value, ".16g").upper()
    data, start = _bytes(value), int(start) - 1
    limit = start + int(counts[0]) if counts else len(data)
    return _decoded(data[max(start, 0):max(0, limit)])


@scalar("string")
def substr_assign(value, start, replacement, length=None, width=None):
    """Return a new value for SAS's left-hand SUBSTR assignment."""
    data, replacement = _bytes(value), _bytes(replacement)
    size = int(width) if width is not None else len(data)
    data = data.ljust(size)[:size]
    if start is None or not 1 <= int(start) <= size:
        return _decoded(data)
    begin = int(start) - 1
    count = len(replacement) if length is None else int(length)
    count = max(0, min(count, size - begin))
    return _decoded(data[:begin] + replacement[:count].ljust(count) + data[begin + count:])


@scalar("string")
def subpad(value, start, count=None):
    data, start = _bytes(value), int(start) - 1
    if start < 0:
        return ""
    if count is None:
        return _decoded(data[start:])
    length = int(count)
    if not 0 <= length <= 32767:
        return None
    return _decoded(data[start:start + length].ljust(length))


@scalar("string")
def char(value, position):
    data, start = _bytes(value), int(position) - 1
    return _decoded(data[start:start + 1]) or " " if start >= 0 else " "


@scalar("string")
def first(value):
    return _decoded(_bytes(value)[:1]) or " "


@scalar("string")
def repeat(value, count):
    count = int(count) + 1
    if count < 1 or len(_bytes(value)) * count > 32767:
        return None
    return _text(value) * count


@scalar("string")
def reverse(value, width=None):
    text = _text(value)
    if width is not None:
        text += " " * max(0, int(width) - len(_bytes(text)))
    return text[::-1]


@scalar("string")
def tranwrd(value, target, replacement):
    text, target = _text(value), _text(target)
    return text.replace(target, _text(replacement) or " ") if target else text


@scalar("string")
def transtrn(value, target, replacement):
    text, target = _text(value), _text(target)
    return text.replace(target, _text(replacement)) if target else text


@scalar("string")
def translate(value, *pairs):
    source = _text(value)
    mapping = {}
    for target, origin in zip(pairs[::2], pairs[1::2]):
        origin, target = _text(origin), _text(target)
        for left, right in zip(origin, target.ljust(len(origin))):
            mapping.setdefault(ord(left), right)
    return source.translate(mapping)


@scalar("string")
def quote(value, mark='"'):
    mark = _text(mark)[:1]
    if mark not in ("'", '"'):
        mark = '"'
    return mark + _text(value).replace(mark, mark * 2) + mark


@scalar("string")
def dequote(value):
    text = _text(value)
    if text[:1] not in ("'", '"'):
        return text
    quote_char = text[0]
    result = []
    i = 1
    while i < len(text):
        char = text[i]
        if char == quote_char:
            if text[i+1:i+2] != quote_char:
                return "".join(result)
            i += 1
        result.append(char)
        i += 1
    return "".join(result)


@scalar("string")
def byte(value):
    code = int(value)
    return chr(code) if 0 <= code <= 255 else None


@scalar()
def rank(value):
    # BYTE stores each of the 256 byte values as its Latin-1 code point.
    # KRANK covers characters outside that single-byte domain.
    code = ord((_text(value) or " ")[0])
    return code if code <= 255 else None


@scalar("string")
def collate(start=0, end=None, length=None):
    low = max(0, int(start))
    if end is None:
        end = low + min(255, int(length)) - 1 if length is not None else low + 254
    high = min(255, int(end))
    return "".join(map(chr, range(low, high + 1)))


@scalar("string")
def urlencode(value):
    return quote_plus(_text(value))


@scalar("string")
def urldecode(value):
    return unquote_plus(_text(value), errors="strict")


@scalar("string")
def htmlencode(value):
    return html.escape(_text(value))


@scalar("string")
def htmldecode(value):
    return html.unescape(_text(value))


@scalar("string")
def kcvt(value, encoding, output):
    # Spark strings store Unicode. Check both codec domains and preserve the text.
    aliases = {"wlatin1": "cp1252", "latin1": "iso-8859-1"}
    text = _text(value)
    text.encode(codecs.lookup(aliases.get(encoding.lower(), encoding)).name)
    codec = codecs.lookup(aliases.get(output.lower(), output)).name
    return text.encode(codec).decode(codec)


_CLASSES = {
    "alnum": string.ascii_letters + string.digits, "alpha": string.ascii_letters,
    "digit": string.digits, "lower": string.ascii_lowercase, "upper": string.ascii_uppercase,
    "space": string.whitespace, "punct": string.punctuation, "cntrl": "".join(map(chr, range(32))) + "\x7f",
    "graph": "".join(map(chr, range(33, 127))), "print": "".join(map(chr, range(32, 127))),
    "xdigit": string.hexdigits, "first": string.ascii_letters + "_",
    "name": string.ascii_letters + "_" + string.digits,
}
_MODIFIERS = {key: _CLASSES[name] for key, name in zip("adsluxcpwfn",
    ("alpha", "digit", "space", "lower", "upper", "xdigit", "cntrl", "punct", "print", "first", "name"))}
_MODIFIERS.update(h="\t", g=_CLASSES["graph"])
_DELIMITERS = " !$%&()*+,-./;<^|"


def _position_range(length, start):
    start = int(start)
    if start < 0:
        return range(min(-start, length) - 1, -1, -1)
    return range(start - 1, length) if start else range(0)


def _class_function(name, matching):
    def search(value, start=1):
        src, allowed = _bytes(value), _CLASSES[name].encode("ascii")
        return next((i + 1 for i in _position_range(len(src), start) if (src[i] in allowed) == matching), 0)
    search.__name__ = ("any" if matching else "not") + name
    return scalar()(search)


for _name in _CLASSES:
    for _matching in (True, False):
        _function = _class_function(_name, _matching)
        globals()[_function.__name__] = _function


@scalar()
def verify(value, *allowed):
    source = _bytes(value)
    members = set(b"".join(map(_bytes, allowed)))
    return next((i for i, char in enumerate(source, 1) if char not in members), 0)


@scalar()
def index(value, excerpt):
    return _bytes(value).find(_bytes(excerpt) or b" ") + 1


@scalar()
def indexc(value, *characters):
    src, target = _bytes(value), b"".join(map(_bytes, characters))
    return next((index for index, item in enumerate(src, 1) if item in target), 0)


def _find_options(third, fourth):
    if isinstance(third, str):
        return _flags(third), fourth
    if isinstance(fourth, str):
        return _flags(fourth), third
    return "", fourth if third is None else third


def _flags(modifiers):
    return _text(modifiers).lower().replace(" ", "")


def _search_start(start, length, backward):
    if start is None:
        return -length if backward else 1
    if backward:
        return -abs(int(start))
    return int(start)


@scalar()
def find(value, target, third=None, fourth=None):
    mods, start = _find_options(third, fourth)
    src, needle = _bytes(value), _bytes(target)
    if set(mods) - {"i", "t"}:
        return None
    if "t" in mods:
        src, needle = src.rstrip(b" "), needle.rstrip(b" ")
    if "i" in mods:
        src, needle = src.lower(), needle.lower()
    if not needle:
        return 0
    start = _search_start(start, len(src), False)
    if start < 0:
        limit = min(-start, len(src))
        return src.rfind(needle, 0, limit) + 1
    return src.find(needle, start - 1) + 1 if start else 0


def _members(spec, modifiers, extra):
    if set(modifiers) - _MODIFIERS.keys() - set("ikot" + extra):
        raise ValueError("Unsupported character modifiers")
    chars = _text(spec)
    if "t" in modifiers:
        chars = chars.rstrip(" ")
    return set(chars + "".join(_MODIFIERS.get(flag, "") for flag in set(modifiers)))


@scalar()
def findc(value, characters="", third=None, fourth=None):
    mods, start = _find_options(third, fourth)
    allowed = _members(characters, mods, "bv")
    value = _bytes(value.rstrip(" ") if "t" in mods and value else value)
    start = _search_start(start, len(value), "b" in mods)
    members = "".join(allowed).encode("utf-8")
    if "i" in mods:
        value, members = value.lower(), members.lower()
    return next((i + 1 for i in _position_range(len(value), start)
                 if (value[i] in members) != ("k" in mods or "v" in mods)), 0)


@scalar()
def count(value, target, modifiers=""):
    mods = _flags(modifiers)
    if set(mods) - {"i", "t"}:
        return None
    src, needle = _bytes(value), _bytes(target)
    if "t" in mods:
        src, needle = src.rstrip(b" "), needle.rstrip(b" ")
    if "i" in mods:
        src, needle = src.lower(), needle.lower()
    return src.count(needle) if needle else 0


@scalar()
def countc(value, characters, modifiers=""):
    mods = _flags(modifiers)
    members = "".join(_members(characters, mods, "")).encode("utf-8")
    src = _bytes(value.rstrip(" ") if "t" in mods and value else value)
    if "i" in mods:
        src, members = src.lower(), members.lower()
    return sum((ch in members) != ("k" in mods) for ch in src)


def _delimiters(src, delimiters, mods, *, backwards=False):
    allowed = _members(delimiters, mods, "bemqr")
    if "i" in mods:
        allowed |= {case for char in allowed for case in (char.lower(), char.upper())}
    boundary = [False] * len(src)
    quote_char = None
    positions = range(len(src) - 1, -1, -1) if backwards else range(len(src))
    for pos in positions:
        char = src[pos]
        if "q" in mods and char in "\"'":
            if quote_char is None:
                quote_char = char
                continue
            if quote_char == char:
                quote_char = None
                continue
        if quote_char is None:
            boundary[pos] = (char in allowed) != ("k" in mods)
    return boundary


def _word_spans(boundaries, include_empty):
    begin = 0
    for pos, delimiter in enumerate(boundaries):
        if delimiter:
            if include_empty or begin < pos:
                yield begin, pos
            begin = pos + 1
    if include_empty or begin < len(boundaries):
        yield begin, len(boundaries)


def _word_source(value, mods):
    src = _text(value)
    return src.rstrip(" ") if "t" in mods else src


def _scan(value, position, delimiters, mods):
    if position is None or not int(position):
        return ""
    src = _word_source(value, mods)
    pos = int(position)
    backwards = pos < 0 or "b" in mods
    spans = list(_word_spans(_delimiters(src, delimiters, mods, backwards=backwards), "m" in mods))
    index = -abs(pos) if backwards else pos - 1
    if not -len(spans) <= index < len(spans):
        return ""
    first, end = spans[index]
    word = src[first:end]
    if "r" in mods:
        word = word.strip(" ")
        if "q" in mods and len(word) >= 2 and word[0] in "\"'" and word[0] == word[-1]:
            word = word[1:-1]
    return word


@scalar("string")
def scan(value, count, delimiters=_DELIMITERS, modifiers=""):
    return _scan(value, count, delimiters, _flags(modifiers))


@scalar()
def countw(value, delimiters=_DELIMITERS, modifiers=""):
    mods = _flags(modifiers)
    source = _word_source(value, mods)
    boundaries = _delimiters(source, delimiters, mods, backwards="b" in mods)
    return sum(1 for _ in _word_spans(boundaries, "m" in mods))


@scalar("string")
def compress(value, characters=" ", modifiers=""):
    mods = _flags(modifiers)
    domain = _members(characters, mods, "")
    if "i" in mods:
        domain = {char.casefold() for char in domain}
    return "".join(char for char in _text(value)
                   if ((char.casefold() if "i" in mods else char) in domain) == ("k" in mods))


@scalar()
def findw(value, word, delimiters=_DELIMITERS, fourth=None, fifth=None):
    if isinstance(delimiters, (int, float)):
        start = delimiters
        delimiters = _DELIMITERS if fourth is None else fourth
        mods = _flags(fifth)
    else:
        mods, start = _find_options(fourth, fifth)
    source, target = _word_source(value, mods), _word_source(word, mods)
    if "r" in mods:
        trimmed = list(_word_spans(_delimiters(target, delimiters, mods), False))
        target = target[trimmed[0][0]:trimmed[-1][1]] if trimmed else ""
    offsets = [0]
    for char in source:
        offsets.append(offsets[-1] + len(char.encode("utf-8")))
    start = _search_start(start, offsets[-1], "b" in mods)
    if not start:
        return 0
    backwards = start < 0
    boundaries = _delimiters(source, delimiters, mods, backwards=backwards)
    starts = range(len(source), -1, -1) if backwards else range(len(source) + 1)
    if "i" in mods:
        target = target.lower()
    for i in starts:
        end = i + len(target)
        pos = offsets[i] + 1
        if end > len(source) or (i > 0 and not boundaries[i-1]) or (end < len(source) and not boundaries[end]):
            continue
        if (backwards and offsets[end] > -start) or (not backwards and pos < start):
            continue
        if not target and "m" not in mods:
            continue
        candidate = source[i:end].lower() if "i" in mods else source[i:end]
        if candidate != target:
            continue
        if "e" not in mods:
            return pos
        spans = _word_spans(boundaries, "m" in mods)
        if backwards:
            return 1 + sum(a >= end and offsets[b] <= -start for a, b in spans)
        return 1 + sum(b <= i and offsets[a] + 1 >= start for a, b in spans)
    return 0


@scalar()
def indexw(value, word, delimiters=" "):
    if not _text(word).strip(" "):
        return int(not _text(value).strip(" "))
    return findw.__wrapped__(value, word, delimiters, "r")


@scalar("string")
def catq(modifiers, *values):
    flags = _text(modifiers).upper().replace(" ", "").replace("'", "1").replace('"', "2")
    if set(flags) - set("12ABCDHMNQSTX") or sum(flag in flags for flag in "CDH") > 1:
        return None

    def fit(text, options):
        if "S" in options:
            return text.strip(" ")
        return text.rstrip(" ") if "T" in options else text

    if "D" in flags:
        if len(values) < 2:
            return None
        before, _ = flags.split("D", 1)
        delimiter, *values = values
        delimiter = fit(_text(delimiter), before)
    else:
        delimiter = "," if "C" in flags else "\t" if "H" in flags else " "
    needle = delimiter.strip(" ") or delimiter
    items = []
    for value in values:
        text = fit(_cat_item(value), flags)
        suffix = ""
        if "X" in flags and any(char in _CLASSES["cntrl"] for char in text):
            text = "'" + text.encode("utf-8").hex().upper() + "'x"
        else:
            needs_quote = "A" in flags or ("B" in flags and text != text.strip(" ")) or (
                "Q" in flags and any(c in text for c in "\"'")) or (needle and needle in text)
            if "N" in flags:
                text = text.rstrip(" ")
                needs_quote = not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", text)
                suffix = "n" if needs_quote else ""
            if needs_quote:
                use_single = "1" in flags or ("2" not in flags and (
                    "&" in text or "%" in text or text.count('"') > text.count("'")))
                mark = "'" if use_single else '"'
                text = mark + text.replace(mark, mark * 2) + mark + suffix
        if text or "M" in flags:
            items.append(text)
    return delimiter.join(items)


def _comparison_inputs(left, right, modifiers):
    left, right = _text(left), _text(right)
    for flag in _text(modifiers).lower():
        if flag == "i":
            left, right = left.upper(), right.upper()
        elif flag == "l":
            left, right = left.lstrip(" "), right.lstrip(" ")
        elif flag == "n":
            def name_literal(value):
                match = re.fullmatch(r"""(['"])(.*)\1[nN]""", value.rstrip(" "))
                return match[2].replace(match[1] * 2, match[1]) if match else value
            left, right = name_literal(left).upper(), name_literal(right).upper()
        elif flag == ":":
            size = max(1, min(len(left), len(right)))
            left, right = left[:size], right[:size]
        elif flag != " ":
            raise ValueError("Unsupported comparison modifier")
    return left.encode("utf-8"), right.encode("utf-8")


@scalar()
def compare(left, right, modifiers=""):
    left, right = _comparison_inputs(left, right, modifiers)
    size = max(len(left), len(right))
    for position, (a, b) in enumerate(zip(left.ljust(size), right.ljust(size)), 1):
        if a != b:
            return position if a > b else -position
    return 0


@scalar()
def complev(left, right, third=None, fourth=None):
    cutoff = None if isinstance(third, str) else third
    mods = third if isinstance(third, str) else fourth
    left, right = _comparison_inputs(left, right, mods)
    left, right = left.rstrip(b" "), right.rstrip(b" ")
    if len(left) < len(right):
        left, right = right, left
    row = list(range(len(right) + 1))
    for i, a in enumerate(left, 1):
        next_row = [i]
        for j, b in enumerate(right, 1):
            next_row.append(min(row[j] + 1, next_row[j-1] + 1, row[j-1] + (a != b)))
        row = next_row
        if cutoff is not None and min(row) >= cutoff:
            return cutoff
    return min(row[-1], cutoff) if cutoff is not None else row[-1]


@scalar("string")
def soundex(value):
    text = re.sub("[^A-Z]", "", _text(value).upper())
    if not text:
        return ""
    codes = dict(zip("BFPVCGJKQSXZDTLMNR", "111122222222334556"))
    previous = codes.get(text[0])
    result = [text[0]]
    for char in text[1:]:
        code = codes.get(char)
        if code and code != previous:
            result.append(code)
        previous = code
    return "".join(result)


@scalar()
def klength(value):
    return max(1, len(_text(value).rstrip(" ")))


@scalar()
def klengthb(value):
    return length.__wrapped__(value)


@scalar("string")
def ksubstr(value, start, count=None):
    text, start = _text(value), int(start) - 1
    if start < 0:
        return ""
    return text[start:] if count is None else text[start:start + max(0, int(count))]


@scalar("string")
def ksubstrb(value, start, *counts):
    return substrn.__wrapped__(value, start, *counts)


@scalar()
def kindex(value, target):
    return _text(value).find(_text(target) or " ") + 1


@scalar()
def kindexc(value, *characters):
    allowed = set("".join(map(_text, characters)))
    return next((i for i, char in enumerate(_text(value), 1) if char in allowed), 0)


@scalar()
def kverify(value, *allowed):
    members = set("".join(map(_text, allowed)))
    return next((i for i, char in enumerate(_text(value), 1) if char not in members), 0)


@scalar("string")
def kscan(value, count, delimiters=_DELIMITERS, modifiers=""):
    return _scan(value, count, delimiters, _flags(modifiers))


@scalar("string")
def kcompress(value, characters=" ", modifiers=""):
    mods = _flags(modifiers)
    domain = _members(characters, mods, "")
    if "i" in mods:
        domain = {c.casefold() for c in domain}
    return "".join(char for char in _text(value)
                   if ((char.casefold() if "i" in mods else char) in domain) == ("k" in mods))


@scalar("string")
def kbyte(value):
    return chr(int(value))


@scalar()
def krank(value):
    return ord((_text(value) or " ")[0])


for _base in (upcase, lowcase, propcase, countw, translate, tranwrd, trim, trimn, strip, left, right):
    # Unicode case mapping and literal replacement already operate on code points.
    def alias(base):
        def kernel(*args):
            return base.__wrapped__(*args)
        kernel.__name__ = "k" + base.__name__
        return scalar("double" if base is countw else "string")(kernel)
    _function = alias(_base)
    globals()[_function.__name__] = _function


def _weighted_edit(target, source, spelling):
    """Build target from source using the documented default edit costs."""
    if target == source:
        return 0
    first, append, truncate, delete, swap = (200, 35, 50, 50, 50) if spelling else (200, 50, 10, 100, 20)
    double, single = (50, 25) if spelling else (20, 20)
    punctuation = string.punctuation.encode("ascii")

    def special(char, cost):
        if spelling:
            return cost
        if char == 32:
            return min(cost, 10)
        if char in punctuation:
            return min(cost, 30)
        return cost

    prev = [0]
    for j, c in enumerate(target):
        prev.append(prev[-1] + special(c, first if source else append))
    older = None
    for i, a in enumerate(source):
        initial_delete = (100 if spelling else first) if target else truncate
        row = [prev[0] + special(a, initial_delete)]
        for j, b in enumerate(target):
            del_cost = truncate if j + 1 == len(target) else delete
            if i + 1 < len(source) and a == source[i+1]:
                del_cost = min(del_cost, single)
            if i > 0 and a == source[i-1]:
                del_cost = min(del_cost, single)

            ins_cost = append if i + 1 == len(source) and j >= len(source) else 100
            if b == a or (i + 1 < len(source) and b == source[i+1]):
                ins_cost = min(ins_cost, double)
            replace = first if not i and not j else 100
            if not spelling and a in punctuation and b in punctuation:
                replace = 30
            value = min(
                prev[j+1] + special(a, del_cost),
                row[j] + special(b, ins_cost),
                prev[j] + (0 if a == b else replace),
            )
            if i and j and a == target[j-1] and source[i-1] == b:
                value = min(value, older[j-1] + swap)
            row.append(value)
        older, prev = prev, row
    return prev[-1]


@scalar()
def compged(left, right, third=None, fourth=None):
    cutoff = None if isinstance(third, str) else third
    mods = third if isinstance(third, str) else fourth
    left, right = _comparison_inputs(left, right, mods)
    distance = _weighted_edit(left.rstrip(b" "), right.rstrip(b" "), spelling=False)
    return min(distance, cutoff) if cutoff is not None else distance


@scalar()
def spedis(query, keyword):
    target = _bytes(query).rstrip(b" ")
    source = _bytes(keyword).rstrip(b" ")
    distance = _weighted_edit(target, source, spelling=True) / max(1, len(target))
    return math.floor(distance) if distance > 1 else distance


@scalar("string")
def cat_typed(kind, option, *pairs):
    values = ["." if numeric and value is None else _cat_item(value)
              for value, numeric in zip(pairs[::2], pairs[1::2])]
    if kind == "catx":
        return catx.__wrapped__(option, *values)
    if kind == "catq":
        return catq.__wrapped__(option, *values)
    return {"cat": cat, "cats": cats, "catt": catt}[kind].__wrapped__(*values)


@scalar("string")
def scanq(value, count, delimiters=_DELIMITERS, modifiers=""):
    return _scan(value, count, delimiters, _flags(modifiers) + "q")


@scalar("string")
def nliteral(value):
    name = _text(value).rstrip(" ")
    if re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]{0,31}", name):
        return name
    quote = '"' if "'" in name and not any(c in name for c in '"&%') else "'"
    return quote + name.replace(quote, quote * 2) + quote + "n"
