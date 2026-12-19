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

"""Column builders for SAS text operations. Byte searches use one code point per UTF-8 byte."""
import string

from pyspark.sql import Column, functions as F

from . import characters as char
from ._columns import column, number


def _text(value):
    return F.coalesce(column(value).cast("string"), F.lit(""))


def _bytes(value, flags=""):
    text = _text(value)
    if "t" in flags:
        text = F.rtrim(text)
    if "i" in flags:
        text = F.translate(text, string.ascii_uppercase, string.ascii_lowercase)
    return F.decode(F.encode(text, "UTF-8"), "ISO-8859-1")


def _class(members, negate=False):
    if not members:
        return "(?s:.)" if negate else "(?!)"
    return ("[^" if negate else "[") + "".join(f"\\x{{{ord(c):x}}}" for c in sorted(set(members))) + "]"


def propcase(value, delimiters=" \t/-(."):
    source = F.lower(_text(value))
    if isinstance(delimiters, str):
        # Splitting after each delimiter preserves runs and trailing delimiters.
        words = F.split(source, "(?<=" + _class(delimiters) + ")", -1)
        parts = F.transform(words, lambda w: F.concat(F.upper(F.substring(w, 1, 1)),
                                                       F.substring(w, 2, 2147483646)))
    else:
        parts = F.transform(F.split(source, "", -1), lambda c, i:
                            F.when((i == 0) | F.contains(_text(delimiters), source.substr(i, F.lit(1))),
                                   F.upper(c)).otherwise(c))
    return F.array_join(parts, "")


def repeat(value, count):
    src, n = _text(value), number(count)
    copies = F.when(n.between(-32768, 32767), n.cast("int") + 1)
    return (F.when((src == "") & (n > -1), F.lit(""))
            .when((copies > 0) & (F.octet_length(src).cast("long") * copies <= 32767),
                  F.call_function("repeat", src, copies)))


def translate(value, *pairs):
    if all(isinstance(item, str) for item in pairs):
        mapping = {}
        for dest, origin in zip(pairs[::2], pairs[1::2]):
            for old, new in zip(origin, dest.ljust(len(origin))):
                mapping.setdefault(old, new)
        return F.translate(_text(value), "".join(mapping), "".join(mapping.values()))
    origins, replacements = [], []
    for dest, origin in zip(pairs[::2], pairs[1::2]):
        origins.append(_text(origin))
        replacements.append(F.call_function("rpad", _text(dest), F.length(_text(origin)), F.lit(" ")))
    return F.call_function("translate", _text(value), F.concat(*origins), F.concat(*replacements))


def count(value, target, modifiers=""):
    if not isinstance(modifiers, str):
        return char.count(value, target, modifiers)
    flags = char._flags(modifiers)
    if set(flags) - set("it"):
        return F.lit(None).cast("double")
    src, needle = _bytes(value, flags), _bytes(target, flags)
    removed = F.length(src) - F.length(F.replace(src, needle, F.lit("")))
    return F.when(needle == "", 0).otherwise(removed / F.length(needle))


def _membership(value, members, flags="", start=None, counting=False):
    data = _bytes(value, flags)
    invert = "k" in flags or "v" in flags
    if start is None:
        start = -F.length(data) if "b" in flags else 1
    if isinstance(start, Column) or start != 1 or "b" in flags:
        n = F.coalesce(number(start), -F.length(data) if "b" in flags else F.lit(1))
        pos = F.greatest(F.lit(-2147483647), F.least(n, F.lit(2147483647))).cast("int")
        if "b" in flags:
            pos = -F.abs(pos)
        limit = F.least(-pos, F.length(data))
        search = F.when(pos < 0, F.reverse(data.substr(F.lit(1), limit))).otherwise(
            F.call_function("substring", data, pos))
    else:
        search, pos = data, None
    extra = "".join(char._MODIFIERS.get(flag, "") for flag in set(flags))
    if all(isinstance(item, str) for item in members):
        chars = "".join(members)
        raw = ((chars.rstrip(" ") if "t" in flags else chars) + extra).encode()
        pattern = _class((raw.lower() if "i" in flags else raw).decode("latin1"), invert)
        if counting:
            return (F.length(data) - F.length(F.regexp_replace(data, pattern, ""))).cast("double")
        match = F.regexp_instr(search, F.lit(pattern))
    else:
        allowed = _bytes(F.concat(*map(_text, members)), flags)
        if extra:
            allowed = F.concat(allowed, _bytes(extra, flags.replace("t", "")))
        if counting:
            other = F.length(F.call_function("translate", data, allowed, F.lit("")))
            return (other if invert else F.length(data) - other).cast("double")
        tests = F.transform(F.split(search, "", -1), lambda c: F.contains(allowed, c))
        match = F.when(search == "", 0).otherwise(F.array_position(tests, not invert))
    if pos is None:
        return match.cast("double")
    return (F.when((pos == 0) | (match == 0), 0).when(pos < 0, limit - match + 1)
            .otherwise(match + pos - 1).cast("double"))


def indexc(value, *characters):
    return _membership(value, characters)


def verify(value, *allowed):
    return _membership(value, allowed, "k")


def findc(value, characters="", third=None, fourth=None):
    flags, start = char._find_options(third, fourth)
    if set(flags) - char._MODIFIERS.keys() - set("ikotbv"):
        return char.findc(value, characters, third, fourth)
    return _membership(value, [characters], flags, start)


def countc(value, characters, modifiers=""):
    if not isinstance(modifiers, str):
        return char.countc(value, characters, modifiers)
    flags = char._flags(modifiers)
    if set(flags) - char._MODIFIERS.keys() - set("ikot"):
        return char.countc(value, characters, modifiers)
    return _membership(value, [characters], flags, counting=True)


def _word_position(value, word, delimiters, flags):
    boundaries = char._members(delimiters, flags, "mr")
    if "i" in flags:
        boundaries |= {s for c in boundaries for s in (c.upper(), c.lower())}
    boundary = _class(boundaries, "k" in flags)
    source, target = _text(value), _text(word)
    if "t" in flags:
        source, target = F.rtrim(source), F.rtrim(target)
    if "r" in flags:
        target = F.regexp_replace(target, "^" + boundary + "+|" + boundary + r"+\z", "")
    # Quote a dynamic search term, including embedded Java end-quote sequences.
    quoted = F.replace(target, F.lit(r"\E"), F.lit(r"\E\\E\Q"))
    prefix = ("(?iu)" if "i" in flags else "") + "(?:^|(?<=" + boundary + r"))\Q"
    suffix = r"\E(?=" + boundary + r"|\z)"
    pattern = F.concat(F.lit(prefix), quoted, F.lit(suffix))
    before = F.regexp_extract_all(source, F.concat(F.lit(r"(?s)\A(.*?)(?="), pattern, F.lit(")")), 1)
    pos = F.octet_length(F.try_element_at(before, F.lit(1))) + 1
    return F.when((target == "") & F.lit("m" not in flags), 0).otherwise(F.coalesce(pos, F.lit(0))).cast("double")


def findw(value, word, delimiters=char._DELIMITERS, fourth=None, fifth=None):
    flags, start = char._find_options(fourth, fifth)
    if (not isinstance(delimiters, str) or start is not None or
            set(flags) - char._MODIFIERS.keys() - set("ikotmr")):
        return char.findw(value, word, delimiters, fourth, fifth)
    return _word_position(value, word, delimiters, flags)


def indexw(value, word, delimiters=" "):
    if not isinstance(delimiters, str):
        return char.indexw(value, word, delimiters)
    return F.when(F.trim(_text(word)) == "", (F.trim(_text(value)) == "").cast("double")).otherwise(
        _word_position(value, word, delimiters, "r"))
