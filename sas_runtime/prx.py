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

"""Stateless matching and substitution for the portable PRX subset."""

from functools import lru_cache
import re

from ._scalar import scalar


_FLAGS = {"i": re.I, "m": re.M, "s": re.S, "x": re.X, "o": 0}
_PART = r"((?:\\.|[^/\\])*)"


@lru_cache(maxsize=128)
def _compiled(expression, substitution):
    shape = "s/" + _PART + "/" + _PART + "/" if substitution else "m?/" + _PART + "/"
    match = re.fullmatch(shape + "([imsxo]*)", expression)
    if not match:
        return None, None
    pattern = match[1]
    if re.search(r"\\[pPKRz]|[(][?](?:P|[({]|<[^=!])", pattern):
        return None, None
    flags = re.ASCII
    for flag in match.groups()[-1]:
        flags |= _FLAGS[flag]
    try:
        compiled = re.compile(pattern, flags)
    except re.error:
        return None, None
    return compiled, match[2] if substitution else None


@scalar()
def prxmatch(expression, source):
    compiled, _ = _compiled(expression, False)
    if compiled is None:
        raise ValueError("Unsupported PRX pattern")
    source = source or ""
    match = compiled.search(source)
    return len(source[:match.start()].encode("utf-8")) + 1 if match else 0


@scalar("string")
def prxchange(expression, times, source):
    compiled, replacement = _compiled(expression, True)
    times = int(times)
    if compiled is None or times < -1:
        raise ValueError("Unsupported PRX substitution or count")
    if re.search(r"\\[lLuUEQ]|\$\{", replacement):
        raise ValueError("Unsupported PRX replacement escape")
    source = source or ""
    if times == 0:
        return source

    def substitute(match):
        def expand(token):
            if token[1] is not None:
                return token[1]
            index = int(token[2] or "0")
            return (match[index] or "") if index <= compiled.groups else ""
        return re.sub(r"\\(.)|\$(\d+|&)", lambda t: (
            match[0] if t[2] == "&" else expand(t)
        ), replacement)

    return compiled.sub(substitute, source, count=0 if times == -1 else times)


def prxparse(expression):
    """Validate a literal pattern for direct Column API calls.

    Direct callers pass the returned immutable pattern to PRXMATCH or PRXCHANGE.
    The compiler represents handles as job-scoped numeric IDs in SAS values.
    """
    if not isinstance(expression, str):
        raise TypeError("The Column API requires a literal PRX pattern")
    compiled, _ = _compiled(expression, expression.startswith("s/"))
    if compiled is None:
        raise ValueError("Unsupported PRX pattern")
    return expression


@scalar()
def prxparse_compiled(number, expression):
    compiled, _ = _compiled(expression, expression.startswith("s/"))
    if compiled is None:
        raise ValueError("Unsupported PRX pattern")
    return number


def _lookup(handle, patterns):
    number = int(handle)
    if number != handle or not 1 <= number <= len(patterns):
        raise ValueError("Unknown PRX handle for this generated job")
    return patterns[number - 1]


@scalar(needs_patterns=True)
def prxmatch_handle(handle, source, patterns):
    return prxmatch.__wrapped__(_lookup(handle, patterns), source)


@scalar("string", needs_patterns=True)
def prxchange_handle(handle, times, source, patterns):
    return prxchange.__wrapped__(_lookup(handle, patterns), times, source)


def _match_at(handle, source, patterns):
    compiled, _ = _compiled(_lookup(handle, patterns), False)
    if compiled is None:
        return None, ""
    text = source or ""
    return compiled.search(text), text


@scalar(needs_patterns=True)
def prxsubstr_position(handle, source, patterns):
    match, text = _match_at(handle, source, patterns)
    return len(text[:match.start()].encode("utf-8")) + 1 if match else 0


@scalar(needs_patterns=True)
def prxsubstr_length(handle, source, patterns):
    match, _ = _match_at(handle, source, patterns)
    return len(match[0].encode("utf-8")) if match else 0


def _capture(match, group):
    if match is None or group != int(group) or not 0 <= group <= match.re.groups:
        return ""
    return match[int(group)] or ""


def _paren(match):
    if match is None:
        return None
    return max((i for i, group in enumerate(match.groups(), 1) if group is not None), default=0)


@scalar("string")
def prxposn(expression, group, source):
    compiled, _ = _compiled(expression, False)
    return _capture(compiled.search(source or "") if compiled else None, group)


@scalar()
def prxparen(expression, source):
    compiled, _ = _compiled(expression, False)
    return _paren(compiled.search(source or "") if compiled else None)


@scalar("string", needs_patterns=True)
def prxposn_handle(handle, group, source, patterns):
    match, _ = _match_at(handle, source, patterns)
    return _capture(match, group)


@scalar(needs_patterns=True)
def prxparen_handle(handle, source, patterns):
    match, _ = _match_at(handle, source, patterns)
    return _paren(match)


def _next_match(handle, source, start, stop, patterns):
    compiled, _ = _compiled(_lookup(handle, patterns), False)
    text = (source or "").rstrip(" ") if stop == -1 else source or ""
    data = text.encode("utf-8")
    begin = int(start) - 1
    end = len(data) if stop == -1 else min(len(data), int(stop))
    if compiled is None or not 0 <= begin <= end:
        return None, text
    # A byte boundary must also be a character boundary in Spark strings.
    return compiled.search(text, len(data[:begin].decode("utf-8")), len(data[:end].decode("utf-8"))), text


def _span(match, text, group=0):
    group = int(group)
    if match is None or not 0 <= group <= match.re.groups or match[group] is None:
        return 0, 0
    return len(text[:match.start(group)].encode("utf-8")) + 1, len(match[group].encode("utf-8"))


@scalar(needs_patterns=True)
def prxnext_position(handle, start, stop, source, patterns):
    return _span(*_next_match(handle, source, start, stop, patterns))[0]


@scalar(needs_patterns=True)
def prxnext_length(handle, start, stop, source, patterns):
    return _span(*_next_match(handle, source, start, stop, patterns))[1]


@scalar(needs_patterns=True)
def prxnext_start(handle, start, stop, source, patterns):
    position, length = _span(*_next_match(handle, source, start, stop, patterns))
    return position + max(1, length) if position else start


@scalar("string", needs_patterns=True)
def prxposn_next(handle, group, source, start, stop, patterns):
    match, _ = _next_match(handle, source, start, stop, patterns)
    return _capture(match, group)


@scalar(needs_patterns=True)
def prxparen_next(handle, source, start, stop, patterns):
    match, _ = _next_match(handle, source, start, stop, patterns)
    return _paren(match)


@scalar(needs_patterns=True)
def prxposn_position(handle, group, source, patterns):
    return _span(*_match_at(handle, source, patterns), group)[0]


@scalar(needs_patterns=True)
def prxposn_length(handle, group, source, patterns):
    return _span(*_match_at(handle, source, patterns), group)[1]


@scalar(needs_patterns=True)
def prxposn_next_position(handle, group, source, start, stop, patterns):
    return _span(*_next_match(handle, source, start, stop, patterns), group)[0]


@scalar(needs_patterns=True)
def prxposn_next_length(handle, group, source, start, stop, patterns):
    return _span(*_next_match(handle, source, start, stop, patterns), group)[1]
