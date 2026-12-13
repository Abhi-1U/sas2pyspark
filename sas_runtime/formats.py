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

"""Constant SAS formats and informats implemented with Spark expressions."""
import re
from numbers import Real

from pyspark.sql import functions as F

from ._columns import column, number
from .checksums import put as _hex_put

_DATES = {
    "DATE": (9, "ddMMMyyyy"), "YYMMDD": (10, "yyyy-MM-dd"),
    "E8601DA": (10, "yyyy-MM-dd"), "DDMMYY": (10, "dd/MM/yyyy"),
    "MMDDYY": (10, "MM/dd/yyyy"),
}
_EPOCH = "1960-01-01"


def _parse(fmt, reading):
    match = re.fullmatch(r"(E8601DA|[A-Z$]*)([0-9]+)[.]([0-9]*)", fmt)
    if match:
        family, width, decimals = match.groups()
        width, decimals = int(width), int(decimals or 0)
        if family in _DATES and width == _DATES[family][0]:
            return family, width, decimals
        if family in ("$", "$CHAR") and 1 <= width <= 32767 and not decimals:
            return family, width, decimals
        if family in ("", "COMMA", "BEST" if reading else "Z") and 0 <= decimals < width <= 32:
            return family, width, decimals
    raise ValueError(f"Unsupported SAS {'informat' if reading else 'format'}: {fmt}")


def _validated_rules(rules, text_keys, text_labels):
    if not rules:
        raise ValueError("Supply at least one format mapping")
    ranges = []
    for key, label in rules.items():
        if text_labels and not isinstance(label, str):
            raise ValueError("Expected a character format label")
        if not text_labels and label is not None and not isinstance(label, Real):
            raise ValueError("Expected a numeric informat result")
        if key is ...:
            continue
        if key is None and not text_keys:
            yield key, label
            continue

        def endpoint(value):
            if text_keys and isinstance(value, str):
                return value.rstrip(" ")
            if not text_keys and isinstance(value, Real):
                return value
            raise ValueError("Invalid format endpoint")

        if isinstance(key, tuple):
            low, high = (endpoint(v) if v is not None else None for v in key)
            if low is not None and high is not None and low > high:
                raise ValueError("Reversed format range")
            key = (low, high)
        else:
            key = low = high = endpoint(key)
        for start, stop in ranges:
            if low is not None and stop is not None and stop < low:
                continue
            if high is not None and start is not None and high < start:
                continue
            raise ValueError("Overlapping format ranges")
        ranges.append((low, high))
        yield key, label


def _custom(value, name, rules, reading):
    """Map exact keys or inclusive (low, high) ranges. Ellipsis is OTHER."""
    char = name.startswith("$")
    source = column(value)
    if reading or char:
        source = F.rtrim(F.coalesce(source.cast("string"), F.lit("")))
    kind = "double" if reading and not char else "string"
    default = F.lit(None) if reading and not char else F.coalesce(source.cast("string"), F.lit("."))
    result = (F.lit(rules[...]) if ... in rules else default).cast(kind)
    for key, label in _validated_rules(rules, reading or char, kind == "string"):
        if isinstance(key, tuple):
            low, high = key
            valid = source.isNotNull()
            if low is not None:
                valid = valid & (source >= low)
            if high is not None:
                valid = valid & (source <= high)
        else:
            valid = source.eqNullSafe(F.lit(key))
        result = F.when(valid, F.lit(label).cast(kind)).otherwise(result)
    return result


def put(value, fmt, *, rules=None):
    """Format a Column or literal. Supply rules for a custom VALUE mapping."""
    name = fmt.strip().upper()
    if rules is not None:
        return _custom(value, name, rules, False)
    if name.startswith(("HEX", "$HEX")):
        return _hex_put(value, name)
    family, width, decimals = _parse(name, False)
    if family.startswith("$"):
        return F.rpad(F.coalesce(column(value).cast("string"), F.lit("")), width, " ")
    v = number(value)
    if family in _DATES:
        days = F.when(v.between(-2147483648, 2147483647), v.cast("int"))
        result = F.upper(F.date_format(F.date_add(F.lit(_EPOCH).cast("date"), days), _DATES[family][1]))
    elif family == "COMMA":
        result = F.format_number(v, decimals)
    else:
        fill = f"0{width}" if family == "Z" else ""
        result = F.format_string(f"%{fill}.{decimals}f", v)
    return (F.when(v.isNull(), F.lit(".".rjust(width)))
            .when(F.length(result) <= width, F.lpad(result, width, " "))
            .otherwise(F.lit("*" * width)))


def input(value, fmt, *, rules=None):
    """Parse a constant informat. Invalid numeric and date values become NULL."""
    name = fmt.strip().upper()
    if rules is not None:
        return _custom(value, name, rules, True)
    family, width, decimals = _parse(name, True)
    text = F.substring(column(value).cast("string"), 1, width)
    if family.startswith("$"):
        return F.rpad(F.coalesce(text, F.lit("")), width, " ")
    text = F.trim(text)
    if family in _DATES:
        parsed = F.try_to_timestamp(text, F.lit(_DATES[family][1]))
        return F.when(F.length(text) == width, F.datediff(parsed, F.lit(_EPOCH))).cast("double")
    if family == "COMMA":
        text = F.translate(text, ", $", "")
    numeric = text.rlike(r"^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$")
    value = F.when(numeric, text.cast("double"))
    if decimals:
        return F.when(text.rlike("[.eE]"), value).otherwise(value / (10.0 ** decimals))
    return value
