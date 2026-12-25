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

from numbers import Real

from pyspark.sql import functions as F

from ._columns import char_pad, column, number
from .dataframe import finite
from .checksums import put as _hex_put
from .format_registry import CLOCK, STAMP, LOCALES, DATES, parse as _parse, date_rules, validate_options
from .native_numeric import best

_EPOCH = "1960-01-01"
_MONTHS = "JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split()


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

        bounds = "[]"
        if isinstance(key, tuple):
            if len(key) not in (2, 3) or len(key) == 3 and key[2] not in ("[]", "[)", "(]", "()"):
                raise ValueError("Use (low, high) or (low, high, bounds)")
            if len(key) == 3:
                bounds = key[2]
            low, high = (endpoint(v) if v is not None else None for v in key[:2])
            if low is not None and high is not None and (low > high or low == high and bounds != "[]"):
                raise ValueError("Reversed format range")
            key = (low, high, bounds)
        else:
            key = low = high = endpoint(key)
        for start, stop, prior in ranges:
            if low is not None and stop is not None and (stop < low or stop == low and (prior[1] == ")" or bounds[0] == "(")):
                continue
            if high is not None and start is not None and (high < start or high == start and (bounds[1] == ")" or prior[0] == "(")):
                continue
            raise ValueError("Overlapping format ranges")
        ranges.append((low, high, bounds))
        yield key, label


def _custom(value, name, rules, reading):
    """Map exact keys or (low, high[, bounds]) pairs. Default bounds are []."""
    char = name.startswith("$")
    source = column(value)
    if reading or char:
        source = F.rtrim(F.coalesce(source.cast("string"), F.lit("")))
    kind = "double" if reading and not char else "string"
    default = F.lit(None) if reading and not char else F.coalesce(source.cast("string"), F.lit("."))
    result = (F.lit(rules[...]) if ... in rules else default).cast(kind)
    for key, label in _validated_rules(rules, reading or char, kind == "string"):
        if isinstance(key, tuple):
            low, high, bounds = key
            valid = source.isNotNull()
            if low is not None:
                valid = valid & ((source >= low) if bounds[0] == "[" else (source > low))
            if high is not None:
                valid = valid & ((source <= high) if bounds[1] == "]" else (source < high))
        else:
            valid = source.eqNullSafe(F.lit(key))
        result = F.when(valid, F.lit(label).cast(kind)).otherwise(result)
    return result


def _clock(v, family, width, decimals):
    scale = 10**decimals
    scaled = F.round(v * scale)
    ticks = F.when(F.abs(scaled) < 2**63 * 1.0, scaled.cast("long"))
    clock = F.pmod(ticks, F.lit(86400 * scale)) if family == "DATETIME" else F.abs(ticks)
    seconds = F.floor(clock / scale)
    h = F.floor(seconds / 3600)
    m = F.floor(seconds / 60) % 60
    s = seconds % 60
    if family == "DATETIME":
        day = F.date_add(F.lit(_EPOCH).cast("date"), F.floor(ticks / (86400 * scale)).cast("int"))
        year = "yyyy" if width - (decimals + 1 if decimals else 0) >= 18 else "yy"
        text = F.concat(F.upper(F.date_format(day, "ddMMM" + year)), F.format_string(":%02d:%02d:%02d", h, m, s))
    else:
        sign = F.when(v < 0, "-").otherwise("")
        part = (F.format_string("%d:%02d:%02d", h, m, s) if width >= 7 else
                F.format_string("%d:%02d", h, m) if width >= 4 else h.cast("string"))
        text = F.concat(sign, part)
    if decimals:
        text = F.concat(text, F.format_string(f".%0{decimals}d", clock % scale))
    return F.when(ticks.isNotNull(), text).otherwise(F.lit("*" * width))


def _read_date(text, family, width, datestyle, yearcutoff):
    validate_options(datestyle, yearcutoff)
    raw = F.upper(text)
    if family == "ANYDTDTE":
        raw = F.regexp_replace(raw, r"[T :][0-9]{1,2}:[0-9]{2}.*$", "")
    # Each rule emits an ISO candidate. Invalid calendar dates fall through.
    def candidate(rule):
        pattern, replacement = rule
        return F.when(raw.rlike(pattern), F.regexp_replace(raw, pattern, replacement))

    def parse_candidate(iso):
        parts = F.split(iso, "-")
        yr = F.get(parts, 0)
        year = F.when(F.length(yr) == 2, yearcutoff + F.pmod(yr.cast("int") - yearcutoff, F.lit(100))).otherwise(yr.cast("int"))
        mo = F.get(parts, 1)
        month = F.when(F.length(mo) == 3, F.call_function("array_position", F.array(*map(F.lit, _MONTHS)), mo)).otherwise(mo.cast("int"))
        normalized = F.concat_ws("-", year, month, F.get(parts, 2))
        return F.try_to_timestamp(normalized, F.lit("yyyy-M-d"))
    # Bind each candidate once. Inlining all regexes at every reference to
    # year/month/day can exceed the JVM method size limit in a WHERE clause.
    candidates = F.array(*(candidate(r) for r in date_rules(family, width, datestyle)))
    parsed = F.get(F.array_compact(F.transform(candidates, parse_candidate)), 0)
    return F.datediff(parsed, F.lit(_EPOCH)).cast("double")


def _read_clock(text, family, cutoff):
    raw = F.upper(text)
    base = F.lit(0)
    if family == "DATETIME":
        base = _read_date(F.regexp_extract(raw, STAMP, 1), "DATE", 9, "MDY", cutoff) * 86400
        raw = F.regexp_extract(raw, STAMP, 2)
    def part(i):
        return F.regexp_extract(raw, CLOCK, i)
    hour, meridian = F.when(part(2) != "", part(2)).cast("int"), part(5)
    valid = raw.rlike(CLOCK) & ((meridian == "") | hour.between(1, 12))
    hours = F.when(meridian == "", hour).otherwise(hour % 12 + F.when(meridian == "PM", 12).otherwise(0))
    seconds = F.when(part(4) == "", 0.0).otherwise(part(4).cast("double"))
    return F.when(valid, base + F.when(part(1) == "-", -1).otherwise(1) *
                  (hours * 3600.0 + F.when(part(3) != "", part(3)).cast("int") * 60 + seconds))


def varying(value, length, width):
    """Return a variable-length field for a PUT record, measured in UTF-8 bytes."""
    if type(width) is not int or not 1 <= width <= 32767:
        raise ValueError("Invalid $VARYING width")
    size = F.least(F.lit(width), F.greatest(F.lit(0), number(length))).cast("int")
    padded = F.rpad(F.coalesce(column(value), F.lit("")), width, " ")
    return F.decode(F.encode(padded, "UTF-8").substr(F.lit(1), size), "UTF-8")


def _numeric_field(v, result, width):
    return (F.when(v.isNull(), F.lit(".".rjust(width)))
            .when(F.length(result) <= width, F.lpad(result, width, " "))
            .otherwise(F.lit("*" * width)))


def put_native_date(day, pattern, width):
    """Format a Spark DATE using the same SAS width and missing-value rules."""
    return _numeric_field(day, F.upper(F.date_format(day, pattern.replace("#", "'M'"))), width)


def put_date(value, pattern, width):
    """Use a compile-time date pattern without the general format registry."""
    v = number(value)
    days = F.when(v.between(-2147483648, 2147483647), v.cast("int"))
    day = F.date_add(F.lit(_EPOCH).cast("date"), days)
    return _numeric_field(v, F.upper(F.date_format(day, pattern.replace("#", "'M'"))), width)


def put(value, fmt, *, rules=None, locale="en_US"):
    """Format a Column or literal. Supply rules for a custom VALUE mapping."""
    name = fmt.strip().upper()
    if rules is not None:
        return _custom(value, name, rules, False)
    if name.startswith(("HEX", "$HEX")):
        return _hex_put(value, name)
    family, width, decimals = _parse(name, False)
    if family.startswith("$"):
        text = F.coalesce(column(value).cast("string"), F.lit(""))
        return char_pad(F.upper(text) if family == "$UPCASE" else text, width)
    if family in DATES:
        return put_date(value, DATES[family][width], width)
    v = number(value)
    if family == "WORDDATE":
        days = F.when(v.between(-2147483648, 2147483647), v.cast("int"))
        day = F.date_add(F.lit(_EPOCH).cast("date"), days)
        tail = " d, yyyy" if width >= 12 else ""
        full = F.date_format(day, "MMMM" + tail)
        result = F.when(F.length(full) <= width, full).otherwise(F.date_format(day, "MMM" + tail))
    elif family in ("DATETIME", "TIME"):
        result = _clock(v, family, width, decimals)
    elif family == "BEST":
        # best already handles missing values and field overflow.
        return F.lpad(best(v, width), width, " ")
    elif family == "NLMNY":
        if locale not in LOCALES:
            raise ValueError("Unsupported NLMNY locale")
        prefix, suffix, group, point = LOCALES[locale]
        amount = F.translate(F.format_string(f"%,.{decimals}f", F.abs(v)), ",.", group + point)
        result = F.concat(F.when(v < 0, "-").otherwise(""), F.lit(prefix), amount, F.lit(suffix))
    elif family in ("COMMA", "COMMAX", "DOLLAR"):
        result = F.format_string(f"%,.{decimals}f", v)
        if family == "COMMAX":
            result = F.translate(result, ",.", ".,")
        if family == "DOLLAR":
            result = F.concat(F.when(v < 0, "-$").otherwise("$"), F.format_string(f"%,.{decimals}f", F.abs(v)))
    elif family == "PERCENT":
        # Round before shifting the decimal point to avoid binary multiplication at ties.
        raw = F.format_string(f"%.{decimals+2}f%%", F.abs(v))
        shifted = F.regexp_replace(raw, "^([0-9]+)[.]([0-9]{2})", "$1$2" + ("." if decimals else ""))
        magnitude = F.regexp_replace(shifted, "^0+(?=[0-9])", "")
        result = F.when(v < 0, F.concat(F.lit("("), F.lpad(magnitude, width-2, " "), F.lit(")"))).otherwise(magnitude)
        result = F.when(F.length(magnitude) + F.when(v < 0, 2).otherwise(0) > width, "*" * width).otherwise(result)
    else:
        fill = f"0{width}" if family == "Z" else ""
        result = F.format_string(f"%{fill}.{decimals}f", v)
    return _numeric_field(v, result, width)


def input(value, fmt, *, rules=None, datestyle="MDY", yearcutoff=1926):
    """Parse a constant informat. Invalid numeric and date values become NULL."""
    name = fmt.strip().upper()
    if rules is not None:
        return _custom(value, name, rules, True)
    family, width, decimals = _parse(name, True)
    if family.startswith("$"):
        # Read the byte field before shifting leading blanks. $CHARw.
        # preserves the original alignment and treats a period as data.
        field = char_pad(value, width)
        if family == "$":
            text = F.trim(field)
            return char_pad(F.when(text != ".", text), width)
        return field
    text = F.substring(column(value).cast("string"), 1, width)
    text = F.trim(text)
    if family in DATES or family == "ANYDTDTE":
        return _read_date(text, family, width, datestyle, yearcutoff)
    if family in ("TIME", "DATETIME"):
        return _read_clock(text, family, yearcutoff)
    if family in ("COMMA", "COMMAX", "DOLLAR", "PERCENT"):
        if family == "COMMAX":
            text = F.translate(text, ",.", ".,")
        if family == "PERCENT":
            scale = F.when(text.rlike("%[ ]*[)]?$"), 100.0).otherwise(1.0)
            text = F.regexp_replace(text, "%[ ]*(?=[)]?$)", "")
        text = F.translate(text, ", $", "")
        text = F.regexp_replace(text, "^[(](.*)[)]$", "-$1")
        text = F.regexp_replace(text, "(?<=[0-9])-(?=[0-9])", "")
    numeric = text.rlike(r"^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$")
    value = F.when(numeric, text.cast("double"))
    if decimals:
        value = F.when(text.rlike("[.eE]"), value).otherwise(value / (10.0 ** decimals))
    return finite(value / scale if family == "PERCENT" else value)
