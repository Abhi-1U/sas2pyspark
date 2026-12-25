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

"""SAS functions callable with Spark columns or Python literals.

Python literals and Column objects are accepted. Use pyspark.sql.functions.col
to pass a column by name. Ordinary numeric missing values use Spark NULL.
"""

import builtins
import re
import sys

from pyspark.sql import Column, functions as F

from ._columns import column as _column, number as _number, char_pad, decode_slice as _decode_slice
from .checksums import fixed_bytes, hex, hexw, md5, sha1, sha224, sha256, sha256_hex, sha384, sha512
from .formats import varying, input, put, put_date, put_native_date
from .native_numeric import best as _best, mod, modz, mod_integer
from . import dynamic_formats as _dynamic, financial as _financial, randoms as _randoms
from .dynamic_formats import vname, vlabel
from .intervals import intck, intnx
from .native_intervals import (
    native_intck_ntz, native_intnx_ntz, clock_periods_ntz,
    native_intck, native_intnx, month_periods, day_periods, clock_periods,
    submonth_periods, weekday_periods, iso_periods, retail_periods,
)
from ._scalar import PUBLIC as _PUBLIC, register_sql, strict_errors
from . import calendar as _calendar, characters as _characters, numeric as _numeric, prx as _prx
from .prx import prxparse
from .characters import findc as scalar_findc
from .native_text import (propcase, propcase as kpropcase, translate, translate as ktranslate,
                          repeat, verify, indexc, findc, indexw, findw, count, countc)
from .calendar import macro_date
from .native_calendar import yyq, datejul, juldate, juldate7, week, datdif, yrdif, nwkdom, holiday
from .dataframe import (
    datetime_ntz_frame, spark_timestamp_ntz, shift_datetime_ntz, elapsed_seconds_ntz,
    date_frame, datetime_frame, sas_days, sas_seconds, spark_date, spark_timestamp,
    timestamp_date, shift_timestamp_months, shift_date, shift_datetime,
    elapsed_seconds, clock_seconds, with_calendar_state, do_calendar_fold,
    align_column_schema, array_index, assert_unique, do_conditional, do_final, do_fold, do_rows,
    do_sequence, finite, summary_percentile, summary_variance, with_running_state,
    with_row_counter, with_global_rank, rank_strategies,
)
from .session import macro_items, macro_tables


_ALIASES = {"tzonoff": "tzoneoff", "tzonue2s": "tzoneu2s"}


def __getattr__(name):
    try:
        return _PUBLIC[_ALIASES.get(name, name)]
    except KeyError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None


def __dir__():
    return sorted(set(globals()) | _PUBLIC.keys() | _ALIASES.keys())


def _text(value):
    return F.coalesce(_column(value).cast("string"), F.lit(""))


def declared_input(frame, names, qualifier=None):
    """Keep the compiled column set and order without changing physical types."""
    actual = frame.columns
    if actual == names:
        return frame
    fields = {name.lower(): name for name in actual}
    if len(fields) != len(actual):
        raise ValueError("Ambiguous column names in SAS input")
    missing = [name for name in names if name.lower() not in fields]
    if missing:
        raise ValueError(f"Missing declared SAS input columns: {missing}")
    projected = frame.select(*(F.col("`" + fields[name.lower()].replace("`", "``") + "`").alias(name)
                               for name in names))
    # A projection with aliases loses the qualifier of a catalog table.
    return projected.alias(qualifier) if qualifier else projected


def _numbers(values):
    if not values:
        raise ValueError("At least one numeric argument is required")
    return [_number(item) for item in values]


def text_eq(left, right):
    """Compare SAS character values ignoring trailing blanks."""
    return F.rtrim(_text(left)) == F.rtrim(_text(right))


def prefix_compare(left, right, op):
    """SAS colon modifier compares through the shorter operand's byte length."""
    a, b = F.encode(_text(left), "UTF-8"), F.encode(_text(right), "UTF-8")
    size = F.least(F.length(a), F.length(b))
    x, y = a.substr(F.lit(1), size), b.substr(F.lit(1), size)
    if op in ("=", "^="):
        equal = (size > 0) & (x == y)
        return equal if op == "=" else ~equal
    if op == "<":
        return x < y
    if op == "<=":
        return x <= y
    if op == ">":
        return x > y
    if op == ">=":
        return x >= y
    raise ValueError(f"Unknown SAS prefix comparison {op}")


def missing(value, *, character=None):
    """Test for ordinary numeric missing or an all-blank character value."""
    if character is not None:
        return F.rtrim(_text(value)) == "" if character else _column(value).isNull()
    value = _column(value)
    return value.isNull() | ((F.call_function("typeof", value) == "string") & (F.rtrim(_text(value)) == ""))


def n(*values):
    return _count(_numbers(values), lambda col: col.isNotNull())


def nmiss(*values):
    return _count(_numbers(values), lambda col: col.isNull())


def _count(columns, predicate):
    return F.aggregate(F.array(*columns), F.lit(0), lambda total, col: total + predicate(col).cast("int"))


def sum(*values):
    """Sum arguments in order, skipping ordinary missing values."""
    return F.aggregate(
        F.array(*_numbers(values)), F.lit(None).cast("double"),
        lambda total, value: F.when(value.isNull(), total).otherwise(F.coalesce(total, F.lit(0.0)) + value),
        # Finish once. Turning an overflowing partial sum into null inside
        # the fold would restart it on the next nonmissing argument.
        finite,
    )


def mean(*values):
    columns = _numbers(values)
    return F.try_divide(sum(*columns), n(*columns))


def min(*values):
    columns = _numbers(values)
    return columns[0] if len(columns) == 1 else F.least(*columns)


def max(*values):
    columns = _numbers(values)
    return columns[0] if len(columns) == 1 else F.greatest(*columns)


def range(*values):
    return finite(max(*values) - min(*values))


def coalesce(*values):
    return F.coalesce(*_numbers(values))


def coalescec(*values):
    if not values:
        raise ValueError("At least one character argument is required")
    texts = [_text(value) for value in values]
    return F.coalesce(*(F.when(F.rtrim(text) != "", text) for text in texts), F.lit(""))


def _cat_field(kind, value):
    # Numeric BEST12. is already unpadded and never blank. Keep the CATX
    # blank check inside the character branch so Spark can fold it away.
    if not isinstance(value, Column) and value is not None and not isinstance(value, str):
        return _best(value)
    text = _text(value)
    if kind == "catt":
        text = F.rtrim(text)
    elif kind in ("cats", "catx"):
        text = F.trim(text)
        if kind == "catx":
            text = F.when(text != "", text)
    if not isinstance(value, Column):
        return text
    dtype = F.call_function("typeof", value)
    numeric = dtype.isin("tinyint", "smallint", "int", "bigint", "float", "double") | dtype.startswith("decimal(")
    return F.when(numeric, _best(value)).otherwise(text)


def cat(*values, character_only=False):
    if character_only:
        return F.concat(*map(_text, values))
    return F.concat(*(_cat_field("cat", v) for v in values))


def cats(*values, character_only=False):
    if character_only:
        return F.concat(*map(strip, values))
    return F.concat(*(_cat_field("cats", v) for v in values))


def catt(*values, character_only=False):
    if character_only:
        return F.concat(*map(trimn, values))
    return F.concat(*(_cat_field("catt", v) for v in values))


def _catx_columns(delimiter, *values, character_only=False):
    if character_only:
        fields = [F.when(v != "", v) for v in map(strip, values)]
    else:
        fields = [_cat_field("catx", v) for v in values]
    return F.call_function("concat_ws", _text(delimiter), *fields)


def _checksum_message(delimiter, missing, values):
    if not values:
        raise ValueError("Supply at least one checksum field")
    if not isinstance(delimiter, str) or not delimiter or '"' in delimiter:
        raise ValueError("Use a nonempty literal delimiter without double quotes")
    if (not isinstance(missing, str) or not missing or missing.strip(" ") != missing
            or _characters._needs_quotes(missing, delimiter)):
        raise ValueError("Use a nonempty missing marker without padding, quotes, newlines or delimiters")
    return _characters.catx_missing(delimiter, missing, *values)


def catx(delimiter, *values, missing=None, character_only=False):
    """Use SAS CATX by default, or preserve missing positions with a literal marker.

    With missing=, quote literal markers, separators, double quotes and line breaks.
    """
    if missing is None:
        return _catx_columns(delimiter, *values, character_only=character_only)
    return _checksum_message(delimiter, missing, values)


def row_checksum(*values, delimiter="|", missing="<NULL>"):
    """Uppercase SHA-256 of the ordered, missing-aware CATX message."""
    return sha256_hex(_checksum_message(delimiter, missing, values))


def catq(modifiers, *values):
    # Only CATQ needs a Python kernel to quote fields after numeric conversion.
    args = []
    for value in values:
        args.append(value)
        if isinstance(value, Column):
            dtype = F.call_function("typeof", value)
            numeric = dtype.isin("tinyint", "smallint", "int", "bigint", "float", "double") | dtype.startswith("decimal(")
            args.append(numeric)
        else:
            args.append(False)
    return _characters.cat_typed("catq", modifiers, *args)


_OMITTED = object()


def ifn(test, when_true, when_false, when_missing=_OMITTED):
    test = _number(test)
    return F.when(test.isNull(), _number(when_false if when_missing is _OMITTED else when_missing)).when(
        test != 0, _number(when_true)
    ).otherwise(_number(when_false))


def ifc(test, when_true, when_false, when_missing=_OMITTED):
    test = _number(test)
    return F.when(test.isNull(), _text(when_false if when_missing is _OMITTED else when_missing)).when(
        test != 0, _text(when_true)
    ).otherwise(_text(when_false))


def abs(value):
    return F.abs(_number(value))


def sign(value):
    return F.signum(_number(value))


def sqrt(value):
    number = _number(value)
    return F.when(number >= 0, F.sqrt(number))


def log(value):
    number = _number(value)
    return F.when(number > 0, F.log(number))


def log2(value):
    number = _number(value)
    return F.when(number > 0, F.log2(number))


def log10(value):
    number = _number(value)
    return F.when(number > 0, F.log10(number))


def log1px(value):
    number = _number(value)
    return F.when(number > -1, F.log1p(number))


def exp(value):
    result = F.exp(_number(value))
    return F.when(result < float("inf"), result)


def round_native(value, unit):
    """Choose a Spark scale once for driver parameters, preserving arbitrary units."""
    if isinstance(unit, (float, builtins.int)):
        if unit <= 0:
            return F.lit(None).cast("double")
        for scale in builtins.range(-15, 16):
            if unit == 10.0 ** -scale:
                return F.round(_number(value), scale)
    return round(value, unit)


def round(value, unit=1):
    """Round to a multiple of unit using the Lua Spark emitter's fuzz tolerance."""
    value, unit = _number(value), _number(unit)
    quotient = F.try_divide(F.abs(value), unit)
    reciprocal = F.try_divide(F.lit(1.0), unit)
    integer = F.round(reciprocal)
    multiple = F.round(quotient + F.least(F.lit(1e-6), quotient * 1e-12))
    decimal_unit = reciprocal.between(1, 9007199254740991) & (
        F.abs(reciprocal - integer) <= reciprocal * 1.7763568394002505e-15
    )
    magnitude = F.when(decimal_unit, F.try_divide(multiple, integer)).otherwise(multiple * unit)
    return F.when(unit > 0, F.when(quotient >= 2**53, value).otherwise(F.signum(value) * magnitude))


def roundz(value, unit=1):
    """Round to a multiple without fuzzing the input near half-multiples."""
    value, unit = _number(value), _number(unit)
    quotient = F.try_divide(F.abs(value), unit)
    return F.when(unit > 0, F.when(quotient >= 2**53, value).otherwise(
        F.signum(value) * F.bround(quotient) * unit
    ))


def intz(value):
    number = _number(value)
    return F.when(number >= 0, floorz(number)).otherwise(ceilz(number))


def _fuzz_integer(value):
    number = _number(value)
    nearest = F.round(number)
    return F.when(F.abs(number - nearest) <= 1e-12, nearest).otherwise(number)


def int(value):
    return intz(_fuzz_integer(value))


def ceilz(value):
    number = _number(value)
    return F.when(F.abs(number) >= 2**52, number).otherwise(F.ceil(number).cast("double"))


def floorz(value):
    number = _number(value)
    return F.when(F.abs(number) >= 2**52, number).otherwise(F.floor(number).cast("double"))


def ceil(value):
    return ceilz(_fuzz_integer(value))


def floor(value):
    return floorz(_fuzz_integer(value))


def trimn(value):
    return F.rtrim(_text(value))


def trim(value):
    text = trimn(value)
    return F.when(text == "", F.lit(" ")).otherwise(text)


def strip(value):
    return F.trim(_text(value))


def upcase(value):
    return F.upper(_text(value))


def lowcase(value):
    return F.lower(_text(value))


def _length_result(value, text_length):
    dtype = F.call_function("typeof", _column(value))
    numeric = dtype.isin("tinyint", "smallint", "int", "bigint", "float", "double") | dtype.startswith("decimal(")
    return F.when(numeric, F.lit(12)).otherwise(text_length)


def lengthn(value):
    return _length_result(value, F.length(F.encode(trimn(value), "UTF-8")))


def length(value):
    return F.greatest(F.lit(1), lengthn(value))


def lengthc(value, *, width=None):
    length = _column(width) if width is not None else F.greatest(F.lit(1), F.length(F.encode(_text(value), "UTF-8")))
    return _length_result(value, length)


def lengthm(value, width=None):
    return lengthc(value, width=width)


def compbl(value):
    return F.regexp_replace(_text(value), " +", " ")


def index(value, excerpt):
    """Return a one-based UTF-8 byte position, or zero."""
    value, excerpt = _text(value), _text(excerpt)
    needle = F.when(excerpt == "", F.lit(" ")).otherwise(excerpt)
    position = F.call_function("instr", value, needle)
    prefix = F.call_function("substring", value, F.lit(1), position - 1)
    return F.when(position > 0, F.length(F.encode(prefix, "UTF-8")) + 1).otherwise(0)


def _sas_date(value):
    number = _number(value)
    bounded = F.when(number.between(-1_000_000_000, 1_000_000_000), number.cast("int"))
    return F.date_add(F.lit("1960-01-01").cast("date"), bounded)


def _sas_days(value):
    return F.datediff(value, F.lit("1960-01-01").cast("date")).cast("double")


def today():
    return _sas_days(F.current_date())


date = today


def mdy(month, day, year, *, yearcutoff=1920):
    """Build a SAS date; invalid calendar dates return ordinary missing."""
    month, day, year = map(_number, (month, day, year))
    short_year = yearcutoff + F.pmod(year - yearcutoff, F.lit(100))
    expanded = F.when(year.between(0, 99), short_year).otherwise(year)
    valid = (
        month.between(1, 12) & day.between(1, 31) & year.between(0, 9999)
        & (month == F.floor(month)) & (day == F.floor(day)) & (year == F.floor(year))
    )
    first = F.make_date(F.when(valid, expanded.cast("int")), F.when(valid, month.cast("int")), F.lit(1))
    return _sas_days(F.when(day <= F.dayofmonth(F.last_day(first)), F.date_add(first, (day - 1).cast("int"))))


def year(value):
    return F.year(_sas_date(value))


def month(value):
    return F.month(_sas_date(value))


def day(value):
    return F.dayofmonth(_sas_date(value))


def qtr(value):
    return F.quarter(_sas_date(value))


def weekday(value):
    return F.dayofweek(_sas_date(value))


def hms(hour, minute, second):
    return _number(hour) * 3600 + _number(minute) * 60 + _number(second)


def dhms(date, hour, minute, second):
    return _number(date) * 86400 + hms(hour, minute, second)


def datepart(value):
    return floorz(_number(value) / 86400)


def timepart(value):
    return F.pmod(_number(value), F.lit(86400.0))


def hour(value):
    return floorz(timepart(value) / 3600)


def minute(value):
    return floorz(F.pmod(_number(value), F.lit(3600.0)) / 60)


def second(value):
    return F.pmod(_number(value), F.lit(60.0))


def rounde(value, unit=1):
    """Round to the nearest multiple with fuzzed half-to-even ties."""
    value, unit = _number(value), _number(unit)
    quotient = F.try_divide(F.abs(value), unit)
    lower = F.floor(quotient).cast("double")
    tolerance = F.least(F.lit(1e-6), quotient * 1e-12)
    tie = F.abs(quotient - lower - 0.5) <= tolerance
    multiple = F.when(tie, lower + F.pmod(lower, F.lit(2.0))).otherwise(F.round(quotient))
    reciprocal = F.try_divide(F.lit(1.0), unit)
    integer = F.round(reciprocal)
    decimal_unit = reciprocal.between(1, 9007199254740991) & (
        F.abs(reciprocal - integer) <= reciprocal * 1.7763568394002505e-15
    )
    magnitude = F.when(decimal_unit, F.try_divide(multiple, integer)).otherwise(multiple * unit)
    return F.when(unit > 0, F.when(quotient >= 2**53, value).otherwise(F.signum(value) * magnitude))



def pad_group(value, width):
    """Restore SAS character width after grouping without truncating long keys."""
    return F.when(F.length(value) < width, F.rpad(value, width, " ")).otherwise(value)


def datetime():
    """Local wall-clock seconds since 1960-01-01 in the Spark session zone."""
    now = F.localtimestamp()
    days = _sas_days(now.cast("date"))
    return dhms(days, F.hour(now), F.minute(now), F.date_part(F.lit("SECOND"), now))


def time():
    return timepart(datetime())


def cmiss(*values):
    if not values:
        raise ValueError("CMISS requires at least one argument")
    return builtins.sum(missing(v).cast("int") for v in values)


def _array_moment(items, finish):
    """Evaluate Welford's recurrence over an array of nonmissing doubles."""
    zero = F.struct(F.lit(0).alias("n"), F.lit(0.0).alias("avg"), F.lit(0.0).alias("m2"))

    def update(state, x):
        count = state.n + 1
        delta = x - state.avg
        avg = state.avg + delta / count
        return F.struct(count.alias("n"), avg.alias("avg"), (state.m2 + delta * (x - avg)).alias("m2"))

    return F.aggregate(items, zero, update, finish)


def _moment(values, finish):
    return _array_moment(F.array_compact(F.array(*_numbers(values))), finish)


def array_variance(items):
    return _array_moment(items, lambda s: F.when(s.n > 1, s.m2 / (s.n - 1)))


def var(*values):
    return array_variance(F.array_compact(F.array(*_numbers(values))))


def css(*values):
    return _moment(values, lambda s: F.when(s.n > 0, s.m2))


def cv(*values):
    return _moment(values, lambda s: F.when((s.n > 1) & (s.avg != 0),
                                           100 * F.sqrt(s.m2 / (s.n - 1)) / s.avg))


def std(*values):
    return F.sqrt(var(*values))


def _sorted(values):
    return F.array_sort(F.array_compact(F.array(*_numbers(values))))


def array_median(items):
    items = F.array_sort(items)
    length = F.size(items)
    lower = F.get(items, F.floor((length - 1) / 2).cast("int"))
    upper = F.get(items, F.floor(length / 2).cast("int"))
    return F.when(lower == upper, lower).otherwise(lower / 2 + upper / 2)


def median(*values):
    return array_median(F.array_compact(F.array(*_numbers(values))))


def _rank(rank, values, descending):
    items = _sorted(values)
    k = _number(rank)
    valid = k.between(1, F.size(items)) & (k == F.floor(k))
    index = F.size(items) - k if descending else k - 1
    return F.get(items, F.when(valid, index.cast("int")))


def largest(rank, *values):
    return _rank(rank, values, True)


def smallest(rank, *values):
    return _rank(rank, values, False)


def class_position(value, family, start=1):
    """ANY/NOT functions return a 1-based byte offset, even after UTF-8 text."""
    # Map each byte to one code point before indexing or reversing the source.
    data = F.decode(F.encode(_text(value), "UTF-8"), "ISO-8859-1")
    members = _characters._CLASSES[family[3:]]
    prefix = "[^" if family.startswith("not") else "["
    pattern = prefix + "".join(f"\\x{ord(c):02x}" for c in members) + "]"
    if not isinstance(start, Column) and start == 1:
        return F.regexp_instr(data, F.lit(pattern))
    pos = F.when(_number(start).between(-2147483647, 2147483647), _number(start).cast("int"))
    limit = F.least(-pos, F.length(data))
    search = F.when(pos < 0, F.reverse(data.substr(F.lit(1), limit))).otherwise(
        F.call_function("substring", data, pos)
    )
    match = F.regexp_instr(search, F.lit(pattern))
    return (F.when(_number(start).isNull(), F.lit(None).cast("double"))
            .when((pos == 0) | (match == 0), 0)
            .when(pos < 0, limit - match + 1).otherwise(match + pos - 1))


def _align(value, width, right):
    source = _text(value)
    trimmed = F.rtrim(source) if right else F.ltrim(source)
    size = F.octet_length(source) if width is None else _column(width).cast("int")
    pad = F.call_function("space", F.greatest(size - F.octet_length(trimmed), F.lit(0)))
    return F.concat(pad, trimmed) if right else F.concat(trimmed, pad)


def left(value, width=None):
    return _align(value, width, False)


def right(value, width=None):
    return _align(value, width, True)


def klength(value):
    return F.greatest(F.lit(1), F.length(F.rtrim(_text(value))))


def klengthb(value):
    return F.greatest(F.lit(1), F.octet_length(F.rtrim(_text(value))))


def ksubstr(value, start, count=None):
    source = _text(value)
    start = _number(start)
    pos = start.cast("int")
    if count is None:
        result = F.call_function("substring", source, pos)
    else:
        count = _number(count)
        width = F.least(F.greatest(count, F.lit(0.0)), F.length(source)).cast("int")
        result = F.when(count.isNotNull(), source.substr(pos, width))
    return (F.when(start.isNull(), F.lit(None).cast("string"))
            .when(~start.between(1, 2147483647), F.lit("")).otherwise(result))


def kindex(value, target):
    target = _text(target)
    return F.call_function("instr", _text(value), F.when(target == "", " ").otherwise(target))


def _unicode_member_position(value, members, negate):
    source = _text(value)
    chars = F.concat(*map(_text, members))
    length = F.length(source)
    positions = F.when(length > 0, F.sequence(F.lit(1), length)).otherwise(F.array().cast("array<int>"))

    def matches(pos):
        found = F.call_function("instr", chars, source.substr(pos, F.lit(1))) > 0
        return ~found if negate else found

    return F.coalesce(F.get(F.filter(positions, matches), 0), F.lit(0))


def kindexc(value, *members):
    return _unicode_member_position(value, members, False)


def kverify(value, *members):
    return _unicode_member_position(value, members, True)


def reverse(value, width=None):
    source = _text(value)
    if width is not None:
        source = F.concat(source, F.call_function("space", F.greatest(_column(width).cast("int") - F.octet_length(source), F.lit(0))))
    return F.reverse(source)


def tranwrd(value, target, replacement):
    source, needle, repl = map(_text, (value, target, replacement))
    repl = F.when(repl == "", F.lit(" ")).otherwise(repl)
    return F.when(needle == "", source).otherwise(F.replace(source, needle, repl))


def transtrn(value, target, replacement):
    return F.replace(_text(value), _text(target), _text(replacement))


def find(value, target, third=None, fourth=None):
    if fourth is None and (third is None or isinstance(third, str)):
        flags = _characters._flags(third)
        if not set(flags) - set("it"):
            source, needle = _text(value), _text(target)
            if "t" in flags:
                source, needle = F.rtrim(source), F.rtrim(needle)
            if "i" in flags:
                # SAS byte-level case folding leaves non-ASCII bytes unchanged.
                upper = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                source = F.translate(source, upper, upper.lower())
                needle = F.translate(needle, upper, upper.lower())
            return F.when(needle == "", F.lit(0)).otherwise(index(source, needle))
    return _characters.find(value, target, third, fourth)


def _word_parts(value, delimiters, modifiers, *, unicode=False):
    if not isinstance(delimiters, str) or not isinstance(modifiers, str):
        return None
    flags = _characters._flags(modifiers)
    if (set(flags) - _characters._MODIFIERS.keys() - set("imok")
            or (unicode and "i" in flags) or (not unicode and not delimiters.isascii())):
        return None
    members = _characters._members(delimiters, flags, "m")
    if "i" in flags:
        members |= {s for c in members for s in (c.upper(), c.lower())}
    if not members or not unicode and not all(c.isascii() for c in members):
        return None
    prefix = "[^" if "k" in flags else "["
    pattern = prefix + "".join(f"\\x{{{ord(c):x}}}" for c in sorted(members)) + "]"
    parts = F.split(_text(value), pattern, -1)
    return parts if "m" in flags else F.filter(parts, lambda w: w != "")


def countw(value, delimiters=_characters._DELIMITERS, modifiers=""):
    parts = _word_parts(value, delimiters, modifiers)
    if parts is None:
        return _characters.countw(value, delimiters, modifiers)
    return F.size(parts)


def _word_at(parts, count):
    n = _number(count)
    pos = F.when(n.between(-2147483647, 2147483647), n.cast("int"))
    return _text(F.try_element_at(parts, F.when(pos != 0, pos)))


def scan(value, count, delimiters=_characters._DELIMITERS, modifiers=""):
    parts = _word_parts(value, delimiters, modifiers)
    return (_characters.scan(value, count, delimiters, modifiers)
            if parts is None else _word_at(parts, count))


def kscan(value, count, delimiters=_characters._DELIMITERS, modifiers=""):
    parts = _word_parts(value, delimiters, modifiers, unicode=True)
    return (_characters.kscan(value, count, delimiters, modifiers)
            if parts is None else _word_at(parts, count))


def native_divide(numerator, denominator):
    return finite(F.try_divide(_number(numerator), _number(denominator)))


def native_fuzz(value):
    value = _number(value)
    nearest = F.bround(value)
    return finite(F.when(F.abs(value - nearest) <= 1e-12, nearest).otherwise(value))


def native_compfuzz(left, right, tolerance=1024, scale=None):
    left, right, tolerance = map(_number, (left, right, tolerance))
    scale = F.greatest(F.abs(left), F.abs(right)) if scale is None else F.abs(_number(scale))
    epsilon = sys.float_info.epsilon
    valid = (tolerance >= 0) & (tolerance < 1 / epsilon) & left.isNotNull() & right.isNotNull() & scale.isNotNull()
    tol = F.when(tolerance >= 1, tolerance * epsilon).otherwise(tolerance)
    result = F.when(F.abs(left - right) <= tol * scale, 0.0).when(left < right, -1.0).otherwise(1.0)
    return F.when(valid, result)


def native_npv(rate, frequency, *flows):
    rate, frequency = _number(rate) / 100.0, _number(frequency)
    growth = F.when(frequency == 0, rate).otherwise(F.try_divide(F.log1p(rate), frequency))
    discount = F.exp(-growth)
    values = F.array(*[F.coalesce(_number(flow), F.lit(0.0)) for flow in reversed(flows)])
    result = F.aggregate(values, F.lit(0.0), lambda total, value: total * discount + value)
    return F.when(frequency >= 0, finite(result))


def native_compound(present, future, rate, periods):
    present, future, rate, periods = map(_number, (present, future, rate, periods))
    unknowns = builtins.sum(x.isNull().cast("int") for x in (present, future, rate, periods))
    valid = (unknowns == 1) & (rate >= 0)
    for value in (present, future, periods):
        valid &= value.isNull() | (value >= 0)
    log_rate = F.log1p(rate)
    growth = finite(F.exp(periods * log_rate))
    result = (F.when(periods.isNull(), F.try_divide(F.log(F.try_divide(future, present)), log_rate))
              .when(present.isNull(), F.try_divide(future, growth))
              .otherwise(present * growth))
    return F.when(valid, finite(result))


def native_annuity(amount, payment, rate, periods, *, saving=False):
    amount, payment, rate, periods = map(_number, (amount, payment, rate, periods))
    unknowns = builtins.sum(x.isNull().cast("int") for x in (amount, payment, periods))
    log_rate = F.log1p(rate)
    ratio = F.try_divide(amount, payment)
    if saving:
        factor = F.try_divide(F.expm1(periods * log_rate), -F.expm1(-log_rate))
        duration = F.try_divide(F.log1p(F.try_divide(ratio * rate, 1 + rate)), log_rate)
    else:
        factor = F.try_divide(-F.expm1(-periods * log_rate), F.expm1(log_rate))
        duration = F.try_divide(-F.log1p(-ratio * rate), log_rate)
    factor = F.when(rate == 0, periods).otherwise(finite(factor))
    duration = F.when(rate == 0, ratio).otherwise(duration)
    result = (F.when(periods.isNull(), duration).when(amount.isNull(), payment * factor)
              .otherwise(F.try_divide(amount, factor)))
    return F.when((unknowns == 1) & (rate > -1), finite(result))


def literal_constant(*args):
    """Resolve a validated SAS CONSTANT call once on the driver."""
    try:
        result = _numeric.constant.__wrapped__(*args)
    except (ArithmeticError, TypeError, ValueError):
        result = None
    return F.lit(result).cast("double")


def compress(value, characters=" ", modifiers=""):
    if isinstance(characters, str) and isinstance(modifiers, str) and characters.isascii():
        flags = _characters._flags(modifiers)
        if not set(flags) - _characters._MODIFIERS.keys() - set("ko"):
            members = _characters._members(characters, flags, "")
            if all(char.isascii() for char in members):
                if not members:
                    return F.lit("") if "k" in flags else _text(value)
                pattern = "[" + ("^" if "k" in flags else "") + "".join(
                    f"\\x{ord(c):02x}" for c in sorted(members)) + "]"
                return F.regexp_replace(_text(value), pattern, "")
    return _characters.compress(value, characters, modifiers)


def kcompress(value, characters=" ", modifiers=""):
    if isinstance(characters, str) and isinstance(modifiers, str):
        flags = _characters._flags(modifiers)
        if not set(flags) - _characters._MODIFIERS.keys() - set("ko"):
            members = _characters._members(characters, flags, "")
            if not members:
                return F.lit("") if "k" in flags else _text(value)
            pattern = "[" + ("^" if "k" in flags else "") + "".join(
                f"\\x{{{ord(c):x}}}" for c in sorted(members)) + "]"
            return F.regexp_replace(_text(value), pattern, "")
    return _characters.kcompress(value, characters, modifiers)


def substr(value, start, length=None):
    source = _text(value)
    raw = F.encode(source, "UTF-8")
    pos = _number(start)
    count = _number(length)
    size = F.length(raw)
    n = F.when(count.between(1, size), count.cast("int")).otherwise(size)
    pos = F.when(pos.between(1, size), pos.cast("int"))
    part = F.call_function("substring", raw, pos, n)
    return _text(F.when(size == F.length(source), part.cast("string")).otherwise(_decode_slice(part)))


def char_fit(value, width):
    source = _text(value)
    return F.when(F.octet_length(source) <= _number(width), source).otherwise(F.lit(""))


def prxparse_compiled(number, expression):
    if isinstance(expression, str):
        compiled, _ = _prx._compiled(expression, expression.startswith("s/"))
        if compiled is not None:
            return _column(number).cast("double")
    return _prx.prxparse_compiled(number, expression)


def _spark_pattern(expression, substitution=False):
    """Share validation with the scalar implementation. Keep dialect-specific syntax there."""
    if not isinstance(expression, str):
        return None
    compiled, replacement = _prx._compiled(expression, substitution)
    if compiled is None:
        return None
    pattern = compiled.pattern
    if (not pattern or "(?" in pattern or "&&" in pattern or compiled.flags & (re.X | re.M)
            or pattern.count("[") != pattern.count("]") or re.search(r"\[[^\]]*\[", pattern)
            or re.search(r"\{(?!\d+(?:,\d*)?\})", pattern)
            or (substitution and compiled.match(""))
            or re.search(r"\\(?![dDsSwW./+*?^$(){}\[\]|\\-])", pattern)):
        return None
    flags = ("i" if compiled.flags & re.I else "") + ("s" if compiled.flags & re.S else "")
    # UNIX_LINES restricts dot and end anchors to LF, as in the scalar kernel.
    return "(?d" + flags + ":" + pattern + ")", replacement, compiled.groups


def prxmatch(expression, source):
    if isinstance(expression, str):
        literal = re.fullmatch(r"m?/([a-zA-Z0-9_ ]+)/", expression)
        if literal:
            return index(source, literal[1])
    parsed = _spark_pattern(expression)
    if parsed is None:
        return _prx.prxmatch(expression, source)
    pattern = parsed[0]
    text = _text(source)
    prefix = F.regexp_extract(text, r"\A((?s:.*?))(?=" + pattern + ")", 1)
    return F.when(text.rlike(pattern), F.octet_length(prefix) + 1).otherwise(0).cast("double")


def prxchange(expression, times, source):
    if isinstance(expression, str) and not isinstance(times, Column) and times == -1:
        literal = re.fullmatch(r"s/([a-zA-Z0-9_ ]+)/([a-zA-Z0-9_ ]*)/", expression)
        if literal:
            return transtrn(source, literal[1], literal[2])
    parsed = _spark_pattern(expression, True)
    if parsed is None or isinstance(times, Column) or times not in (-1, 0, 1):
        return _prx.prxchange(expression, times, source)
    pattern, replacement, groups = parsed
    if re.search(r"\\|\$(?![1-9](?!\d))", replacement):
        return _prx.prxchange(expression, times, source)
    if times == 1 and groups >= 9 and replacement[:1].isdigit():
        return _prx.prxchange(expression, times, source)
    if times == 0:
        return _text(source)
    # A single anchored match preserves the prefix and all subsequent matches.
    shift = 1 if times == 1 else 0

    def group(match):
        n = builtins.int(match[1])
        return "$" + str(n + shift) if n <= groups else ""

    replacement = re.sub(r"\$([1-9])", group, replacement)
    if shift:
        pattern = r"\A((?s:.*?))" + pattern
        replacement = "$1" + replacement
    return F.regexp_replace(_text(source), pattern, replacement)


def rand(distribution, *args):
    if isinstance(distribution, str) and not args:
        name = distribution.strip().upper()
        if name in ("UNIFORM", "UNIF"):
            return F.rand()
        if name in ("NORMAL", "NORM"):
            return F.randn()
    return _randoms.rand(distribution, *args)


def uuidgen(max_warnings=1, binary_result=0):
    """Generate a UUID. Spark controls warning logging."""
    if isinstance(binary_result, Column):
        raise ValueError("UUIDGEN binary flag must be constant")
    uuid = F.call_function("uuid")
    return F.unhex(F.regexp_replace(uuid, "-", "")) if binary_result else uuid


def sortc(*values):
    """Return the sorted array of values for the corresponding CALL SORTC targets."""
    if not values:
        raise ValueError("SORTC needs character values")
    return F.sort_array(F.array(*(F.rtrim(_text(v)) for v in values)))


def arcos(x):
    return F.when(F.abs(_number(x)) <= 1, F.acos(_number(x)))


def arsin(x):
    return F.when(F.abs(_number(x)) <= 1, F.asin(_number(x)))


def atan2(y, x):
    return F.atan2(_number(y), _number(x))


def atan(x):
    return F.atan(_number(x))


def cos(x):
    return F.cos(_number(x))


def cosh(x):
    return finite(F.cosh(_number(x)))


def sin(x):
    return F.sin(_number(x))


def sinh(x):
    return finite(F.sinh(_number(x)))


def tan(x):
    return F.tan(_number(x))


def tanh(x):
    return F.tanh(_number(x))


def choosen(index, *values):
    k = _number(index)
    size = len(values)
    return F.when((F.abs(k) >= 1) & (F.abs(k) < size + 1),
                  F.try_element_at(F.array(*_numbers(values)), k.cast("int")))


def ordinal(index, *values):
    k = _number(index)
    return F.when((k >= 1) & (k < len(values) + 1),
                  F.get(F.sort_array(F.array(*_numbers(values))), k.cast("int") - 1))


def whichc(target, *values):
    def key(value):
        text = F.rtrim(_text(value))
        return F.when(text != "", text)
    return F.call_function("array_position", F.array(*map(key, values)), key(target))


def whichn(target, *values):
    return F.call_function("array_position", F.array(*_numbers(values)), _number(target))


def _quantile(p, v):
    h = p * F.size(v) / 100.0
    i = h.cast("int")
    return (F.when(h == 0, F.get(v, 0))
            .when(h == F.size(v), F.get(v, i - 1))
            .when(h == i, F.get(v, i - 1) / 2 + F.get(v, i) / 2)
            .otherwise(F.get(v, i)))


def pctl(percent, *values):
    p = _number(percent)
    return F.when(p.between(0, 100), _quantile(p, _sorted(values)))


def iqr(*values):
    v = _sorted(values)
    return _quantile(75, v) - _quantile(25, v)


def uss(*values):
    v = F.array_compact(F.array(*_numbers(values)))
    return F.when(F.size(v) > 0, F.aggregate(v, F.lit(0.0), lambda s, x: s + x * x))


def _positive_mean(values, geometric):
    v = F.array_compact(F.array(*_numbers(values)))
    if geometric:
        result = F.exp(F.aggregate(v, F.lit(0.0), lambda s, x: s + F.log(x)) / F.size(v))
    else:
        result = F.size(v) / F.aggregate(v, F.lit(0.0), lambda s, x: s + 1 / x)
    return F.when(F.array_min(v) == 0, 0.0).when(F.array_min(v) > 0, result)


def geomean(*values):
    return _positive_mean(values, True)


def harmean(*values):
    return _positive_mean(values, False)


def inputc(value, fmt, width=None, *, rules=None):
    return _dynamic.dispatch(_dynamic.inputc, value, fmt, width, rules=rules)


def inputn(value, fmt, width=None, decimals=None, *, rules=None, datestyle="MDY", yearcutoff=1926):
    return _dynamic.dispatch(_dynamic.inputn, value, fmt, width, decimals, rules=rules, datestyle=datestyle, yearcutoff=yearcutoff)


def putc(value, fmt, width=None, *, rules=None):
    return _dynamic.dispatch(_dynamic.putc, value, fmt, width, rules=rules)


def putn(value, fmt, width=None, decimals=None, *, rules=None, locale="en_US"):
    return _dynamic.dispatch(_dynamic.putn, value, fmt, width, decimals, rules=rules, locale=locale)


def vvalue(value, fmt=None, *, schema=None, rules=None, locale="en_US"):
    if schema is not None:
        name, meta = _dynamic._field(value, schema)
        fmt = fmt or meta.get("format")
        value = F.col(name)
    if fmt is None:
        c = _column(value)
        return F.when(F.call_function("typeof", c) == "string", _text(c)).otherwise(put(c, "BEST12."))
    if isinstance(fmt, str) and fmt.upper().startswith("BEST"):
        return putn(value, fmt)
    return put(value, fmt, rules=rules, locale=locale)
