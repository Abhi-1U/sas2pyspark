"""SAS functions callable with Spark columns or Python literals.

Python literals and Column objects are accepted. Use pyspark.sql.functions.col
to pass a column by name. Ordinary numeric missing values use Spark NULL.
"""

import builtins

from pyspark.sql import Column, functions as F

from ._columns import column as _column, number as _number
from .checksums import fixed_bytes, hex, hexw, md5, put, sha1, sha224, sha256, sha256_hex, sha384, sha512
from .intervals import intck, intnx
from ._scalar import PUBLIC as _PUBLIC, register_sql
from . import calendar as _calendar, characters as _characters, numeric as _numeric, prx as _prx
from .prx import prxparse
from .dataframe import assert_unique, do_rows, finite, with_running_state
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


def _numbers(values):
    if not values:
        raise ValueError("At least one numeric argument is required")
    return [_number(item) for item in values]


def text_eq(left, right):
    """Compare SAS character values ignoring trailing blanks."""
    return F.rtrim(_text(left)) == F.rtrim(_text(right))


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
    return max(*values) - min(*values)


def coalesce(*values):
    return F.coalesce(*_numbers(values))


def coalescec(*values):
    if not values:
        raise ValueError("At least one character argument is required")
    texts = [_text(value) for value in values]
    return F.coalesce(*(F.when(F.rtrim(text) != "", text) for text in texts), F.lit(""))


def _cat_columns(values):
    return [
        _characters.cat_column_value(value, F.call_function("typeof", value)) if isinstance(value, Column) else value
        for value in values
    ]


def cat(*values):
    return _characters.cat(*_cat_columns(values))


def cats(*values):
    return _characters.cats(*_cat_columns(values))


def catt(*values):
    return _characters.catt(*_cat_columns(values))


def _checksum_message(delimiter, missing, values):
    if not values:
        raise ValueError("Supply at least one checksum field")
    if not isinstance(delimiter, str) or not delimiter or '"' in delimiter:
        raise ValueError("Use a nonempty literal delimiter without double quotes")
    if (not isinstance(missing, str) or not missing or missing.strip(" ") != missing
            or _characters._needs_quotes(missing, delimiter)):
        raise ValueError("Use a nonempty missing marker without padding, quotes, newlines or delimiters")
    return _characters.catx_missing(delimiter, missing, *values)


def catx(delimiter, *values, missing=None):
    """Use SAS CATX by default, or preserve missing positions with a literal marker.

    With missing=, quote literal markers, separators, double quotes and line breaks.
    """
    if missing is None:
        return _characters.catx(delimiter, *_cat_columns(values))
    return _checksum_message(delimiter, missing, values)


def row_checksum(*values, delimiter="|", missing="<NULL>"):
    """Uppercase SHA-256 of the ordered, missing-aware CATX message."""
    return sha256_hex(_checksum_message(delimiter, missing, values))


def catq(modifiers, *values):
    return _characters.catq(modifiers, *_cat_columns(values))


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
