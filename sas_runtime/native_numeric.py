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

"""Native Spark expressions shared by numeric formatting, CAT and MOD."""
from pyspark.sql import functions as F
from ._columns import number


def compact(value, width=12):
    """BEST-style rendering. Avoid formatting integral identifiers in the common case."""
    x = number(value)
    precision = min(width, 15)
    integer = (F.abs(x) < 10**precision) & (x == F.rint(x))
    # Remove fractional padding, keeping integer zeroes and the exponent.
    raw = F.format_string(f"%.{precision}G", x)
    short = F.regexp_replace(raw, r"([.][0-9]*?[1-9])0+(?=E|$)|[.]0+(?=E|$)", "$1")
    plain = x.cast("string")
    text = (F.when(integer, x.cast("long").cast("string"))
            .when((F.length(plain) <= precision) & ~plain.contains("E"), plain)
            .otherwise(short))
    return F.when(x.isNull(), F.lit(".")).otherwise(text)


def best(value, width=12):
    text = compact(value, width)
    x = number(value)
    # Fit the fractional digits into the remaining width before switching
    # to scientific notation. Include the sign and decimal point.
    whole = F.when(F.abs(x) < 1e16, x.cast("long").cast("string"))
    extra_sign = F.when((x < 0) & (x > -1), 1).otherwise(0)
    places = F.greatest(F.lit(0), width - 1 - F.length(whole) - extra_sign)
    fmt = F.concat(F.lit("%."), places.cast("string"), F.lit("f"))
    fixed = F.call_function("format_string", fmt, x)
    fixed = F.regexp_replace(fixed, r"([.][0-9]*?[1-9])0+$|[.]0+$", "$1")
    sci = F.regexp_replace(F.format_string(f"%.{max(0,width-5)}E", x), "E[+]?(-?)0*", "E$1")
    fallback = F.regexp_replace(F.format_string(f"%.{max(0,width-7)}E", x), "E[+]?(-?)0*", "E$1")
    # Keep simple identifiers out of the formatter and its regex branches.
    integer = (x == F.rint(x)) & (x < 10**min(width, 15)) & (x > -(10**min(width-1, 15)))
    return (F.when(integer, x.cast("long").cast("string"))
            .when(F.length(text) <= width, text)
            .when((F.abs(x) >= 0.001) & (F.abs(x) < 1e16) & (F.length(fixed) <= width)
                  & (fixed.cast("double") != 0), fixed)
            .when(F.length(sci) <= width, sci)
            .when(F.length(fallback) <= width, fallback).otherwise("*" * width))


def _mod(dividend, divisor, fuzzy):
    a, b = number(dividend), number(divisor)
    valid = (b != 0) & (F.abs(a) <= 1.7976931348623157e308) & (F.abs(b) <= 1.7976931348623157e308)
    r = a % b
    whole = (F.abs(a) <= 2**53) & (F.abs(b) <= 2**53) & (F.rint(a) == a) & (F.rint(b) == b)
    if fuzzy:
        # Correct LOG2 rounding immediately below a power of two.
        mag = F.abs(a)
        e = F.floor(F.log2(mag))
        exponent = F.when(F.pow(2.0, e) > mag, e - 1).otherwise(e)
        tolerance = F.pow(2.0, F.greatest(F.lit(-1074), exponent - 52)) * 4
        adjusted = F.when(F.least(F.abs(r), F.abs(b) - F.abs(r)) <= tolerance, 0.0).otherwise(r)
    else:
        adjusted = r
    return F.when(valid, F.when(whole, r).when(F.abs(F.try_divide(a, b)) < 2**43, adjusted))


def mod_integer(dividend, divisor):
    """For compiler-proven integral values in the exact double range."""
    a, b = number(dividend), number(divisor)
    return F.when(b != 0, a % b)


def mod(dividend, divisor):
    return _mod(dividend, divisor, True)


def modz(dividend, divisor):
    return _mod(dividend, divisor, False)
