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

"""Spark Column builders for SAS byte digests and hexadecimal PUT formats."""
import re

from pyspark.sql import functions as F

from ._columns import column, number


def _width(width, maximum):
    if type(width) is not int or not 1 <= width <= maximum:
        raise ValueError(f"Expected an integer width between 1 and {maximum}")
    return width


def fixed_bytes(value, width):
    """Fit a SAS fixed-width source field in bytes, including trailing blanks."""
    data = F.coalesce(column(value).cast("binary"), F.lit(b""))
    return F.call_function("rpad", data, F.lit(_width(width, 32767)), F.lit(b" "))


def md5(message):
    """Return the 16 digest bytes, not the printed hexadecimal string."""
    return F.unhex(F.md5(column(message).cast("binary")))


def sha1(message):
    """Return the 20 SHA-1 digest bytes."""
    return F.unhex(F.sha1(column(message).cast("binary")))


def _sha2(message, bits):
    return F.unhex(F.sha2(column(message).cast("binary"), bits))


def sha224(message):
    return _sha2(message, 224)


def sha256(message):
    """Return the 32 SHA-256 digest bytes of UTF-8 text or binary data."""
    return _sha2(message, 256)


def sha384(message):
    return _sha2(message, 384)


def sha512(message):
    return _sha2(message, 512)


def sha256_hex(message):
    """Equivalent to PUT(SHA256(message), $HEX64.) in one Spark expression."""
    return F.upper(F.sha2(column(message).cast("binary"), 256))


def hex(value, width=None):
    """SAS $HEXw. for character or binary data, with an optional field width."""
    encoded = F.hex(column(value).cast("binary"))
    return encoded if width is None else F.rpad(encoded, _width(width, 32767), " ")


def hexw(value, width=8):
    """Numeric HEXw. with fixed-point truncation or IEEE 754 bits for HEX16."""
    width = _width(width, 16)
    x = number(value)
    if width == 16:
        # Spark's hex(double) casts to an integer, losing the fractional bits.
        bits = F.call_function("java_method", F.lit("java.lang.Double"),
                               F.lit("doubleToRawLongBits"), x)
        return F.when(x.isNotNull(), F.lpad(F.hex(bits.cast("long")), 16, "0"))
    return F.substring(F.lpad(F.hex(x.cast("long")), 16, "0"), 17 - width, width)


def put(value, fmt):
    """Apply a constant $HEXw. (bytes) or HEXw. (numeric) format."""
    match = re.fullmatch(r"(\$?)HEX([0-9]*)\.", fmt.strip(), re.IGNORECASE)
    if not match:
        raise ValueError("Expected $HEXw. or HEXw.")
    character, digits = match.groups()
    if character:
        return hex(value, int(digits) if digits else None)
    return hexw(value, int(digits) if digits else 8)
