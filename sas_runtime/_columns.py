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

"""Shared argument coercion for the Spark expression builders."""

from pyspark.sql import Column
from pyspark.sql import functions as F


def column(value):
    return value if isinstance(value, Column) else F.lit(value)


def number(value):
    return column(value).cast("double")


def decode_slice(data):
    # The input is a slice of valid UTF-8, so only its two ends can be partial.
    edges = r"^([89AB].)+|([CD].|E.([89AB].)?|F.([89AB].){0,2})$"
    return F.decode(F.unhex(F.regexp_replace(F.hex(data), edges, "")), "UTF-8")


def char_pad(value, width):
    """Clip at a complete UTF-8 boundary and fill any unused bytes with blanks."""
    source = F.coalesce(column(value).cast("string"), F.lit(""))
    size = number(width).cast("int")
    prefix = F.encode(source, "UTF-8").substr(F.lit(1), size)
    clipped = F.when(F.octet_length(source) <= size, source).otherwise(decode_slice(prefix))
    return F.concat(clipped, F.call_function("space", size - F.octet_length(clipped)))
