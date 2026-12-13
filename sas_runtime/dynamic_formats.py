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

"""Column-valued SAS formats and informats, with native literal dispatch."""
import datetime as dt
import re
import struct
from decimal import Decimal, ROUND_HALF_UP

from pyspark.sql import Column, functions as F

from . import formats
from ._scalar import scalar

_EPOCH = dt.date(1960, 1, 1)
_DATES = {"DATE": "%d%b%Y", "YYMMDD": "%Y-%m-%d", "E8601DA": "%Y-%m-%d",
          "DDMMYY": "%d/%m/%Y", "MMDDYY": "%m/%d/%Y"}


def _name(fmt, width, decimals, char):
    fmt = fmt.strip().upper()
    if fmt.startswith("$") != char:
        raise ValueError("Incompatible character/numeric format")
    if width is None and decimals is None:
        return fmt
    match = re.fullmatch(r"(E8601DA|[A-Z$]*)(\d*)\.(\d*)", fmt)
    if not match:
        raise ValueError("Invalid format name")
    family, w, d = match.groups()
    return f"{family}{w if width is None else int(width)}.{d if decimals is None else int(decimals)}"


def _convert(value, fmt, reading, char, width=None, decimals=None):
    name = _name(fmt, width, decimals, char)
    if name == "BEST.":
        name = "BEST32." if reading else "BEST12."
    match = re.fullmatch(r"\$?HEX(\d*)\.", name)
    if match:
        w = int(match[1] or (len(value or "") * 2 if char else 8))
        if not 1 <= w <= (32767 if char else 16):
            raise ValueError("Invalid hex width")
        if reading:
            text = value[:w].strip()
            if char:
                return bytes.fromhex(text).decode()
            if w == 16 and len(text) != 16:
                raise ValueError("Expected 16 hexadecimal digits")
            return struct.unpack(">d", bytes.fromhex(text))[0] if w == 16 else int(text, 16)
        if char:
            return (value or "").ljust(w).encode().hex().upper()[:w]
        if value is None:
            return None
        if w == 16:
            return struct.pack(">d", value).hex().upper()
        return f"{int(value) & ((1 << (w * 4)) - 1):0{w}X}"
    family, w, d = formats._parse(name, reading or name.startswith("BEST"))
    if char:
        return (value or "")[:w].ljust(w)
    if reading:
        raw = (value or "")[:w].strip()
        if family in _DATES:
            if len(raw) != w:
                return None
            return (dt.datetime.strptime(raw, _DATES[family]).date() - _EPOCH).days
        if family == "COMMA":
            raw = raw.translate(str.maketrans("", "", ", $"))
        if not re.fullmatch(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?", raw):
            return None
        return float(raw) / (10**d if not re.search("[.eE]", raw) else 1)
    if value is None:
        return ".".rjust(w)
    if family in _DATES:
        return (_EPOCH + dt.timedelta(days=int(value))).strftime(_DATES[family]).upper()
    if family == "BEST":
        for precision in range(min(w, 15), 0, -1):
            text = f"{value:.{precision}G}"
            if len(text) <= w:
                return text.rjust(w)
        return "*" * w
    if family == "COMMA":
        text = f"{value:,.{d}f}"
    else:
        x = Decimal(str(value)).quantize(Decimal(1).scaleb(-d), rounding=ROUND_HALF_UP)
        text = f"{x:.{d}f}"
        if family == "Z":
            text = text.zfill(w)
    return text.rjust(w) if len(text) <= w else "*" * w


@scalar("string")
def putc(value, fmt, width=None):
    return _convert(value, fmt, False, True, width)


@scalar("string")
def putn(value, fmt, width=None, decimals=None):
    return _convert(value, fmt, False, False, width, decimals)


@scalar("string")
def inputc(value, fmt, width=None):
    return _convert(value, fmt, True, True, width)


@scalar()
def inputn(value, fmt, width=None, decimals=None):
    return _convert(value, fmt, True, False, width, decimals)


@scalar("string")
def vvalue(value):
    if isinstance(value, str):
        return value
    return _convert(value, "BEST12.", False, False)


def dispatch(kernel, value, fmt, width=None, decimals=None, *, rules=None):
    reading = kernel in (inputc, inputn)
    char = kernel in (inputc, putc)
    if isinstance(fmt, str) and not isinstance(width, Column) and not isinstance(decimals, Column):
        name = _name(fmt, width, decimals, char)
        if name == "BEST.":
            name = "BEST32." if reading else "BEST12."
        if rules is not None or not (reading and "HEX" in name or not reading and name.startswith("BEST")):
            return (formats.input if reading else formats.put)(value, name, rules=rules)
    elif rules is not None:
        raise ValueError("Catalog rules require a constant format name")
    return kernel(value, fmt, width) if char else kernel(value, fmt, width, decimals)


def _field(ref, schema):
    name = ref._jc.toString() if isinstance(ref, Column) else ref
    if not isinstance(name, str):
        raise TypeError("Supply a variable name or named Column")
    if schema is None:
        return name, {}
    field = schema[name]
    return field.name, field.metadata.get("sas", field.metadata)


def vname(ref, *, schema=None):
    return F.lit(_field(ref, schema)[0])


def vlabel(ref, *, schema=None, label=None):
    name, metadata = _field(ref, schema)
    return F.lit(label or metadata.get("label") or name)
