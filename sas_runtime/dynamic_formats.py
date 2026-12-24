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
from decimal import Decimal, ROUND_HALF_UP, localcontext

from pyspark.sql import Column, functions as F

from . import formats
from .characters import char_pad
from .format_registry import DATES, date_rules, validate_options
from ._scalar import scalar

_EPOCH = dt.date(1960, 1, 1)


def _read_date(text, family, width, style, cutoff):
    validate_options(style, cutoff)
    raw = text.upper()
    if family == "ANYDTDTE":
        raw = re.sub(r"[T :][0-9]{1,2}:[0-9]{2}.*$", "", raw)
    for pattern, rewrite in date_rules(family, width, style):
        match = re.fullmatch(pattern, raw)
        if match:
            y, m, d = (match[int(i[1])] if i.startswith("$") else i for i in rewrite.split("-"))
            try:
                year = cutoff + (int(y) - cutoff) % 100 if len(y) == 2 else int(y)
                month = formats._MONTHS.index(m) + 1 if m.isalpha() else int(m)
                return (dt.date(year, month, int(d)) - _EPOCH).days
            except ValueError:
                continue
    return None


def _date_text(day, pattern):
    parts = {"yyyy": f"{day.year:04}", "yy": f"{day.year%100:02}", "MMM": formats._MONTHS[day.month-1],
             "MM": f"{day.month:02}", "dd": f"{day.day:02}"}
    parts["DDD"] = f"{day.timetuple().tm_yday:03}"
    return re.sub("yyyy|yy|MMM|MM|dd|DDD", lambda m: parts[m[0]], pattern).replace("#", "M")


def _clock(value, family, w, d):
    scale = 10**d
    ticks = int((Decimal(str(value)) * scale).quantize(1, rounding=ROUND_HALF_UP))
    if family == "DATETIME":
        day, ticks = divmod(ticks, 86400 * scale)
        year = "yyyy" if w - (d + 1 if d else 0) >= 18 else "yy"
        prefix = _date_text(_EPOCH + dt.timedelta(days=day), "ddMMM" + year) + ":"
    else:
        prefix = "-" if value < 0 else ""
        ticks = abs(ticks)
    seconds, fraction = divmod(ticks, scale)
    hours, remainder = divmod(seconds, 3600)
    text = prefix + (f"{hours:02}" if family == "DATETIME" else str(hours))
    if w >= 4:
        text += f":{remainder//60:02}"
    if w >= 7:
        text += f":{remainder%60:02}"
    return text + (f".{fraction:0{d}}" if d else "")


def _name(fmt, width, decimals, char):
    fmt = fmt.strip().upper()
    if fmt.startswith("$") != char:
        raise ValueError("Incompatible character/numeric format")
    if width is None and decimals is None:
        return fmt
    match = re.fullmatch(r"([BE]8601DA|[A-Z$]*)(\d*)\.(\d*)", fmt)
    if not match:
        raise ValueError("Invalid format name")
    family, w, d = match.groups()
    return f"{family}{w if width is None else int(width)}.{d if decimals is None else int(decimals)}"


def _convert(value, fmt, reading, char, width=None, decimals=None, datestyle="MDY", yearcutoff=1926, locale="en_US"):
    name = _name(fmt, width, decimals, char)
    if name == "BEST.":
        name = "BEST32." if reading else "BEST12."
    match = re.fullmatch(r"\$?HEX(\d*)\.", name)
    if match:
        if char and not reading:
            if value is None:
                return None
            raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
            encoded = raw.hex().upper()
            if not match[1]:
                return encoded
            w = int(match[1])
            if not 1 <= w <= 32767:
                raise ValueError("Invalid hex width")
            return encoded[:w].ljust(w)
        w = int(match[1] or (len(value or "") if char else 8))
        if not 1 <= w <= (32767 if char else 16):
            raise ValueError("Invalid hex width")
        if reading:
            text = value[:w].strip()
            if char:
                return bytes.fromhex(text).decode()
            if w == 16 and len(text) != 16:
                raise ValueError("Expected 16 hexadecimal digits")
            return struct.unpack(">d", bytes.fromhex(text))[0] if w == 16 else int(text, 16)
        if value is None:
            return None
        if w == 16:
            return struct.pack(">d", value).hex().upper()
        return f"{int(value) & ((1 << (w * 4)) - 1):0{w}X}"
    family, w, d = formats._parse(name, reading)
    if char:
        text = value or ""
        if reading and family == "$":
            text = char_pad.__wrapped__(text, w).strip(" ")
            if text == ".":
                text = ""
        return char_pad.__wrapped__(text.upper() if family == "$UPCASE" else text, w)
    if reading:
        raw = (value or "")[:w].strip()
        if family in DATES or family == "ANYDTDTE":
            return _read_date(raw, family, w, datestyle, int(yearcutoff))
        if family in ("TIME", "DATETIME"):
            base = 0
            raw = raw.upper()
            if family == "DATETIME":
                stamp = re.fullmatch(formats.STAMP, raw)
                if not stamp:
                    return None
                day = _read_date(stamp[1], "DATE", 9, datestyle, int(yearcutoff))
                if day is None:
                    return None
                base, raw = day * 86400, stamp[2]
            clock = re.fullmatch(formats.CLOCK, raw)
            if not clock:
                return None
            sign, hour, minute, second, meridian = clock.groups()
            h = int(hour)
            if meridian:
                if not 1 <= h <= 12:
                    return None
                h = h % 12 + (12 if meridian == "PM" else 0)
            return base + (-1 if sign == "-" else 1) * (h * 3600 + int(minute) * 60 + float(second or 0))
        scale = 1
        if family in ("COMMA", "COMMAX", "DOLLAR", "PERCENT"):
            if family == "COMMAX":
                raw = raw.translate(str.maketrans(",.", ".,"))
            if family == "PERCENT" and re.search("%[ ]*[)]?$", raw):
                scale = 100
                raw = re.sub("%[ ]*(?=[)]?$)", "", raw)
            raw = raw.translate(str.maketrans("", "", ", $"))
            raw = re.sub("^[(](.*)[)]$", r"-\1", raw)
            raw = re.sub("(?<=[0-9])-(?=[0-9])", "", raw)
        if not re.fullmatch(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?", raw):
            return None
        return float(raw) / (10**d if not re.search("[.eE]", raw) else 1) / scale
    if value is None:
        return ".".rjust(w)
    if family in DATES:
        return _date_text(_EPOCH + dt.timedelta(days=int(value)), DATES[family][w]).rjust(w)
    if family == "WORDDATE":
        day = _EPOCH + dt.timedelta(days=int(value))
        month = ("January February March April May June July August September October November December"
                 .split()[day.month - 1])
        tail = f" {day.day}, {day.year:04}" if w >= 12 else ""
        return ((month if len(month + tail) <= w else month[:3]) + tail).rjust(w)
    if family in ("TIME", "DATETIME"):
        text = _clock(value, family, w, d)
        return text.rjust(w) if len(text) <= w else "*" * w
    if family == "BEST":
        text = f"{value:.{min(w,15)}G}"
        if len(text) > w and 0.001 <= abs(value) < 1e16:
            places = max(0, w - len(str(int(abs(value)))) - int(value < 0) - 1)
            fixed = Decimal(str(value)).quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
            if fixed:
                text = format(fixed, "f")
                if "." in text:
                    text = text.rstrip("0").rstrip(".")
        if len(text) > w:
            for overhead in (5, 7):
                mantissa, exponent = f"{value:.{max(0,w-overhead)}E}".split("E")
                text = mantissa + "E" + str(int(exponent))
                if len(text) <= w:
                    break
        return text.rjust(w) if len(text) <= w else "*" * w
    with localcontext() as ctx:
        ctx.prec = 70  # Field width plus requested fractional digits and carry.
        x = Decimal(str(value)) * (100 if family == "PERCENT" else 1)
        if x.adjusted() >= w:
            return "*" * w
        x = x.quantize(Decimal(1).scaleb(-d), rounding=ROUND_HALF_UP)
    if family == "COMMA":
        text = f"{x:,.{d}f}"
    elif family == "COMMAX":
        text = f"{x:,.{d}f}".translate(str.maketrans(",.", ".,"))
    elif family == "NLMNY":
        prefix, suffix, group, point = formats.LOCALES[locale]
        amount = f"{abs(x):,.{d}f}".translate(str.maketrans(",.", group + point))
        text = ("-" if value < 0 else "") + prefix + amount + suffix
    elif family == "DOLLAR":
        text = ("-$" if value < 0 else "$") + f"{abs(x):,.{d}f}"
    elif family == "PERCENT":
        text = f"{abs(x):.{d}f}%"
        if value < 0:
            text = "(" + text.rjust(w-2) + ")"
    else:
        text = f"{x:.{d}f}"
        if family == "Z":
            text = text.zfill(w)
    return text.rjust(w) if len(text) <= w else "*" * w


@scalar("string")
def putc(value, fmt, width=None):
    return _convert(value, fmt, False, True, width)


@scalar("string")
def putn(value, fmt, width=None, decimals=None, locale="en_US"):
    return _convert(value, fmt, False, False, width, decimals, locale=locale)


@scalar("string")
def inputc(value, fmt, width=None):
    return _convert(value, fmt, True, True, width)


@scalar()
def inputn(value, fmt, width=None, decimals=None, datestyle="MDY", yearcutoff=1926):
    return _convert(value, fmt, True, False, width, decimals, datestyle, yearcutoff)


@scalar("string")
def vvalue(value):
    if isinstance(value, str):
        return value
    return _convert(value, "BEST12.", False, False)


def dispatch(kernel, value, fmt, width=None, decimals=None, *, rules=None, datestyle="MDY", yearcutoff=1926, locale="en_US"):
    reading = kernel in (inputc, inputn)
    char = kernel in (inputc, putc)
    if isinstance(fmt, str) and not isinstance(width, Column) and not isinstance(decimals, Column):
        name = _name(fmt, width, decimals, char)
        if name == "BEST.":
            name = "BEST32." if reading else "BEST12."
        if rules is not None or not (reading and "HEX" in name):
            if reading:
                return formats.input(value, name, rules=rules, datestyle=datestyle, yearcutoff=yearcutoff)
            return formats.put(value, name, rules=rules, locale=locale)
    elif rules is not None:
        raise ValueError("Catalog rules require a constant format name")
    if kernel is inputn:
        validate_options(datestyle, yearcutoff)
        return kernel(value, fmt, width, decimals, datestyle, yearcutoff)
    if not char and locale not in formats.LOCALES:
        raise ValueError("Unsupported NLMNY locale")
    return kernel(value, fmt, width) if char else kernel(value, fmt, width, decimals, locale)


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
