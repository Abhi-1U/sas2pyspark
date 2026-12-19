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

"""SAS calendar and time-zone scalar kernels."""

from calendar import isleap, monthrange
from datetime import date, datetime, timedelta, timezone
import math
import re
from zoneinfo import ZoneInfo

from ._scalar import scalar
from .intervals import _option, _parse, _SECONDS


EPOCH = date(1960, 1, 1)
DATETIME_EPOCH = datetime(1960, 1, 1)


def _date(value):
    if int(value) != value:
        raise ValueError("SAS dates require whole days")
    return EPOCH + timedelta(days=int(value))


def _day(value):
    return (value - EPOCH).days


def macro_date(base, *, day=None, months=None):
    """Resolve a retained MDY day or INTNX month/SAME once on the driver."""
    if base is None:
        return None
    try:
        start = base if isinstance(base, date) else _date(int(base) if isinstance(base, str) else base)
        if months is not None:
            years, month = divmod(start.month - 1 + months, 12)
            year = start.year + years
            day = min(start.day, monthrange(year, month + 1)[1])
            return float(_day(date(year, month + 1, day)))
        return float(_day(start.replace(day=day)))
    except (ValueError, OverflowError):
        return None


def _year(value, cutoff):
    if int(value) != value:
        raise ValueError("Year must be an integer")
    value = int(value)
    return cutoff + (value - cutoff) % 100 if 0 <= value < 100 else value


@scalar()
def yyq(year, quarter, cutoff=1920):
    if quarter not in (1, 2, 3, 4):
        return None
    return _day(date(_year(year, cutoff), 3 * int(quarter) - 2, 1))


@scalar()
def datejul(value, cutoff=1920):
    if int(value) != value or value < 1:
        return None
    year, ordinal = divmod(int(value), 1000)
    year = _year(year, cutoff)
    if not 1 <= ordinal <= 365 + isleap(year):
        return None
    return _day(date(year, 1, 1)) + ordinal - 1


@scalar()
def juldate(value, cutoff=1920):
    day = _date(value)
    year = day.year % 100 if cutoff <= day.year < cutoff + 100 else day.year
    return year * 1000 + day.timetuple().tm_yday


@scalar()
def juldate7(value):
    day = _date(value)
    return day.year * 1000 + day.timetuple().tm_yday


@scalar()
def qtr(value):
    return (_date(value).month - 1) // 3 + 1


@scalar()
def week(value, method="U"):
    day, method = _date(value), method.strip().upper()
    if method == "V":
        return day.isocalendar().week
    if method == "U":
        return int(day.strftime("%U"))
    if method == "W":
        return int(day.strftime("%W"))
    return None


def _days360(start, end):
    d1, d2 = start.day, end.day
    if start.month == 2 and d1 == monthrange(start.year, 2)[1]:
        if end.month == 2 and d2 == monthrange(end.year, 2)[1]:
            d2 = 30
        d1 = 30
    if d2 == 31 and d1 >= 30:
        d2 = 30
    return 360 * (end.year - start.year) + 30 * (end.month - start.month) + d2 - min(d1, 30)


@scalar()
def datdif(first, last, basis):
    start, end = _date(first), _date(last)
    method = basis.strip().upper()
    if method == "ACT/ACT":
        return (end - start).days
    if method == "30/360":
        return _days360(start, end)
    return None


def _actual_years(start, end):
    if end < start:
        return -_actual_years(end, start)
    denominator = 365 + isleap(start.year)
    if end.year == start.year:
        return (end - start).days / denominator
    opening = (date(start.year + 1, 1, 1) - start).days / denominator
    closing = (end - date(end.year, 1, 1)).days / (365 + isleap(end.year))
    return opening + end.year - start.year - 1 + closing


def _age_date(value):
    """Map a Gregorian date to a 365-day age calendar."""
    ordinal = value.timetuple().tm_yday
    if isleap(value.year) and (value.month, value.day) >= (2, 29):
        ordinal -= 1
    return value.year * 365 + ordinal


@scalar()
def yrdif(first, last, basis="AGE"):
    start, end = _date(first), _date(last)
    method = basis.strip().upper()
    if method == "AGE":
        return (_age_date(end) - _age_date(start)) / 365
    if method == "30/360":
        return _days360(start, end) / 360
    if method == "ACT/ACT":
        return _actual_years(start, end)
    if method in {"ACT/360", "ACT/365"}:
        return (end - start).days / int(method[-3:])
    return None


def _nwkdom(n, weekday, month, year):
    target = (weekday + 5) % 7  # SAS Sunday=1, Python Monday=0
    if not 1 <= n <= 5 or not 1 <= weekday <= 7:
        raise ValueError("Invalid occurrence or weekday")
    first = date(year, month, 1)
    if n == 5:
        last = first.replace(day=monthrange(year, month)[1])
        return last - timedelta(days=(last.weekday() - target) % 7)
    return first + timedelta(days=(target - first.weekday()) % 7 + 7 * (n - 1))


@scalar()
def nwkdom(n, weekday, month, year):
    if any(int(arg) != arg for arg in (n, weekday, month, year)):
        return None
    return _day(_nwkdom(int(n), int(weekday), int(month), int(year)))


_FIXED_HOLIDAYS = {
    "BOXING": (12, 26), "CANADA": (7, 1), "CHRISTMAS": (12, 25),
    "HALLOWEEN": (10, 31), "NEWYEAR": (1, 1), "USINDEPENDENCE": (7, 4),
    "VALENTINES": (2, 14), "VETERANS": (11, 11),
}
_WEEK_HOLIDAYS = {
    "COLUMBUS": (2, 2, 10), "FATHERS": (3, 1, 6), "LABOR": (1, 2, 9),
    "MLK": (3, 2, 1), "MEMORIAL": (5, 2, 5), "MOTHERS": (2, 1, 5),
    "THANKSGIVING": (4, 5, 11), "THANKSGIVINGCANADA": (2, 2, 10),
    "USPRESIDENTS": (3, 2, 2),
}


def _easter(year):
    a, b = year % 19, year // 100
    c = year % 100
    d, e = divmod(b, 4)
    correction = (b - (b + 8) // 25 + 1) // 3
    h = (19 * a + b - d - correction + 15) % 30
    i, k = divmod(c, 4)
    shift = (32 + 2 * e + 2 * i - h - k) % 7
    moon = h + shift - 7 * ((a + 11 * h + 22 * shift) // 451) + 114
    month, day = divmod(moon, 31)
    return date(year, month, day + 1)


@scalar()
def holiday(name, year):
    key = name.strip().upper()
    if int(year) != year:
        return None
    year = int(year)
    if key in _FIXED_HOLIDAYS:
        return _day(date(year, *_FIXED_HOLIDAYS[key]))
    if key in _WEEK_HOLIDAYS:
        return _day(_nwkdom(*_WEEK_HOLIDAYS[key], year))
    if key == "EASTER":
        return _day(_easter(year))
    if key == "VICTORIA":
        eve = date(year, 5, 24)
        return _day(eve - timedelta(days=eve.weekday()))
    if key == "CANADAOBSERVED":
        day = date(year, 7, 1)
        return _day(day + timedelta(days=day.weekday() == 6))
    if key in ("VETERANSUSG", "VETERANSUSPS"):
        day = date(year, 11, 11)
        return _day(day + timedelta(days={5: -1 if key == "VETERANSUSG" else 0, 6: 1}.get(day.weekday(), 0)))
    return None


def _interval_day(spec, value):
    if spec.unit in _SECONDS:
        return value
    return math.floor(value / 86400) if spec.datetime else _day(_date(value))


def _same(spec, source, days, steps):
    shifted = spec.same(days, steps)
    return shifted * 86400 + source % 86400 if spec.datetime else shifted


@scalar()
def intnx_dynamic(interval, source, steps, alignment="BEGINNING"):
    spec = _parse(interval)
    if int(steps) != steps or abs(steps) > 1000000000:
        return None
    steps = int(steps)
    days = _interval_day(spec, source)
    align = _option(alignment, {"BEGINNING", "MIDDLE", "END", "SAME"})
    if align == "SAME":
        return _same(spec, source, days, steps)
    scale = 86400 if spec.datetime else 1
    bucket = spec.ordinal(days) + steps
    first = spec.boundary(bucket) * scale
    if align == "BEGINNING":
        return first
    last = spec.boundary(bucket + 1) * scale - 1
    return last if align == "END" else (first + last) // 2


@scalar()
def intck_dynamic(interval, source, target, method="DISCRETE"):
    spec = _parse(interval)
    first, last = _interval_day(spec, source), _interval_day(spec, target)
    count = spec.ordinal(last) - spec.ordinal(first)
    if _option(method, {"CONTINUOUS", "DISCRETE"}) == "CONTINUOUS":
        direction = (target > source) - (target < source)
        if direction * (_same(spec, source, first, count) - target) > 0:
            count -= direction
    return count


@scalar()
def inttest(interval):
    if not isinstance(interval, str):
        return 0
    try:
        _parse(interval)
        return 1
    except ValueError:
        pass
    # Observation intervals are recognized for validation only.
    match = re.fullmatch(r"(?:DT)?OBS([0-9]*)(?:[.]([0-9]+))?", interval.strip().upper())
    if match is None:
        return 0
    multiple, shift = match.groups()
    return int(1 <= int(shift or 1) <= int(multiple or 1) <= 1000000)


_CYCLES = {"DAY": "WEEK", "WEEK": "YEAR", "MONTH": "YEAR", "QTR": "YEAR", "SEMIYEAR": "YEAR", "YEAR": "YEAR"}
_SHIFT = {"DAY": "DAY", "WEEK": "DAY", "MONTH": "MONTH", "QTR": "MONTH", "SEMIYEAR": "MONTH", "YEAR": "MONTH"}
_FREQ = {"DAY": 7, "WEEK": 52, "MONTH": 12, "QTR": 4, "SEMIYEAR": 2, "YEAR": 1}


@scalar("string")
def intcycle(interval):
    spec = _parse(interval)
    cycle = _CYCLES[spec.unit]
    return ("DT" if spec.datetime else "") + cycle


@scalar("string")
def intshift(interval):
    spec = _parse(interval)
    return ("DT" if spec.datetime else "") + _SHIFT[spec.unit]


@scalar()
def intseas(interval, cycle=None):
    spec = _parse(interval)
    if isinstance(cycle, (int, float)):
        return cycle if int(cycle) == cycle and cycle > 0 else None
    if cycle is None:
        return _FREQ[spec.unit] // spec.multiple or None
    other = _parse(cycle)
    if spec.calendar == other.calendar:
        return other.width // spec.width or None
    return _FREQ[spec.unit] // spec.multiple or None if other.unit == _CYCLES[spec.unit] else None


@scalar()
def intindex(interval, value, cycle=None):
    spec = _parse(interval)
    season = intseas.__wrapped__(interval, cycle)
    if season is None:
        return None
    days = _interval_day(spec, value)
    if cycle is None and spec.unit == "WEEK":
        return week.__wrapped__(days, "U")
    if cycle is None and spec.unit == "DAY" and spec.multiple == 1:
        return (_date(days).weekday() + 1) % 7 + 1
    return spec.ordinal(days) % int(season) + 1


_TIMEZONE = "spark.sql.session.timeZone"


def _zone(name):
    # Spark accepts fixed offsets as well as IANA region names.
    offset = re.fullmatch(r"([+-])([0-9]{2}):([0-9]{2})(?::([0-9]{2}))?", name)
    if offset:
        hours, minutes, seconds = map(int, offset.groups("0")[1:])
        if minutes > 59 or seconds > 59 or (hours, minutes, seconds) > (18, 0, 0):
            raise ValueError(f"Invalid time zone offset: {name}")
        delta = timedelta(hours=hours, minutes=minutes, seconds=seconds)
        return timezone(-delta if offset[1] == "-" else delta)
    try:
        return ZoneInfo(name)
    except KeyError:
        raise ValueError(f"Unknown IANA time zone: {name}") from None


def _tz_arguments(args):
    *supplied, default_zone = args
    value, name = None, default_zone
    for arg in supplied:
        if isinstance(arg, str):
            name = arg
        elif isinstance(arg, (int, float)):
            value = arg
        else:
            raise ValueError("Invalid SAS time-zone argument")
    return DATETIME_EPOCH + timedelta(seconds=value) if value is not None else None, _zone(name)


@scalar("string", session_option=_TIMEZONE)
def tzoneid(zone):
    return zone


@scalar("string", session_option=_TIMEZONE)
def tzonename(zone):
    return datetime.now(_zone(zone)).tzname()


@scalar(session_option=_TIMEZONE)
def tzoneoff(*args):
    local, zone = _tz_arguments(args)
    instant = local.replace(tzinfo=zone) if local is not None else datetime.now(zone)
    return instant.utcoffset().total_seconds()


tzonoff = tzoneoff


@scalar(session_option=_TIMEZONE)
def tzones2u(*args):
    local, zone = _tz_arguments(args)
    instant = local.replace(tzinfo=zone) if local is not None else datetime.now(zone)
    return (instant.astimezone(timezone.utc).replace(tzinfo=None) - DATETIME_EPOCH).total_seconds()


@scalar(session_option=_TIMEZONE)
def tzoneu2s(*args):
    utc, zone = _tz_arguments(args)
    instant = utc.replace(tzinfo=timezone.utc) if utc is not None else datetime.now(timezone.utc)
    return (instant.astimezone(zone).replace(tzinfo=None) - DATETIME_EPOCH).total_seconds()


@scalar()
def intcindex(interval, value):
    spec = _parse(interval)
    days = _interval_day(spec, value)
    if spec.unit == "DAY":
        # The cycle index for DAY numbers the Sunday-based weeks of the year.
        return week.__wrapped__(days, "U")
    if spec.unit in ("MONTH", "QTR", "SEMIYEAR"):
        return _date(days).year
    return None


@scalar("string")
def intfmt(interval, size="LONG"):
    spec = _parse(interval)
    mode = {"L": "LONG", "S": "SHORT"}.get(size.strip().upper(), size.strip().upper())
    values = {
        "DAY": ("DATE7.", "DATE9."),
        "WEEK": ("DATE7.", "DATE9."),
        "MONTH": ("MONYY5.", "MONYY7."),
        "QTR": ("YYQC4.", "YYQC6."),
        "SEMIYEAR": ("YYQ4.", "YYQ6."),
        "YEAR": ("YEAR2.", "YEAR4."),
    }
    if mode not in {"SHORT", "LONG"}:
        return None
    if spec.datetime:
        return "DATETIME16." if mode == "SHORT" else "DATETIME20."
    return values[spec.unit][mode == "LONG"]


def _fit(first, last, kind):
    if int(first) != first or int(last) != last or first >= last:
        return None
    first, last = int(first), int(last)
    difference = last - first
    if kind == "OBS":
        return "OBS" + (str(difference) if difference > 1 else "") + "." + str(first % difference + 1)
    if kind not in {"D", "DT"}:
        return None
    is_dt = kind == "DT"
    prefix = "DT" if is_dt else ""
    scale = 86400 if is_dt else 1
    if is_dt and difference % scale:
        for name, unit in (("HOUR", 3600), ("MINUTE", 60), ("SECOND", 1)):
            if difference % unit == 0:
                times = difference // unit
                return name + (str(times) if times > 1 else "")
    start, end = _date(first // scale), _date(last // scale)
    months = (end.year - start.year) * 12 + end.month - start.month
    if months > 0 and first % scale == last % scale and (
        min(start.day, monthrange(end.year, end.month)[1]) == end.day
    ):
        for name, width in (("YEAR", 12), ("SEMIYEAR", 6), ("QTR", 3), ("MONTH", 1)):
            if months % width == 0:
                multiple = months // width
                suffix = "" if multiple == 1 else str(multiple)
                shift = ((start.year - 1960) * 12 + start.month - 1) % months + 1
                return prefix + name + suffix + (".%d" % shift if shift > 1 else "")
    days = difference // scale
    if days % 7 == 0:
        multiple = days // 7
        suffix = "" if multiple == 1 else str(multiple)
        shift = (first // scale + 5) % days + 1
        return prefix + "WEEK" + suffix + (".%d" % shift if shift > 1 else "")
    shift = (first // scale) % days + 1
    return prefix + "DAY" + (str(days) if days > 1 else "") + (".%d" % shift if shift > 1 else "")


@scalar("string")
def intfit(first, last, kind):
    return _fit(first, last, kind.strip().upper())


@scalar("string")
def intget(first, middle, last):
    if not first < middle < last:
        return None
    kind = "DT" if max(abs(first), abs(middle), abs(last)) > 1_000_000 else "D"
    candidates = [_fit(first, middle, kind), _fit(middle, last, kind)]
    if candidates[0] == candidates[1]:
        return candidates[0]
    for interval, left, right in zip(candidates, (middle, first), (last, middle)):
        if not interval:
            continue
        try:
            count = intck_dynamic.__wrapped__(interval, left, right)
            aligned = intnx_dynamic.__wrapped__(interval, left, count, "SAME")
        except ValueError:
            continue
        if count > 0 and aligned == right:
            return interval
    return None
