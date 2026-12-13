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

"""Native expressions for literal intervals and shared arithmetic for dynamic UDFs."""

import math
import re
from datetime import date, timedelta
from functools import lru_cache
from dataclasses import dataclass

from pyspark.sql import Column
from pyspark.sql import functions as F

from ._columns import number as _number


_SHORT_NAMES = {
    "B": "BEGINNING", "M": "MIDDLE", "E": "END",
    "S": "SAME", "SAMEDAY": "SAME", "D": "DISCRETE", "C": "CONTINUOUS",
}
_UNITS = {"DAY": 1, "WEEK": 7, "MONTH": 1, "QTR": 3, "SEMIYEAR": 6, "YEAR": 12}
_EPOCH = "1960-01-01"


_BASE = date(1960, 1, 1)
_SECONDS = {"HOUR": 3600, "MINUTE": 60, "SECOND": 1}
_PERIODS = {"SEMIMONTH": (2, 15), "TENDAY": (3, 10)}
_ALIASES = {}
for group in (
    "YEAR YEARS YEARLY YR ANNUAL ANNUALLY ANNUALS", "SEMIYEAR SEMIYEARS SEMIYEARLY SEMIYR SEMIANNUAL SEMIANN",
    "QTR QUARTER QUARTERS QUARTERLY QTRLY QTRS", "MONTH MONTHS MONTHLY MON",
    "SEMIMONTH SEMIMONTHS SEMIMONTHLY SEMIMON", "WEEK WEEKS WEEKLY", "WEEKDAY WEEKDAYS WEEKDAILY",
    "DAY DAYS DAILY", "HOUR HOURS HOURLY HR", "MINUTE MINUTES MIN", "SECOND SECONDS SEC",
):
    canonical, *aliases = group.split()
    _ALIASES.update(dict.fromkeys(aliases, canonical))


# These helpers operate on either Columns (literal interval) or numbers (dynamic).
def _floor(x):
    return F.floor(x) if isinstance(x, Column) else math.floor(x)


def _mod(x, n):
    return F.pmod(x, F.lit(n)) if isinstance(x, Column) else x % n


def _lookup(values, index):
    if isinstance(index, Column):
        return F.get(F.array(*map(F.lit, values)), index.cast("int"))
    return values[int(index)]


def _iso_year(days):
    if isinstance(days, Column):
        thursday = days + 3 - _mod(days + 4, 7)
        return F.year(F.date_add(F.lit(_EPOCH).cast("date"), thursday.cast("int")))
    return (_BASE + timedelta(days=days)).isocalendar()[0]


def _iso_start(year):
    if isinstance(year, Column):
        jan4 = F.make_date(_bounded_int(year, 5000000), F.lit(1), F.lit(4))
        return F.datediff(F.trunc(jan4, "week"), F.lit(_EPOCH)).cast("double")
    return (date.fromisocalendar(int(year), 1, 1) - _BASE).days


@dataclass(frozen=True)
class _Interval:
    width: int
    anchor: int
    calendar: bool
    datetime: bool
    unit: str
    multiple: int

    weekdays: tuple = ()
    weeks: tuple = ()

    def index(self, days):
        if self.weekdays:
            ranks = [sum(d <= i for d in self.weekdays) - 1 for i in range(7)]
            return _floor((days + 5) / 7) * len(self.weekdays) + _lookup(ranks, _mod(days + 5, 7))
        if self.weeks:
            year = _iso_year(days)
            week = _floor((days - _iso_start(year)) / 7)
            months = [sum(w <= i for w in self.weeks) - 1 for i in range(53)]
            return (year - 1960) * 12 + _lookup(months, week)
        if self.unit == "YEARV":
            year = _iso_year(days)
            candidate = _floor((year - 1960 - self.anchor // 52) / self.multiple)
            if isinstance(days, Column):
                return (F.when(days < self.boundary(candidate), candidate - 1)
                        .when(days >= self.boundary(candidate + 1), candidate + 1).otherwise(candidate))
            return candidate - (days < self.boundary(candidate)) + (days >= self.boundary(candidate + 1))
        if not self.calendar:
            return days
        periods, length = _PERIODS.get(self.unit, (1, 31))
        if isinstance(days, Column):
            d = F.date_add(F.lit(_EPOCH).cast("date"), days.cast("int"))
            month = (F.year(d) - 1960) * 12 + F.month(d) - 1
            if periods == 1:
                return month
            return month * periods + F.least(F.lit(periods - 1), F.floor((F.dayofmonth(d) - 1) / length))
        d = _BASE + timedelta(days=days)
        return ((d.year - 1960) * 12 + d.month - 1) * periods + min(periods - 1, (d.day - 1) // length)

    def ordinal(self, days):
        index = self.index(days)
        if self.unit == "YEARV":
            return index
        return _floor((index - self.anchor) / self.width)

    def at(self, index):
        if self.weekdays:
            size = len(self.weekdays)
            return 7 * _floor(index / size) - 5 + _lookup(self.weekdays, _mod(index, size))
        if self.weeks:
            return _iso_start(1960 + _floor(index / 12)) + 7 * _lookup(self.weeks, _mod(index, 12))
        if not self.calendar:
            return index
        periods, length = _PERIODS.get(self.unit, (1, 31))
        month = _floor(index / periods)
        offset = _mod(index, periods) * length if periods > 1 else 0
        if isinstance(index, Column):
            epoch = F.lit(_EPOCH).cast("date")
            return F.datediff(F.add_months(epoch, _bounded_int(month, 30000000)), epoch).cast("double") + offset
        return (date(1960 + month // 12, month % 12 + 1, 1) - _BASE).days + offset

    def boundary(self, ordinal):
        if self.unit == "YEARV":
            return _iso_start(1960 + ordinal * self.multiple) + self.anchor * 7
        return self.at(ordinal * self.width + self.anchor)

    def same(self, days, increment):
        shift = increment * self.width
        if self.unit == "YEARV" or self.weeks or self.weekdays or self.unit in _PERIODS:
            index = self.index(days)
            at = self.at
            if self.unit == "YEARV":
                at, shift = self.boundary, increment
            target = index + shift
            result = at(target) + days - at(index)
            last = at(target + 1) - 1
            return F.least(result, last) if isinstance(days, Column) else min(result, last)
        if self.calendar:
            if not isinstance(days, Column):
                index = self.index(days)
                return min(self.at(index + shift) + days - self.at(index), self.at(index + shift + 1) - 1)
            epoch = F.lit(_EPOCH).cast("date")
            return F.datediff(F.add_months(F.date_add(epoch, days.cast("int")),
                                          _bounded_int(shift, 30000000)), epoch).cast("double")
        return days + shift

    def days(self, value):
        if self.unit in _SECONDS:
            return value
        days = F.floor(value / 86400.0) if self.datetime else value
        return _bounded_int(days, 1_000_000_000).cast("double")

    def combine(self, days, source):
        if self.datetime:
            return days * 86400.0 + F.pmod(source, F.lit(86400.0))
        return days


def _bounded_int(value, limit):
    valid = value.between(-limit, limit) & (value == F.floor(value))
    return F.when(valid, value.cast("int"))


@lru_cache(maxsize=256)
def _parse(value):
    match = re.fullmatch(
        r"(DT)?(WEEKDAY(?:[1-7]+W)|R(?:445|454|544)(?:MON|QTR|YR)|[A-Z]+)([0-9]*)(?:[.]([0-9]+))?",
        value.strip().upper(),
    )
    if match is None:
        raise ValueError(f"Unsupported SAS interval: {value!r}")
    dt, unit, multiple, shift = match.groups()
    unit = _ALIASES.get(unit, unit)
    multiple, shift = int(multiple or 1), int(shift or 1)
    weekdays = weeks = ()
    base = {"WEEK": -5, "WEEKV": -4}.get(unit, 0)
    width = _UNITS.get(unit, 1)
    if unit == "WEEKV":
        width = 7
    elif unit == "YEARV":
        width = 52
    elif unit == "WEEKDAY" or unit.startswith("WEEKDAY") and unit.endswith("W") and unit[7:-1].isdigit():
        excluded = unit[7:-1] or "17"
        weekdays = tuple(i for i in range(7) if str(i + 1) not in excluded)
        if not weekdays or len(set(excluded)) != len(excluded):
            raise ValueError(f"Invalid weekend: {value!r}")
        base, unit = sum(i <= 5 for i in weekdays) - 1, "WEEKDAY"
    elif re.fullmatch(r"R(445|454|544)(MON|QTR|YR)", unit):
        lengths = list(map(int, unit[1:4])) * 4
        weeks = tuple(sum(lengths[:i]) for i in range(12))
        width = {"MON": 1, "QTR": 3, "YR": 12}[unit[4:]]
    elif unit not in _UNITS and unit not in _SECONDS and unit not in _PERIODS:
        raise ValueError(f"Unsupported SAS interval: {value!r}")
    if not 1 <= multiple <= 1000000 or not 1 <= shift <= multiple * width:
        raise ValueError(f"Invalid SAS interval: {value!r}")
    scale = _SECONDS.get(unit, 1)
    calendar = unit in _PERIODS or unit in {"MONTH", "QTR", "SEMIYEAR", "YEAR"}
    return _Interval(width * multiple * scale, (base + shift - 1) * scale, calendar,
                     bool(dt) and unit not in _SECONDS, unit, multiple, weekdays, weeks)


def _option(value, choices):
    option = value.strip().upper()
    option = _SHORT_NAMES.get(option, option)
    if option not in choices:
        raise ValueError(f"Unsupported SAS interval option: {value!r}")
    return option


def intnx(interval, start, increment, alignment="BEGINNING"):
    """Shift a SAS date or datetime by a supported literal interval."""
    if isinstance(interval, Column) or isinstance(alignment, Column):
        from .calendar import intnx_dynamic
        return intnx_dynamic(interval, start, increment, alignment)
    spec = _parse(interval)
    align = _option(alignment, {"SAME", "BEGINNING", "MIDDLE", "END"})
    start = _number(start)
    days = spec.days(start)
    steps = _bounded_int(_number(increment), 1_000_000_000).cast("double")
    if align == "SAME":
        return spec.combine(spec.same(days, steps), start)
    ordinal = spec.ordinal(days) + steps
    scale = 86400.0 if spec.datetime else 1.0
    first = spec.boundary(ordinal) * scale
    if align == "BEGINNING":
        return first
    last = spec.boundary(ordinal + 1) * scale - 1
    if align == "END":
        return last
    return F.floor((first + last) / 2.0).cast("double")


def intck(interval, start, end, method="DISCRETE"):
    """Count crossed boundaries or elapsed anniversaries of a SAS interval."""
    if isinstance(interval, Column) or isinstance(method, Column):
        from .calendar import intck_dynamic
        return intck_dynamic(interval, start, end, method)
    spec = _parse(interval)
    method = _option(method, {"DISCRETE", "CONTINUOUS"})
    start, end = _number(start), _number(end)
    days, end_days = spec.days(start), spec.days(end)
    count = spec.ordinal(end_days) - spec.ordinal(days)
    if method == "DISCRETE":
        return count.cast("double")
    anniversary = spec.combine(spec.same(days, count), start)
    direction = F.signum(end - start)
    return count - F.when(direction * (anniversary - end) > 0, direction).otherwise(F.lit(0.0))
