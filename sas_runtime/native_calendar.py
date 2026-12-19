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

"""SAS calendar expressions in Spark Columns, using whole days from 1960."""
from datetime import date
from pyspark.sql import functions as F
from . import calendar as cal
from ._columns import column, number


def _integer(value, low, high):
    n = number(value)
    return F.when(n.between(low, high) & (n == F.floor(n)), n.cast("int"))


def _date(value):
    return F.date_add(F.lit(cal.EPOCH), _integer(value, cal._day(date.min), cal._day(date.max)))


def _days(day):
    return F.datediff(day, F.lit(cal.EPOCH)).cast("double")


def _year(value, cutoff):
    year = _integer(value, 0, 9999)
    return F.when(year < 100, cutoff + F.pmod(year - cutoff, F.lit(100))).otherwise(year)


def yyq(year, quarter, cutoff=1920):
    return _days(F.make_date(_year(year, cutoff), _integer(quarter, 1, 4) * 3 - 2, F.lit(1)))


def datejul(value, cutoff=1920):
    n = _integer(value, 1, 9999366)
    year = _year(F.floor(n / 1000), cutoff)
    ordinal = n % 1000
    day = F.date_add(F.make_date(year, F.lit(1), F.lit(1)), ordinal - 1)
    return F.when(F.year(day) == year, _days(day))


def juldate(value, cutoff=1920):
    day = _date(value)
    year = F.year(day)
    short = F.when(year.between(cutoff, cutoff + 99), year % 100).otherwise(year)
    return (short * 1000 + F.dayofyear(day)).cast("double")


def juldate7(value):
    day = _date(value)
    return (F.year(day) * 1000 + F.dayofyear(day)).cast("double")


def week(value, method="U"):
    day = _date(value)

    def from_weekday(start):
        offset = F.pmod(F.dayofweek(day) - start, F.lit(7))
        return F.floor((F.dayofyear(day) + 6 - offset) / 7).cast("double")

    if isinstance(method, str):
        key = method.strip().upper()
        if key == "V":
            return F.weekofyear(day).cast("double")
        if key in ("U", "W"):
            return from_weekday(1 if key == "U" else 2)
        return F.lit(None).cast("double")
    key = F.upper(F.trim(column(method)))
    return (F.when(key == "V", F.weekofyear(day)).when(key == "U", from_weekday(1))
            .when(key == "W", from_weekday(2)).cast("double"))


def _days360(start, end):
    first, last = F.dayofmonth(start), F.dayofmonth(end)
    feb1 = (F.month(start) == 2) & (start == F.last_day(start))
    feb2 = (F.month(end) == 2) & (end == F.last_day(end))
    first = F.when(feb1 | (first == 31), 30).otherwise(first)
    last = F.when((feb1 & feb2) | ((last == 31) & (first == 30)), 30).otherwise(last)
    return 360 * (F.year(end) - F.year(start)) + 30 * (F.month(end) - F.month(start)) + last - first


def datdif(first, last, basis):
    start, end = _date(first), _date(last)
    if not isinstance(basis, str):
        method = F.upper(F.trim(column(basis)))
        return (F.when(method == "ACT/ACT", F.datediff(end, start))
                .when(method == "30/360", _days360(start, end)).cast("double"))
    method = basis.strip().upper()
    if method == "ACT/ACT":
        return F.datediff(end, start).cast("double")
    if method == "30/360":
        return _days360(start, end).cast("double")
    return F.lit(None).cast("double")


def yrdif(first, last, basis="AGE"):
    if not isinstance(basis, str):
        return cal.yrdif(first, last, basis)
    start, end = _date(first), _date(last)
    method = basis.strip().upper()
    if method == "30/360":
        return _days360(start, end) / 360
    if method in ("ACT/360", "ACT/365"):
        return F.datediff(end, start) / int(method[-3:])

    def ordinal(day):
        days = F.dayofyear(day)
        length = F.dayofyear(F.make_date(F.year(day), F.lit(12), F.lit(31)))
        if method == "AGE":
            return days - F.when((length == 366) & (days >= 60), 1).otherwise(0)
        return (days - 1) / length

    years = F.year(end) - F.year(start)
    if method == "AGE":
        return (years * 365 + ordinal(end) - ordinal(start)) / 365
    if method == "ACT/ACT":
        return years + (ordinal(end) - ordinal(start))
    return F.lit(None).cast("double")


def nwkdom(n, weekday, month, year):
    occurrence, target = _integer(n, 1, 5), _integer(weekday, 1, 7)
    first = F.make_date(_integer(year, 1, 9999), _integer(month, 1, 12), F.lit(1))
    last = F.last_day(first)
    offset = F.pmod(target - F.dayofweek(first), F.lit(7)) + 7 * (occurrence - 1)
    return _days(F.when(occurrence == 5, F.date_sub(last, F.pmod(F.dayofweek(last) - target, F.lit(7))))
                 .otherwise(F.date_add(first, offset)))


def holiday(name, year):
    if isinstance(name, str):
        key = name.strip().upper()
        if key in cal._FIXED_HOLIDAYS:
            month, day = cal._FIXED_HOLIDAYS[key]
            return _days(F.make_date(_integer(year, 1, 9999), F.lit(month), F.lit(day)))
        if key in cal._WEEK_HOLIDAYS:
            return nwkdom(*cal._WEEK_HOLIDAYS[key], year)
        if key in ("VICTORIA", "CANADAOBSERVED", "VETERANSUSG", "VETERANSUSPS"):
            month, day = {"VICTORIA": (5, 24), "CANADAOBSERVED": (7, 1)}.get(key, (11, 11))
            base = F.make_date(_integer(year, 1, 9999), F.lit(month), F.lit(day))
            weekday = F.dayofweek(base)
            if key == "VICTORIA":
                return _days(F.date_sub(base, F.pmod(weekday - 2, F.lit(7))))
            shift = F.when(weekday == 1, 1)
            if key == "VETERANSUSG":
                shift = shift.when(weekday == 7, -1)
            return _days(F.date_add(base, shift.otherwise(0)))
        if key != "EASTER":
            return F.lit(None).cast("double")
    return cal.holiday(name, year)
