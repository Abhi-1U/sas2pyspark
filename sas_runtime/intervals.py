"""Native expressions for fixed-day and month-based SAS interval families."""

import re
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


@dataclass(frozen=True)
class _Interval:
    width: int
    anchor: int
    calendar: bool
    datetime: bool
    unit: str
    multiple: int

    def ordinal(self, value):
        if self.calendar:
            date = F.date_add(F.lit(_EPOCH).cast("date"), value.cast("int"))
            value = (F.year(date) - 1960) * 12 + F.month(date) - 1
        return F.floor((value - self.anchor) / self.width)

    def boundary(self, ordinal):
        index = ordinal * self.width + self.anchor
        if self.calendar:
            return F.datediff(
                F.add_months(F.lit(_EPOCH).cast("date"), _bounded_int(index, 30_000_000)),
                F.lit(_EPOCH).cast("date"),
            ).cast("double")
        return index.cast("double")

    def same(self, days, increment):
        shift = increment * self.width
        if self.calendar:
            epoch = F.lit(_EPOCH).cast("date")
            return F.datediff(
                F.add_months(F.date_add(epoch, days.cast("int")), _bounded_int(shift, 30_000_000)),
                epoch,
            ).cast("double")
        return days + shift

    def days(self, value):
        days = F.floor(value / 86400.0) if self.datetime else value
        return _bounded_int(days, 1_000_000_000).cast("double")

    def combine(self, days, source):
        if self.datetime:
            return days * 86400.0 + F.pmod(source, F.lit(86400.0))
        return days


def _bounded_int(value, limit):
    valid = value.between(-limit, limit) & (value == F.floor(value))
    return F.when(valid, value.cast("int"))


def _parse(value):
    match = re.fullmatch(
        r"(DT)?(SEMIYEAR|YEAR|QTR|MONTH|WEEK|DAY)([0-9]{0,7})(?:\.([0-9]{1,8}))?",
        value.strip().upper(),
    )
    if match is None:
        raise ValueError(f"Unsupported SAS interval in the Python runtime: {value!r}")
    dt, unit, multiple, shift = match.groups()
    multiple, shift = int(multiple or "1"), int(shift or "1")
    width = multiple * _UNITS[unit]
    if not 1 <= multiple <= 1_000_000 or not 1 <= shift <= width:
        raise ValueError(f"Invalid SAS interval: {value!r}")
    return _Interval(width, (-5 if unit == "WEEK" else 0) + shift - 1,
                     unit not in {"DAY", "WEEK"}, bool(dt), unit, multiple)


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
