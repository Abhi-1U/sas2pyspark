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

"""Build Spark Column expressions for extended SAS calendar intervals.

Each calendar supplies a period ordinal, a start boundary and an anniversary.
The compiler chooses one constructor, so a standalone job only embeds the
calendar rules it actually uses. No calendar runs as a per-row Python UDF.
"""

from pyspark.sql import functions as F

from .dataframe import timestamp_date


def _bounded(value, limit):
    return F.when(value.between(-limit, limit), value.cast("int"))


def _month_index(day):
    return (F.year(day).cast("long") - 1960) * 12 + F.month(day) - 1


def _month_start(index):
    return F.add_months(F.lit("1960-01-01").cast("date"), _bounded(index, 30_000_000))


def month_periods(width, offset):
    def ordinal(day):
        if width == 1:
            return _month_index(day) - offset
        return F.floor((_month_index(day) - offset) / width)

    def boundary(k):
        return _month_start(k * width + offset)

    def same(day, n):
        return F.add_months(day, _bounded(n * width, 30_000_000))

    return ordinal, boundary, same


def day_periods(width, offset):
    # Multiples and shifted weeks have a fixed origin. Differences measure
    # the number of whole periods since the first aligned boundary.
    origin = F.date_add(F.lit("1960-01-01").cast("date"), offset)

    def ordinal(day):
        return F.floor(F.datediff(day, origin) / width)

    def same(day, n):
        return F.date_add(day, _bounded(n * width, 1_000_000_000))

    return ordinal, lambda k: same(origin, k), same


def _lookup(items, index):
    return F.get(F.array(*map(F.lit, items)), index.cast("int"))


def _indexed_periods(index, at, width, offset):
    def ordinal(day):
        return F.floor((index(day) - offset) / width)

    def boundary(k):
        return at(k * width + offset)

    def same(day, n):
        # SAME preserves the offset in the smallest shift period. Clamp
        # it to the final day when the destination period is shorter.
        previous = index(day)
        target = previous + n * width
        shifted = F.date_add(at(target), F.datediff(day, at(previous)))
        return F.least(shifted, F.date_sub(at(target + 1), 1))

    return ordinal, boundary, same


def submonth_periods(width, offset, pieces, span):
    def index(day):
        part = F.least(F.lit(pieces - 1), F.floor((F.dayofmonth(day) - 1) / span))
        return _month_index(day) * pieces + part

    def at(i):
        return F.date_add(_month_start(F.floor(i / pieces)), F.pmod(i, F.lit(pieces)).cast("int") * span)

    return _indexed_periods(index, at, width, offset)


def weekday_periods(width, offset, weekdays):
    sunday = F.lit("1959-12-27").cast("date")
    size = len(weekdays)
    ranks = [sum(day <= i for day in weekdays) - 1 for i in range(7)]
    consecutive = weekdays[-1] - weekdays[0] == size - 1

    def ordinal(day):
        distance = F.datediff(day, sunday)
        if consecutive:
            # Start the week on the first working day. Each weekend day
            # belongs to the last working day of that same week.
            distance = distance - weekdays[0]
            rank = F.least(F.pmod(distance, F.lit(7)), F.lit(size - 1))
        else:
            rank = _lookup(ranks, F.pmod(distance, F.lit(7)))
        index = F.floor(distance / 7) * size + rank - offset
        return index if width == 1 else F.floor(index / width)

    def boundary(k):
        i = k * width + offset
        rank = F.pmod(i, F.lit(size))
        slot = rank + weekdays[0] if consecutive else _lookup(weekdays, rank)
        delta = F.floor(i / size) * 7 + slot
        return F.date_add(sunday, _bounded(delta, 1_000_000_000))

    def same(day, n):
        # SAME repeats every working week. Resolve the partial week once
        # while building the plan, including the clamp for shorter weekends.
        # Spark needs only one lookup per row, even for split weekends.
        def start(index):
            week, slot = divmod(index, size)
            return week * 7 + weekdays[slot]

        distance = F.datediff(day, sunday)
        if width % size == 0:
            delta = n * (width // size * 7)
        else:
            shifts = []
            for day_num, rank in enumerate(ranks):
                within = day_num - start(rank)
                for step in range(size):
                    target = rank + step
                    shifts.append(min(start(target) + within, start(target + 1) - 1) - day_num)
            steps = n * width
            slot = F.pmod(distance, F.lit(7)) * size + F.pmod(steps, F.lit(size))
            delta = F.floor(steps / size) * 7 + _lookup(shifts, slot)
        return F.date_add(sunday, _bounded(distance + delta, 1_000_000_000))

    return ordinal, boundary, same


def _iso_year(day):
    # The Thursday of an ISO week determines its ISO year.
    return F.year(F.date_add(F.trunc(day, "week"), 3))


def _iso_start(year):
    jan4 = F.make_date(_bounded(year, 5_000_000), F.lit(1), F.lit(4))
    return F.trunc(jan4, "week")


def iso_periods(years, offset):
    def boundary(k):
        return F.date_add(_iso_start(1960 + k * years), offset * 7)

    def index(day):
        candidate = F.floor((_iso_year(day) - 1960 - offset // 52) / years)
        if not offset:
            return candidate
        # The shifted start can cross a 53-week year.
        return (F.when(day < boundary(candidate), candidate - 1)
                .when(day >= boundary(candidate + 1), candidate + 1).otherwise(candidate))

    return _indexed_periods(index, boundary, 1, 0)


def retail_periods(width, offset, weeks):
    months = [sum(w <= i for w in weeks) - 1 for i in range(53)]

    def index(day):
        return (_iso_year(day) - 1960) * 12 + _lookup(months, F.weekofyear(day) - 1)

    def at(i):
        start = _iso_start(1960 + F.floor(i / 12))
        return F.date_add(start, _lookup(weeks, F.pmod(i, F.lit(12))) * 7)

    return _indexed_periods(index, at, width, offset)


def _add_seconds(stamp, seconds):
    # Stay on the local clock even when a calendar day has 23 or 25 hours.
    # MAKE_INTERVAL coerces seconds to DECIMAL(18,6) before TRY_ADD can
    # handle overflow. Split off whole days first, including negative shifts.
    days = _bounded(F.floor(seconds / 86400), 106_751_991)
    remainder = F.pmod(seconds, F.lit(86400))
    return F.try_add(stamp.cast("timestamp_ntz"), F.make_interval(days=days, secs=remainder))


def _midnight(day):
    # A DATE can span millions of years. Spark raises even outside ANSI mode
    # if casting it to microseconds would overflow before TRY_ADD runs.
    # Keep enough room for the local time and the session's UTC offset.
    valid = F.unix_date(day).between(-106_751_990, 106_751_989)
    return F.when(valid, day.cast("timestamp_ntz"))


def clock_periods_ntz(width, offset, scale):
    """Bucket wall-clock values without passing through an instant or a session zone."""
    origin = F.lit("1960-01-01 00:00:00").cast("timestamp_ntz")
    span = width * scale

    def ordinal(stamp):
        # Use whole clock units, ignoring lower-order fields for boundary counts.
        units = F.datediff(stamp, origin).cast("long") * (86400 // scale)
        units += F.hour(stamp) * (3600 // scale)
        if scale <= 60:
            units += F.minute(stamp) * (60 // scale)
        if scale == 1:
            units += F.second(stamp)
        return F.floor((units - offset) / width)

    def boundary(k, tail=0):
        return _add_seconds(origin, k * span + tail + offset * scale)

    def same(stamp, n):
        return _add_seconds(stamp, n * span)

    return ordinal, boundary, same


def clock_periods(width, offset, scale):
    local_ordinal, local_boundary, local_same = clock_periods_ntz(width, offset, scale)
    span = width * scale
    # On a UTC session the origin and shift are constant Unix seconds. Use
    # whole seconds for floor division, even one microsecond before 1970.
    base = offset * scale - 315_619_200
    utc = F.current_timezone() == "UTC"

    def ordinal(stamp):
        return F.when(utc, F.floor((F.unix_seconds(stamp) - base) / span)).otherwise(local_ordinal(stamp))

    def boundary(k, tail=0):
        # Fuse the alignment with the shift. In particular END does not
        # need to build the next timestamp and subtract a second from it.
        seconds = k * span + tail
        direct = F.timestamp_micros(F.try_multiply(seconds + base, F.lit(1_000_000)))
        local = local_boundary(k, tail)
        return F.when(utc, direct).otherwise(local.cast("timestamp"))

    def same(stamp, n, *, wall_clock=False):
        seconds = n * span
        local = local_same(stamp, n)
        if wall_clock:
            return local
        delta = F.try_multiply(seconds, F.lit(1_000_000))
        direct = F.timestamp_micros(F.try_add(F.unix_micros(stamp), delta))
        return F.when(utc, direct).otherwise(local.cast("timestamp"))

    return ordinal, boundary, same


def _shift_days(stamp, delta):
    micros = F.try_multiply(delta.cast("long"), F.lit(86_400_000_000))
    return F.timestamp_micros(F.try_add(F.unix_micros(stamp), micros))


def _complete(count, start, end, anniversary):
    # Compare the full timestamp, retaining the fractional second on a tie.
    correction = (F.when((end > start) & (anniversary > end), -1)
                  .when((end < start) & (anniversary < end), 1).otherwise(0))
    return count + correction


def _select_count(method, count, complete):
    if not isinstance(method, str):
        option = F.upper(F.trim(method))
        complete = (F.when(option.isin("C", "CONT", "CONTINUOUS"), complete)
                    .when(option.isin("D", "DISC", "DISCRETE"), count))
    return complete.cast("double")


def native_intck_ntz(calendar, start, end, method, *, timestamp=False, clock=0):
    ordinal, _, same = calendar
    first, last = (start.cast("date"), end.cast("date")) if timestamp else (start, end)
    count = (ordinal(last) - ordinal(first)).cast("long")
    if isinstance(method, str) and method == "DISCRETE":
        return count.cast("double")
    anniversary = same(first, count)
    if timestamp:
        anniversary = F.try_add(start, F.make_interval(days=F.datediff(anniversary, first)))
    return _select_count(method, count, _complete(count, start, end, anniversary))


def native_intck(calendar, start, end, method, *, timestamp=False, clock=0):
    ordinal, _, same = calendar
    first, last = (timestamp_date(start), timestamp_date(end)) if timestamp else (start, end)
    count = (ordinal(last) - ordinal(first)).cast("long")
    if isinstance(method, str) and method == "DISCRETE":
        return count.cast("double")
    if timestamp or clock:
        # Spark folds the zone test. Only the local path needs wall-clock
        # fields. In a DST gap compare before resolving the local time.
        left, right = start.cast("timestamp_ntz"), end.cast("timestamp_ntz")
        if timestamp:
            delta = F.datediff(same(first, count), first)
            direct = _shift_days(start, delta)
            local = F.try_add(left, F.make_interval(days=delta))
        else:
            direct = same(start, count)
            local = same(left, count, wall_clock=True)
        complete = F.when(F.current_timezone() == "UTC", _complete(count, start, end, direct)).otherwise(
            _complete(count, left, right, local))
    else:
        complete = _complete(count, start, end, same(start, count))
    return _select_count(method, count, complete)


def native_intnx(calendar, start, increment, alignment, *, timestamp=False, clock=0):
    def add_days(delta):
        local = F.try_add(start.cast("timestamp_ntz"), F.make_interval(days=delta))
        return F.when(F.current_timezone() == "UTC", _shift_days(start, delta)).otherwise(local.cast("timestamp"))

    day = timestamp_date(start) if timestamp else start
    result = _intnx(calendar, day, increment, alignment, add_days if timestamp else None, clock)
    return result.cast("timestamp") if timestamp or clock else result


def native_intnx_ntz(calendar, start, increment, alignment, *, timestamp=False, clock=0):
    def add_days(delta):
        return F.try_add(start, F.make_interval(days=delta))

    day = start.cast("date") if timestamp else start
    return _intnx(calendar, day, increment, alignment, add_days if timestamp else None, clock)


def _intnx(calendar, day, increment, alignment, add_days, clock):
    """Use DATE for calendar boundaries and reapply the clock for SAME."""
    ordinal, boundary, same = calendar
    valid = increment.between(-1_000_000_000, 1_000_000_000) & (increment == F.floor(increment))
    n = F.when(valid, increment.cast("long"))
    timestamp = add_days is not None
    dynamic = not isinstance(alignment, str)
    if dynamic or alignment == "SAME":
        shifted = same(day, n)
        if timestamp:
            shifted = add_days(F.datediff(shifted, day))
        if not dynamic:
            return shifted
    target = ordinal(day) + n
    if clock and not dynamic:
        tail = {"BEGINNING": 0, "MIDDLE": (clock - 1) // 2, "END": clock - 1}
        return boundary(target, tail[alignment])
    first = boundary(target)
    if timestamp:
        first = _midnight(first)
    if not dynamic and alignment == "BEGINNING":
        return first
    following = None if clock else boundary(target + 1)
    if timestamp:
        following = _midnight(following)
    if clock:
        last = boundary(target, clock - 1)
    elif timestamp:
        last = _add_seconds(following, F.lit(-1))
    else:
        last = F.date_sub(following, 1)
    if not dynamic and alignment == "END":
        return last
    if clock:
        middle = boundary(target, (clock - 1) // 2)
    elif timestamp:
        middle = _add_seconds(first, F.datediff(following, first).cast("long") * 43200 - 1)
    else:
        middle = F.date_add(first, F.floor(F.datediff(last, first) / 2).cast("int"))
    if dynamic:
        option = F.upper(F.trim(alignment))
        middle = (F.when(option.isin("B", "BEGINNING"), first)
                  .when(option.isin("M", "MIDDLE"), middle)
                  .when(option.isin("E", "END"), last)
                  .when(option.isin("S", "SAME", "SAMEDAY"), shifted))
    return middle
