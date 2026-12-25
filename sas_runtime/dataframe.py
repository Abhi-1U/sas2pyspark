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

"""Native Spark Column builders for typed SAS DATA-step plans."""

import sys

from pyspark.sql import Window, functions as F
from pyspark.sql.types import ArrayType, DoubleType, StructField, StructType

from ._columns import char_pad, number


def sas_days(value):
    return F.datediff(value, F.lit("1960-01-01")).cast("double")


def spark_date(days):
    return F.date_add(F.lit("1960-01-01").cast("date"), days.cast("int"))


def shift_date(day, amount):
    """Apply a bounded day offset, keeping the date column native."""
    offset = F.when(amount.between(-1_000_000_000, 1_000_000_000), amount.cast("int"))
    return F.date_add(day, offset)


def shift_datetime_ntz(stamp, amount):
    """Add SAS seconds on the local timeline, including nonexistent DST hours."""
    seconds = F.when(amount.between(-999_999_999_999, 999_999_999_999), amount.cast("decimal(18,6)"))
    return F.try_add(stamp.cast("timestamp_ntz"), F.make_interval(secs=seconds))


def shift_datetime(stamp, amount):
    """Add seconds in local wall-clock time, including fractional seconds."""
    seconds = F.when(amount.between(-999_999_999_999, 999_999_999_999), amount.cast("decimal(18,6)"))
    # Match MAKE_INTERVAL's rounding to microseconds before conversion.
    # Spark folds the session-zone test, keeping DST arithmetic outside UTC.
    micros = (seconds * 1_000_000).cast("long")
    # DHMS supplies a DATE at midnight, while shifts take a TIMESTAMP.
    utc = F.timestamp_micros(F.try_add(F.unix_micros(stamp.cast("timestamp")), micros))
    local = F.try_add(stamp.cast("timestamp_ntz"), F.make_interval(secs=seconds)).cast("timestamp")
    return F.when(F.current_timezone() == "UTC", utc).otherwise(local)


def clock_seconds(stamp):
    """Local seconds since midnight. Keep microseconds exact for subtraction."""
    return F.hour(stamp) * 3600 + F.minute(stamp) * 60 + F.date_part(F.lit("SECOND"), stamp)


def elapsed_seconds_ntz(left, right):
    """Use calendar fields directly. Neither operand represents an instant."""
    days = F.datediff(left, right).cast("long")
    return (days * 86400 + (clock_seconds(left) - clock_seconds(right))).cast("double")


def elapsed_seconds(left, right):
    """SAS wall-clock difference, independent of the date used as the epoch."""
    days = F.datediff(left, right).cast("long")
    local = (days * 86400 + (clock_seconds(left) - clock_seconds(right))).cast("double")
    # UTC has fixed-length days. Fall back to calendar subtraction for a
    # timestamp span too large for a signed 64-bit microsecond difference.
    delta = F.try_subtract(F.unix_micros(left.cast("timestamp")), F.unix_micros(right.cast("timestamp")))
    return F.when((F.current_timezone() == "UTC") & delta.isNotNull(), delta / 1_000_000.).otherwise(local)


def sas_seconds(value):
    """SAS uses the local clock, including fractional seconds, even across DST."""
    return (sas_days(value.cast("date")) * 86400.0 + F.hour(value) * 3600 + F.minute(value) * 60
            + F.date_part(F.lit("SECOND"), value).cast("double"))


def spark_timestamp(seconds):
    """Add SAS seconds on the wall clock before resolving the session time zone."""
    epoch = F.lit("1960-01-01 00:00:00").cast("timestamp_ntz")
    return (epoch + F.make_interval(secs=seconds.cast("decimal(18,6)"))).cast("timestamp")


def spark_timestamp_ntz(seconds):
    """The SAS epoch is a wall-clock value, with no zone or offset."""
    return shift_datetime_ntz(F.lit("1960-01-01 00:00:00"), seconds)


def timestamp_date(stamp):
    """Extract a calendar date. Spark folds the session zone test at planning time."""
    # UTC has fixed length days. Floor whole seconds so even the last
    # microsecond before a pre-epoch midnight belongs to the correct date.
    days = F.floor(F.unix_seconds(stamp) / 86400.0).cast("int")
    return F.when(F.current_timezone() == "UTC", F.date_from_unix_date(days)).otherwise(stamp.cast("date"))


def shift_timestamp_months(stamp, months):
    """INTNX SAME preserves the local time, including fractional seconds."""
    day = timestamp_date(stamp)
    delta = F.datediff(F.add_months(day, months), day).cast("long")
    micros = F.try_multiply(delta, F.lit(86_400_000_000))
    utc = F.timestamp_micros(F.try_add(F.unix_micros(stamp), micros))
    local = F.try_add(stamp, F.make_interval(months=months))
    return F.when(F.current_timezone() == "UTC", utc).otherwise(local)


def date_frame(frame, *fields, numeric=False):
    """Adapt declared date fields only when the physical type differs."""
    selected = {f.lower() for f in fields}
    updates = {}
    for name, dtype in frame.dtypes:
        if name.lower() not in selected or (not numeric and dtype == "date"):
            continue
        value = F.col("`" + name.replace("`", "``") + "`")
        if dtype in ("date", "timestamp", "timestamp_ntz"):
            day = value.cast("date")
        elif dtype == "string":
            text = F.trim(value)
            day = F.coalesce(
                F.when(text.rlike(r"^\d{4}-\d{1,2}-\d{1,2}([ T].*)?$"),
                       F.try_to_timestamp(F.split(text, "[ T]")[0], F.lit("yyyy-M-d")).cast("date")),
                F.when(text.rlike(r"^\d{8}$"), F.try_to_timestamp(text, F.lit("yyyyMMdd")).cast("date")),
                F.when(text.rlike(r"^\d{1,2}[a-zA-Z]{3}\d{4}$"),
                       F.try_to_timestamp(text, F.lit("dMMMyyyy")).cast("date")),
                F.when(text.rlike(r"^[+-]?\d{1,7}([.]\d+)?$"), spark_date(text.cast("double"))))
        elif numeric:
            continue
        else:
            day = spark_date(value)
        updates[name] = sas_days(day) if numeric else day
    return frame.withColumns(updates) if updates else frame


def datetime_frame(frame, *fields, numeric=False):
    selected = {f.lower() for f in fields}
    updates = {}
    for name, dtype in frame.dtypes:
        if name.lower() not in selected:
            continue
        value = F.col("`" + name.replace("`", "``") + "`")
        if dtype == "timestamp":
            if not numeric:
                continue
            stamp = value
        elif dtype in ("date", "timestamp_ntz"):
            stamp = value.cast("timestamp")
        elif dtype == "string":
            stamp = F.try_to_timestamp(value)
        elif numeric:
            continue
        else:
            stamp = spark_timestamp(value)
        updates[name] = sas_seconds(stamp) if numeric else stamp
    return frame.withColumns(updates) if updates else frame


def datetime_ntz_frame(frame, *fields, numeric=False):
    """Preserve local fields through native plans and numeric SQL fallbacks."""
    selected = {f.lower() for f in fields}
    updates = {}
    for name, dtype in frame.dtypes:
        if name.lower() not in selected or (not numeric and dtype == "timestamp_ntz"):
            continue
        quoted = "`" + name.replace("`", "``") + "`"
        value = F.col(quoted)
        if dtype == "string":
            # try_to_timestamp follows spark.sql.timestampType and can resolve
            # a nonexistent local hour before it ever reaches the NTZ column.
            stamp = F.expr(f"try_cast({quoted} as timestamp_ntz)")
        elif dtype in ("timestamp_ntz", "timestamp", "date"):
            stamp = value.cast("timestamp_ntz")
        elif numeric:
            continue
        else:
            stamp = spark_timestamp_ntz(value)
        updates[name] = sas_seconds(stamp) if numeric else stamp
    return frame.withColumns(updates) if updates else frame


def align_column_schema(frames, *, character=None, numeric=(), dates=(), datetimes=(), binary=(), resize=None,
                        positional=False, longs=(), native_temporal=False, timestamp_type="timestamp"):
    """Stack inputs, preserving duplicates. SET matches by name and SQL UNION ALL
    matches by position using the first SELECT's names.

    Binary columns retain their exact bytes and use typed NULL for absent fields.
    Character widths are in bytes. Only inputs listed in resize (by zero-based
    position) need width conversion. Native mode preserves DATE and TIMESTAMP,
    including typed nulls. Already aligned frames need no projection.
    """
    frames = list(frames)
    if not frames:
        raise ValueError("SET requires at least one input")
    character = character or {}
    resize = resize or {}
    targets = {}
    for kind, names in (("string", character), ("double", numeric), ("long", longs), ("binary", binary),
                        ("date", dates), ("datetime", datetimes)):
        for name in names:
            key = name.lower()
            if key in targets:
                raise ValueError(f"Duplicate SET column: {name}")
            targets[key] = (name, kind)

    order = {}
    schemas = []
    first = frames[0].schema if positional else None
    for frame in frames:
        if positional and len(frame.schema) != len(targets):
            raise ValueError("UNION ALL requires equal column counts")
        fields = {}
        for index, field in enumerate(frame.schema):
            key = (first[index] if positional else field).name.lower()
            if key in fields:
                raise ValueError(f"Ambiguous SET column: {field.name}")
            fields[key] = field
            if key in targets:
                order[key] = targets[key]
        schemas.append(fields)
    if not targets or len(order) != len(targets):
        raise ValueError("Alignment requires each declared column in at least one input")

    def ref(name):
        return F.col("`" + name.replace("`", "``") + "`")

    def align(frame, fields, widths):
        changes = {}
        for key, (name, kind) in order.items():
            field = fields.get(key)
            target = kind if kind in ("string", "binary", "long") else "double"
            if native_temporal and kind in ("date", "datetime"):
                target = "date" if kind == "date" else timestamp_type
            if field is None:
                missing = F.lit(" " * character[name]) if kind == "string" else F.lit(None).cast(target)
                changes[key] = missing.alias(name)
                continue
            actual = field.dataType.typeName()
            if actual == target and field.name == name and name not in widths:
                continue
            value = ref(field.name)
            if name in widths and kind == "string":
                value = char_pad(value, character[name])
            elif target in ("date", "timestamp", "timestamp_ntz"):
                if actual in ("date", "timestamp", "timestamp_ntz", "string"):
                    value = value.cast(target)
                elif target == "date":
                    value = F.date_add(F.lit("1960-01-01").cast("date"), value.cast("int"))
                else:
                    epoch = F.lit("1960-01-01 00:00:00").cast("timestamp_ntz")
                    value = (epoch + F.make_interval(secs=value.cast("decimal(18,6)"))).cast(target)
            elif kind == "date" and actual == "date":
                value = F.datediff(value, F.lit("1960-01-01")).cast("double")
            elif kind == "datetime" and actual in ("timestamp", "timestamp_ntz"):
                # Use local wall-clock time, as in SAS, including fractional seconds.
                days = F.datediff(value.cast("date"), F.lit("1960-01-01"))
                value = (days * 86400.0 + F.hour(value) * 3600 + F.minute(value) * 60
                         + F.date_part(F.lit("SECOND"), value).cast("double"))
            elif actual != target:
                value = value.cast(target)
            changes[key] = value.alias(name)
        if not changes and len(fields) == len(order):
            return frame
        return frame.select(*(changes[key] if key in changes else ref(name)
                              for key, (name, _) in order.items()))

    result = None
    for i, (frame, fields) in enumerate(zip(frames, schemas)):
        rows = align(frame, fields, set(resize.get(i, ())))
        result = rows if result is None else result.unionByName(rows)
    return result


def finite(value):
    """Turn a SAS numeric overflow or NaN into ordinary missing."""
    value = number(value)
    return F.when(F.abs(value) <= sys.float_info.max, value)


def _summary_pairs(value, mass):
    """One entry per contributing row, including when FREQ is very large."""
    item = F.struct(value.cast("double").alias("x"), mass.cast("double").alias("w"))
    return F.collect_list(F.when(value.isNotNull() & (mass > 0), item))


def _window_estimates(frame):
    """Return the optimized plan, row count and byte estimate without a Spark action."""
    try:
        plan = frame._jdf.queryExecution().optimizedPlan()
        stats = plan.stats()
        rows = stats.rowCount()
        size = int(str(stats.sizeInBytes()))
        # Spark uses Long.MaxValue for sources with no statistics. Plan
        # projections can scale that sentinel up or down by a width ratio.
        return plan, int(str(rows.get())) if rows.isDefined() else 0, size if size < 2**60 else 0
    except (AttributeError, NotImplementedError):
        return None, 0, 0


def _large_window(rows, size):
    # Cached frames can be highly compressed even for large populations.
    return rows >= 2_000_000 or size >= 64 * 1024**2


def _use_distributed(frame, strategy):
    """Choose without a count action. Unknown estimates keep lazy WORK lazy."""
    if strategy != "auto":
        if strategy not in ("distributed", "single"):
            raise ValueError("Unknown global window strategy: " + strategy)
        return strategy == "distributed"
    _, rows, size = _window_estimates(frame)
    return _large_window(rows, size)


def rank_strategies(frame, values):
    """Choose an exact rank implementation per VAR in one ungrouped PROC RANK."""
    plan, rows, size = _window_estimates(frame)
    if not _large_window(rows, size):
        return dict.fromkeys(values, "single")
    # Do not trade a large shuffle for an unbounded single-executor sort.
    max_rows = 8_000_000
    if rows >= max_rows or size >= 256 * 1024**2:
        return dict.fromkeys(values, "distributed")

    def choose(distinct, total):
        # Missing keys don't enter the lookup, but the single window sorts
        # every row. Compare the lookup size to the entire input.
        if total < max_rows and distinct >= 0.8 * total:
            return "single"
        return "distributed"

    modes = {}
    if rows:
        # Bind statistics to output attributes, not to rendered expressions.
        stats = plan.stats().attributeStats()
        if not stats.isEmpty():
            output = plan.output()
            positions = {name.lower(): i for i, name in enumerate(frame.columns)}
            for name in values:
                index = positions.get(name.lower())
                if index is None:
                    continue
                stat = stats.get(output.apply(index))
                if stat.isDefined() and stat.get().distinctCount().isDefined():
                    modes[name] = choose(int(str(stat.get().distinctCount().get())), rows)

    # One parallel aggregate for all unknown columns. Normalize NaN and
    # calendar values exactly as for ranking. Only the estimates reach Python.
    missing = [name for name in values if name not in modes]
    if missing:
        estimates = frame.agg(F.count("*"), *(
            F.approx_count_distinct(values[name]) for name in missing)).first()
        for i, name in enumerate(missing, 1):
            modes[name] = choose(estimates[i], estimates[0])
    return modes


def _range_prefix(frame, target, order, *, weight=None, population=None):
    """Exact ordered prefix over ranges. Only one total per range reaches Python."""
    from pyspark.sql import DataFrame

    spark = frame.sparkSession
    configured = spark.conf.get("spark.sql.shuffle.partitions")
    count = int(configured) if configured.isdigit() else spark.sparkContext.defaultParallelism
    used = {name.lower() for name in frame.columns} | {target.lower()}
    bucket = "__sas_range"
    while bucket in used:
        bucket += "_"
    ranged = frame.repartitionByRange(count, *order).withColumn(bucket, F.spark_partition_id())
    # Independent range exchanges can sample different boundaries. Both
    # reads must use the same shuffle, even with exchange reuse disabled.
    # Keep internal rows in the JVM, with no Python row serialization or
    # persistent cache. Catalyst must not push filters into the shared range.
    jdf = ranged._jdf
    shared = DataFrame(spark._jsparkSession.internalCreateDataFrame(
        jdf.queryExecution().toRdd(), jdf.schema(), False), spark)
    mass = F.count(F.lit(1)) if weight is None else F.sum(weight)
    totals = shared.groupBy(bucket).agg(mass.alias("mass")).collect()
    # A range sampler may create fewer ranges than requested. Avoid a huge
    # expression when a nearly constant rank has only a handful of keys.
    sizes = [0] * (1 + max((part for part, _ in totals), default=0))
    for part, size in totals:
        sizes[part] = size
    if population:
        shared = shared.withColumn(population, F.lit(sum(sizes)).cast("long"))
    offsets = [0]
    for size in sizes[:-1]:
        offsets.append(offsets[-1] + size)
    preceding = F.array(*[F.lit(n).cast("long") for n in offsets])[F.col(bucket)]
    window = Window.partitionBy(bucket).orderBy(*order).rowsBetween(
        Window.unboundedPreceding, Window.currentRow)
    return shared.withColumn(target, preceding + mass.over(window)).drop(bucket)


def with_row_counter(frame, target, order, strategy="auto"):
    """A zero-based seed and unconditional unit increment yield ranks 1..N."""
    if _use_distributed(frame, strategy):
        numbered = _range_prefix(frame, target, order)
        return numbered.withColumn(target, numbered[target].cast("double"))
    window = Window.orderBy(*order).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return frame.withColumn(target, F.count(F.lit(1)).over(window).cast("double"))


def with_global_rank(frame, target, value, *, ties="MEAN", method=None, groups=None,
                     descending=False, strategy="auto", source=None):
    """Exact PROC RANK for a normalized numeric or calendar column without BY."""
    def ordered(column):
        return column.desc_nulls_last() if descending else column.asc_nulls_last()

    def score(low, high, population):
        if ties == "MEAN":
            position = (low + high) / 2.0
        else:
            position = low if ties == "LOW" else high
        if method == "GROUPS":
            return F.floor(F.try_divide(position * float(groups), population + 1.0))
        if method == "NPLUS1":
            return F.try_divide(position, population + 1.0)
        if method == "PERCENT":
            return F.try_divide(position * 100.0, population)
        if method == "FRACTION":
            return F.try_divide(position, population)
        return position

    base = source if source is not None else frame
    if not _use_distributed(base, strategy):
        group = Window.partitionBy()
        order = group.orderBy(ordered(value))
        present = value.isNotNull()
        if ties == "DENSE":
            rank = F.when(present, F.dense_rank().over(order))
            if not method:
                return frame.withColumn(target, rank.cast("double"))
            # Stage the nonmissing ranks before computing their maximum.
            ranked = frame.withColumn(target, rank)
            high = F.col(target)
            result = score(high, high, F.max(high).over(group))
            return ranked.withColumn(target, result.cast("double"))
        high = F.count(value).over(order.rangeBetween(Window.unboundedPreceding, Window.currentRow))
        result = score(F.rank().over(order), high, F.count(value).over(group) if method else None)
        return frame.withColumn(target, F.when(present, result).cast("double"))

    # Collapse equal values before the range exchange so peers always get
    # the same rank. Dense ranks count distinct values, all others count rows.
    used = {name.lower() for name in frame.columns}
    key = "__sas_rank_value"
    while key in used or key == target.lower():
        key += "_"
    keys = base.select(value.alias(key)).filter(F.col(key).isNotNull())
    if ties == "DENSE":
        buckets = keys.distinct().withColumn("weight", F.lit(1).cast("long"))
    else:
        buckets = keys.groupBy(key).agg(F.count("*").alias("weight"))
    ranked = _range_prefix(buckets, "high", [ordered(F.col(key))], weight=F.col("weight"),
                           population="population" if method else None)
    high = F.col("high")
    low = high - F.col("weight") + 1
    result = score(low, high, F.col("population") if method else None)
    lookup = ranked.select(key, result.cast("double").alias(target))
    # Excluded missing keys must survive the join with a missing rank.
    return frame.withColumn(key, value).join(lookup, key, "left").drop(key)


def summary_percentile(value, mass, percent):
    """SAS QNTLDEF=5 or its weighted empirical distribution analogue."""
    items = F.sort_array(_summary_pairs(value, mass))
    # Sum in the same order as the scan. A boundary exactly at the target
    # takes the midpoint of the adjacent observations, even with FREQ.
    target = F.aggregate(items, F.lit(0.0), lambda total, row: total + row.w) * (percent / 100.0)
    empty = F.lit(None).cast("double")
    seed = F.struct(target.alias("target"), F.lit(0.0).alias("total"),
                    empty.alias("previous"), empty.alias("answer"))

    def advance(state, row):
        midpoint = state.previous / 2.0 + row.x / 2.0
        found = F.when(state.total == state.target, midpoint).otherwise(row.x)
        answer = F.when(state.total + row.w > state.target, found)
        return F.struct(state.target.alias("target"), (state.total + row.w).alias("total"),
                        row.x.alias("previous"), F.coalesce(state.answer, answer).alias("answer"))

    return F.aggregate(items, seed, advance, lambda state: state.answer)


def summary_variance(value, mass, divisor):
    """Weighted central second moment, avoiding subtraction of large raw moments."""
    seed = F.struct(F.lit(0.0).alias("w"), F.lit(0.0).alias("mean"), F.lit(0.0).alias("m2"))

    def advance(state, row):
        total = state.w + row.w
        fraction = row.w / total
        diff = row.x - state.mean
        mean = state.mean + fraction * diff
        m2 = state.m2 + (state.w * fraction) * diff * diff
        return F.struct(total.alias("w"), mean.alias("mean"), m2.alias("m2"))

    result = F.aggregate(_summary_pairs(value, mass), seed, advance)
    return F.when((divisor > 0) & (result.w > 0), finite(F.try_divide(result.m2, divisor)))


def array_index(value, lower, upper):
    """Translate a SAS subscript into a checked, one-based Spark index."""
    value = number(value)
    low = value >= lower if lower > 0 else value > lower - 1
    high = value <= upper if upper < 0 else value < upper + 1
    return F.when(low & high, (value.cast("long") - lower + 1).cast("int")).otherwise(
        F.raise_error(F.lit("SAS array subscript out of range")).cast("int")
    )


def _loop_bound(value, label, *, nonzero=False):
    value = number(value)
    valid = value.between(-(2**53 - 1), 2**53 - 1) & (value == F.floor(value))
    if nonzero:
        valid &= value != 0
    return F.when(valid, value.cast("long")).otherwise(
        F.raise_error(F.lit(f"Invalid SAS DO {label}")).cast("long")
    )


def _loop_items(start, stop, increment):
    start = _loop_bound(start, "start")
    stop = _loop_bound(stop, "stop")
    step = _loop_bound(increment, "increment", nonzero=True)
    in_range = ((step > 0) & (start <= stop)) | ((step < 0) & (start >= stop))
    items = F.when(in_range, F.sequence(start, stop, step)).otherwise(F.array().cast("array<long>"))
    return items, step


def do_sequence(start, stop, increment):
    """Independent counted DO indices, including the SAS exit-index check."""
    items, step = _loop_items(start, stop, increment)
    return F.transform(items, lambda i: F.when(F.abs(i + step) <= 2**53, i.cast("double")).otherwise(
        F.raise_error(F.lit("SAS DO index exceeds exact integer range")).cast("double")))


def do_final(start, stop, increment, initial, advance, index):
    """Fold a counted DO without OUTPUT, retaining the exit index on zero trips."""
    items, step = _loop_items(start, stop, increment)
    fields = tuple(initial)

    def pack(values):
        return F.struct(*[number(values[name]).alias(name) for name in fields])

    def iterate(state, item):
        updates = advance(state, item.cast("double"))
        next_index = F.when(F.abs(item + step) <= 2**53, (item + step).cast("double")).otherwise(
            F.raise_error(F.lit("SAS DO index exceeds exact integer range")).cast("double")
        )
        return pack({**updates, index: next_index})

    return F.aggregate(items, pack({**initial, index: start}), iterate)


def do_fold(start, stop, increment, initial, advance, index, *, can_leave=False):
    """Fold a typed PDV with nested loops and optional OUTPUT snapshots."""
    items, step = _loop_items(start, stop, increment)

    def iterate(state, item):
        current = item.cast("double")
        values = state["state"] if can_leave else state
        updated = advance(values.withField(index, current), current)
        next_index = F.when(F.abs(item + step) <= 2**53, (item + step).cast("double")).otherwise(
            F.raise_error(F.lit("SAS DO index exceeds exact integer range")).cast("double")
        )
        if can_leave:
            # LEAVE retains the current index. Bypass the remaining body
            # evaluations, including any checked subscript or nested loop.
            def increment(result):
                next_state = result["state"].withField(index, next_index)
                return F.when(result["exited"], result).otherwise(result.withField("state", next_state))

            return F.when(state["exited"], state).otherwise(F.transform(F.array(updated), increment)[0])
        return updated.withField(index, next_index)

    seed = initial.withField(index, number(start))
    if can_leave:
        seed = F.struct(seed.alias("state"), F.lit(False).alias("exited"))
        return F.aggregate(items, seed, iterate, lambda result: result["state"])
    return F.aggregate(items, seed, iterate)


def do_conditional(initial, advance, condition, *, until=False, can_leave=False):
    """Run WHILE (pre-test) or UNTIL (post-test) on each row's own state."""
    def checked(state):
        test = F.coalesce(condition(state), F.lit(False))
        return F.struct(state.alias("state"), (~test if until else test).alias("active"))

    def returned(result):
        # LEAVE bypasses the next WHILE/UNTIL test too.
        stopped = F.struct(result["state"].alias("state"), F.lit(False).alias("active"))
        return F.when(result["exited"], stopped).otherwise(checked(result["state"]))

    def finish(acc):
        return F.when(acc["active"], F.raise_error(F.lit(
            "SAS DO loop exceeded 1000000 iterations"))).otherwise(acc["state"])

    # Spark has no early exit from aggregate. Skip completed blocks as a unit
    # so a short loop never scans a million elements or allocates that array.
    def block(seed, level):
        def step(acc, _):
            if level == 1:
                updated = F.transform(F.array(advance(acc["state"])), returned if can_leave else checked)[0]
            else:
                updated = block(acc, level - 1)
            return F.when(acc["active"], updated).otherwise(acc)

        return F.aggregate(F.sequence(F.lit(1), F.lit(10)), seed, step,
                           finish if level == 6 else None)

    seed = F.struct(initial.alias("state"), F.lit(True).alias("active")) if until else checked(initial)
    return block(seed, 6)


def do_rows(start, stop, increment, initial, advance, index):
    """Build one array of OUTPUT snapshots per input row.

    The generated advance function builds native Column expressions on the
    driver. Spark evaluates the fold, including the carried values, in order.
    Each iteration emits one snapshot at the end of its body.
    """
    items, step = _loop_items(start, stop, increment)
    fields = tuple(initial)
    row_type = StructType([StructField(name, DoubleType()) for name in fields])
    empty_rows = F.array().cast(ArrayType(row_type))

    def pack(values):
        return [number(values[name]).alias(name) for name in fields]

    seed = F.struct(*pack(initial), empty_rows.alias("rows"))

    def iterate(state, item):
        updates = advance(state, item.cast("double"))
        next_index = F.when(F.abs(item + step) <= 2**53, (item + step).cast("double")).otherwise(
            F.raise_error(F.lit("SAS DO index exceeds exact integer range")).cast("double")
        )
        # Attach validation to the snapshot so Spark still checks it when the
        # step never reads the index after the counted loop.
        snapshot = F.when(next_index.isNotNull(), F.struct(*pack(updates)))
        carried = {**updates, index: next_index}
        return F.struct(*pack(carried), F.concat(state["rows"], F.array(snapshot)).alias("rows"))

    return F.aggregate(items, seed, iterate)["rows"]


def do_calendar_fold(start, span, increment, initial, advance, index, *, shift, can_leave=False):
    """Count offsets from the starting calendar value and emit a typed index."""
    def step(state, offset):
        current = shift(start, offset)
        updated = advance(state.withField(index, current), current)
        if can_leave:
            return updated.withField("state." + index, offset)
        return updated.withField(index, offset)

    result = do_fold(F.lit(0.0), span, increment, initial, step, index, can_leave=can_leave)
    # Preserve the starting value on zero trips and the current index on LEAVE.
    return F.transform(F.array(result), lambda row: row.withField(index, shift(start, row[index])))[0]


def with_calendar_state(frame, target, value, order, initial, *, reset=None,
                        reset_value=None, seed_name=None, segment_name=None,
                        shift=None, extreme=None, round_step=None, missing_as_zero=False,
                        zero_value=None, partition_by=()):
    """Keep a retained day or timestamp in the window, summing only elapsed units."""
    window = Window.partitionBy(*partition_by).orderBy(*order)
    prefix = window.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    if reset is not None:
        seed = F.coalesce(reset_value, zero_value) if missing_as_zero else reset_value
        # Struct distinguishes an explicit reset to missing from no reset.
        frame = frame.withColumn(seed_name, F.when(reset, F.struct(seed.alias("value"))))
        frame = frame.withColumn(segment_name, F.count(F.col(seed_name)).over(prefix))
        groups = Window.partitionBy(*partition_by, F.col(segment_name))
        initial = F.coalesce(F.max(F.col(seed_name)).over(groups), F.struct(initial.alias("value")))["value"]
        prefix = groups.orderBy(*order).rowsBetween(Window.unboundedPreceding, Window.currentRow)

    if extreme == "max":
        result = F.greatest(initial, F.max(value).over(prefix))
    elif extreme == "min":
        result = F.least(initial, F.min(value).over(prefix))
    elif round_step is not None:
        values = F.collect_list(F.struct(value.alias("value"))).over(prefix)
        result = F.aggregate(values, initial, lambda total, row: round_step(total, row["value"]))
    else:
        offset = F.coalesce(value, F.lit(0.0)) if missing_as_zero else value
        result = shift(initial, F.sum(offset).over(prefix))
        if not missing_as_zero:
            result = F.when(F.count_if(value.isNull()).over(prefix) == 0, result)
    frame = frame.withColumn(target, result)
    return frame.drop(seed_name, segment_name) if reset is not None else frame


def with_running_state(frame, target, value, order, initial, *, reset=None,
                       reset_value=None, seed_name=None, segment_name=None,
                       rounding=None, missing_as_zero=False, extreme=None,
                       partition_by=()):
    """Build an ordered SAS accumulator with optional resets and rounding."""
    window = Window.partitionBy(*partition_by).orderBy(*order)
    prefix = window.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    initial = number(initial)
    value = number(value)
    if reset is not None:
        seed = number(reset_value)
        if missing_as_zero:
            seed = F.coalesce(seed, F.lit(0.0))
        frame = frame.withColumn(seed_name, F.when(reset, F.struct(seed.alias("value"))))
        frame = frame.withColumn(segment_name, F.count(F.col(seed_name)).over(prefix))
        groups = Window.partitionBy(*partition_by, F.col(segment_name))
        initial = F.coalesce(F.max(F.col(seed_name)).over(groups), F.struct(initial.alias("value")))["value"]
        prefix = groups.orderBy(*order).rowsBetween(Window.unboundedPreceding, Window.currentRow)

    if missing_as_zero:
        # The SAS sum statement can resume after an overflow. Spark's SUM
        # remains infinite for the rest of the window. Keep the normal
        # prefix sum, buffering only increments *after* the first overflow
        # in this reset segment. A plain retained addition stays missing.
        increment = F.coalesce(value, F.lit(0.0))
        total = finite(initial + F.sum(increment).over(prefix))
        frame = frame.withColumn(target, F.struct(total.alias("total"), increment.alias("increment")))
        state = F.col(target)
        previous = prefix.rowsBetween(Window.unboundedPreceding, -1)
        restart = F.max(state.total.isNull()).over(previous)
        frame = frame.withColumn(target, F.struct(state.total, state.increment, restart.alias("restart")))
        tail = F.collect_list(F.when(state.restart, state.increment)).over(prefix)
        resumed = F.aggregate(tail, F.lit(0.0), lambda acc, item: finite(F.coalesce(acc, F.lit(0.0)) + item))
        result = F.when(state.restart, resumed).otherwise(state.total)
    elif extreme == "max":
        result = F.greatest(initial, F.max(value).over(prefix))
    elif extreme == "min":
        result = F.least(initial, F.min(value).over(prefix))
    elif rounding is not None:
        from .functions import round as sas_round

        values = F.collect_list(F.struct(value.alias("value"))).over(prefix)
        result = F.aggregate(values, initial, lambda total, row: sas_round(total + row["value"], rounding))
    else:
        result = F.when(F.count(value).over(prefix) == F.count(F.lit(1)).over(prefix),
                        initial + F.sum(value).over(prefix))
    # A window SUM can overflow even when every input is finite. The next
    # statement (including MISSING) must see an ordinary SAS missing value.
    frame = frame.withColumn(target, result if missing_as_zero else finite(result))
    return frame.drop(seed_name, segment_name) if reset is not None else frame


def assert_unique(frame, keys, dataset):
    """Check an undeclared lookup key before writing any MERGE output."""
    grouped = frame.groupBy(*[key.alias(f"key_{i}") for i, key in enumerate(keys)])
    duplicates = grouped.agg(F.count(F.lit(1)).alias("__n"))
    if duplicates.filter(F.col("__n") > 1).take(1):
        raise ValueError(f"Duplicate SAS MERGE BY key in {dataset}")
