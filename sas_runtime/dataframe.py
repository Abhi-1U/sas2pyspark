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


def align_column_schema(frames, *, character=None, numeric=(), dates=(), datetimes=(), binary=(), resize=None,
                        positional=False, longs=()):
    """Stack inputs, preserving duplicates. SET matches by name and SQL UNION ALL
    matches by position using the first SELECT's names.

    Binary columns retain their exact bytes and use typed NULL for absent fields.
    Character widths are in bytes. Only inputs listed in resize (by zero-based
    position) need width conversion. Spark dates and timestamps use SAS units
    in the resulting DOUBLE columns. Already aligned frames need no projection.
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


def do_fold(start, stop, increment, initial, advance, index):
    """Fold a typed PDV with nested loops and optional OUTPUT snapshots."""
    items, step = _loop_items(start, stop, increment)

    def iterate(state, item):
        current = item.cast("double")
        updated = advance(state.withField(index, current), current)
        next_index = F.when(F.abs(item + step) <= 2**53, (item + step).cast("double")).otherwise(
            F.raise_error(F.lit("SAS DO index exceeds exact integer range")).cast("double")
        )
        return updated.withField(index, next_index)

    return F.aggregate(items, initial.withField(index, number(start)), iterate)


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


def with_running_state(frame, target, value, order, initial, *, reset=None,
                       reset_value=None, seed_name=None, segment_name=None,
                       rounding=None, missing_as_zero=False):
    """Build an ordered SAS accumulator with optional resets and rounding."""
    window = Window.orderBy(*order)
    prefix = window.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    initial = number(initial)
    value = number(value)
    if reset is not None:
        seed = number(reset_value)
        if missing_as_zero:
            seed = F.coalesce(seed, F.lit(0.0))
        frame = frame.withColumn(seed_name, F.when(reset, F.struct(seed.alias("value"))))
        frame = frame.withColumn(segment_name, F.count(F.col(seed_name)).over(prefix))
        groups = Window.partitionBy(F.col(segment_name))
        initial = F.coalesce(F.max(F.col(seed_name)).over(groups), F.struct(initial.alias("value")))["value"]
        prefix = groups.orderBy(*order).rowsBetween(Window.unboundedPreceding, Window.currentRow)

    if missing_as_zero:
        result = initial + F.sum(F.coalesce(value, F.lit(0.0))).over(prefix)
    elif rounding is not None:
        from .functions import round as sas_round

        values = F.collect_list(F.struct(value.alias("value"))).over(prefix)
        result = F.aggregate(values, initial, lambda total, row: sas_round(total + row["value"], rounding))
    else:
        result = F.when(F.count(value).over(prefix) == F.count(F.lit(1)).over(prefix),
                        initial + F.sum(value).over(prefix))
    frame = frame.withColumn(target, result)
    return frame.drop(seed_name, segment_name) if reset is not None else frame


def assert_unique(frame, keys, dataset):
    """Check an undeclared lookup key before writing any MERGE output."""
    grouped = frame.groupBy(*[key.alias(f"key_{i}") for i, key in enumerate(keys)])
    duplicates = grouped.agg(F.count(F.lit(1)).alias("__n"))
    if duplicates.filter(F.col("__n") > 1).take(1):
        raise ValueError(f"Duplicate SAS MERGE BY key in {dataset}")
