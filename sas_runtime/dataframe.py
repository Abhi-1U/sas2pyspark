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

from ._columns import number


def finite(value):
    """Turn a SAS numeric overflow or NaN into ordinary missing."""
    value = number(value)
    return F.when(F.abs(value) <= sys.float_info.max, value)


def _loop_bound(value, label, *, nonzero=False):
    value = number(value)
    valid = value.between(-(2**53 - 1), 2**53 - 1) & (value == F.floor(value))
    if nonzero:
        valid &= value != 0
    return F.when(valid, value.cast("long")).otherwise(
        F.raise_error(F.lit(f"Invalid SAS DO {label}")).cast("long")
    )


def do_rows(start, stop, increment, initial, advance, index):
    """Build one array of OUTPUT snapshots per input row.

    The generated advance function builds native Column expressions on the
    driver. Spark evaluates the fold, including the carried values, in order.
    Each iteration emits one snapshot at the end of its body.
    """
    start = _loop_bound(start, "start")
    stop = _loop_bound(stop, "stop")
    step = _loop_bound(increment, "increment", nonzero=True)
    fields = tuple(initial)
    row_type = StructType([StructField(name, DoubleType()) for name in fields])
    empty_rows = F.array().cast(ArrayType(row_type))
    in_range = ((step > 0) & (start <= stop)) | ((step < 0) & (start >= stop))
    items = F.when(in_range, F.sequence(start, stop, step)).otherwise(F.array().cast("array<long>"))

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
