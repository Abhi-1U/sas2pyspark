"""Shared scalar implementations for Column calls and generated Spark SQL."""

from functools import wraps
from inspect import signature
from math import isfinite

from pyspark.sql import functions as F

from ._columns import column

_KERNELS = {}
PUBLIC = {}


def scalar(result_type="double", *, session_option=None, needs_patterns=False):
    """Expose a scalar kernel without creating a Spark context at import time."""
    def expose(kernel):
        @wraps(kernel)
        def evaluate(*args):
            try:
                result = kernel(*args)
                if result_type == "double" and result is not None:
                    result = float(result)
                    return result if isfinite(result) else None
                return result
            except (ArithmeticError, AttributeError, LookupError, TypeError, ValueError):
                return None

        _KERNELS[kernel.__name__] = (evaluate, result_type, session_option, needs_patterns)

        @wraps(kernel)
        def expression(*args, **kwargs):
            if kwargs:
                bound = signature(kernel).bind(*args, **kwargs)
                bound.apply_defaults()
                args = bound.args
            columns = [column(arg) for arg in args]
            udf = F.udf(evaluate, result_type)
            if session_option:
                columns.append(F.current_timezone())
                udf = udf.asNondeterministic()
            return udf(*columns)

        if not needs_patterns:
            PUBLIC[kernel.__name__] = expression
        return expression
    return expose


def _bind_last(kernel, value):
    return lambda *args: kernel(*args, value)


def register_sql(spark, names, *, patterns=()):
    for name in names:
        kernel, result_type, session_option, needs_patterns = _KERNELS[name]
        if session_option:
            kernel = _bind_last(kernel, spark.conf.get(session_option))
        elif needs_patterns:
            kernel = _bind_last(kernel, tuple(patterns))
        udf = F.udf(kernel, result_type)
        spark.udf.register("sasrt_" + name, udf.asNondeterministic() if session_option else udf)
