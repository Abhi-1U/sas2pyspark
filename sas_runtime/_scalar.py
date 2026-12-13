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

"""Shared scalar implementations for Column calls and generated Spark SQL."""

from contextlib import contextmanager
from contextvars import ContextVar
from functools import partial, wraps
from inspect import signature
from math import isfinite

from pyspark.sql import functions as F

from ._columns import column

_VOLATILE = set()
_KERNELS = {}
PUBLIC = {}
_STRICT = ContextVar("sas_strict", default=False)


@contextmanager
def strict_errors(enabled=True):
    """Capture the error policy when constructing Columns or registering SQL UDFs."""
    token = _STRICT.set(enabled)
    try:
        yield
    finally:
        _STRICT.reset(token)


def scalar(result_type="double", *, session_option=None, needs_patterns=False, nondeterministic=False):
    """Expose a scalar kernel without creating a Spark context at import time."""
    def expose(kernel):
        @wraps(kernel)
        def evaluate(*args, strict=False):
            try:
                result = kernel(*args)
                if result_type == "double" and result is not None:
                    result = float(result)
                    return result if isfinite(result) else None
                return result
            except (ArithmeticError, AttributeError, LookupError, TypeError, ValueError):
                if strict:
                    raise
                return None

        if nondeterministic:
            _VOLATILE.add(kernel.__name__)
        _KERNELS[kernel.__name__] = (evaluate, result_type, session_option, needs_patterns)

        @wraps(kernel)
        def expression(*args, **kwargs):
            if kwargs:
                bound = signature(kernel).bind(*args, **kwargs)
                bound.apply_defaults()
                args = bound.args
            columns = [column(arg) for arg in args]
            udf = F.udf(partial(evaluate, strict=_STRICT.get()), result_type)
            if session_option:
                columns.append(F.current_timezone())
            if session_option or nondeterministic:
                udf = udf.asNondeterministic()
            return udf(*columns)

        if not needs_patterns:
            PUBLIC[kernel.__name__] = expression
        return expression
    return expose


def _bind_last(kernel, value):
    return lambda *args: kernel(*args, value)


def register_sql(spark, names, *, patterns=(), strict=None):
    for name in names:
        kernel, result_type, session_option, needs_patterns = _KERNELS[name]
        kernel = partial(kernel, strict=_STRICT.get() if strict is None else strict)
        if session_option:
            kernel = _bind_last(kernel, spark.conf.get(session_option))
        elif needs_patterns:
            kernel = _bind_last(kernel, tuple(patterns))
        udf = F.udf(kernel, result_type)
        spark.udf.register("sasrt_" + name, udf.asNondeterministic() if session_option or name in _VOLATILE else udf)
