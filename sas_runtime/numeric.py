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

"""Numeric SAS scalar kernels for the IEEE-754 binary64 runtime."""

import math
import struct
import sys

from ._scalar import scalar


def _mod(dividend, divisor, fuzzy):
    if divisor == 0:
        return None
    if all(abs(value) <= 2**53 and int(value) == value for value in (dividend, divisor)):
        return math.fmod(dividend, divisor)
    if abs(dividend / divisor) >= 2**43:
        return None
    remainder = math.fmod(dividend, divisor)
    if not fuzzy:
        return remainder
    tolerance = 4 * math.ulp(abs(dividend))
    if min(abs(remainder), abs(divisor) - abs(remainder)) <= tolerance:
        return 0.0
    return remainder


@scalar()
def modz(dividend, divisor):
    return _mod(dividend, divisor, False)


@scalar()
def mod(dividend, divisor):
    return _mod(dividend, divisor, True)


@scalar()
def divide(numerator, denominator):
    """Finite quotient. The double-only runtime represents exceptional results as NULL."""
    return numerator / denominator


@scalar()
def fuzz(value):
    nearest = round(value)
    return nearest if abs(value - nearest) <= 1e-12 else value


@scalar()
def trunc(value, length):
    if int(length) != length or not 3 <= length <= 8:
        return None
    size = int(length)
    binary = struct.pack(">d", value)
    return struct.unpack(">d", binary[:size].ljust(8, b"\0"))[0]


_OMITTED = object()


@scalar()
def compfuzz(left, right, tolerance=1024, scale=_OMITTED):
    if not 0 <= tolerance < 1 / sys.float_info.epsilon:
        return None
    if tolerance >= 1:
        tolerance *= sys.float_info.epsilon
    if scale is _OMITTED:
        scale = max(abs(left), abs(right))
    if abs(left - right) <= tolerance * abs(scale):
        return 0
    return -1 if left < right else 1


_MACHINE_VALUES = {
    "BIG": sys.float_info.max, "BIGRECIP": 1 / sys.float_info.min,
    "SMALL": sys.float_info.min, "SMALLRECIP": sys.float_info.min,
    "MACEPS": sys.float_info.epsilon,
}


@scalar()
def constant(name, *args):
    key = name.strip().upper()
    parameter = args[0] if args else _OMITTED
    if key == "EXACTINT":
        length = 8 if parameter is _OMITTED else parameter
        if int(length) != length or not 3 <= length <= 8:
            return None
        return 2 ** (53 - 8 * (8 - int(length)))
    if key.startswith("LOG") and key[3:] in _MACHINE_VALUES:
        base = math.e if parameter is _OMITTED else parameter
        if base <= 1 + math.sqrt(sys.float_info.epsilon):
            return None
        value = math.log(_MACHINE_VALUES[key[3:]], base)
        return math.nextafter(value, -math.inf) if key[3:].startswith("BIG") else value
    if parameter is not _OMITTED:
        return None
    if key.startswith("SQRT") and key[4:] in _MACHINE_VALUES:
        return math.sqrt(_MACHINE_VALUES[key[4:]])
    values = {
        "PI": math.pi, "E": math.e, "EULER": 0.5772156649015329,
        "GOLDEN": (math.sqrt(5) - 1) / 2, **_MACHINE_VALUES,
    }
    return values.get(key)


@scalar()
def fact(value):
    if not 0 <= value <= 170:
        return None
    return math.factorial(int(value)) if int(value) == value else math.gamma(value + 1)


@scalar()
def gamma(value):
    return math.gamma(value)


@scalar()
def lgamma(value):
    return math.lgamma(value)


@scalar()
def digamma(value):
    import mpmath
    return mpmath.digamma(value)


@scalar()
def trigamma(value):
    import mpmath
    return mpmath.polygamma(1, value)


@scalar()
def beta(left, right):
    if min(left, right) <= 0:
        return None
    import mpmath
    return mpmath.beta(left, right)


@scalar()
def lbeta(left, right):
    if min(left, right) <= 0:
        return None
    import mpmath
    return mpmath.log(mpmath.beta(left, right))


@scalar()
def airy(value):
    import mpmath
    return mpmath.airyai(value)


@scalar()
def dairy(value):
    import mpmath
    return mpmath.airyai(value, derivative=1)


@scalar()
def erf(value):
    return math.erf(value)


@scalar()
def erfc(value):
    return math.erfc(value)


@scalar()
def intz(value):
    return math.trunc(value)


@scalar()
def ceil(value):
    return math.ceil(fuzz.__wrapped__(value))


@scalar()
def ceilz(value):
    return math.ceil(value)


@scalar()
def floor(value):
    return math.floor(fuzz.__wrapped__(value))


@scalar()
def floorz(value):
    return math.floor(value)


def _round_even(value, unit, fuzzy):
    if unit <= 0:
        return None
    quotient = abs(value) / unit
    if quotient >= 2**53:
        return value
    lower = math.floor(quotient)
    close = fuzzy and abs(quotient - lower - 0.5) <= min(1e-6, quotient * 1e-12)
    multiple = lower + lower % 2 if close else round(quotient)
    reciprocal = 1 / unit
    if fuzzy and 1 <= reciprocal <= 2**53 - 1 and abs(reciprocal - round(reciprocal)) <= reciprocal * 1.7763568394002505e-15:
        return math.copysign(multiple / round(reciprocal), value)
    return math.copysign(multiple * unit, value)


@scalar()
def rounde(value, unit=1):
    return _round_even(value, unit, True)


@scalar()
def roundz(value, unit=1):
    return _round_even(value, unit, False)
