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

"""SAS time value of money functions. Rates for NPV and IRR are percentages."""
import math

from ._scalar import scalar


def _root(fn):
    """Bracket a root near zero and bisect in log-growth space."""
    center = fn(0.0)
    if center == 0:
        return 0.0
    for sign in (1, -1):
        lo, left = 0.0, center
        for step in range(18):
            hi = sign * 0.001 * 2**step
            try:
                right = fn(hi)
            except OverflowError:
                break
            if right == 0:
                return hi
            if (right < 0) != (left < 0):
                for _ in range(70):
                    mid = (lo + hi) / 2
                    value = fn(mid)
                    if value == 0:
                        return mid
                    if (value < 0) == (left < 0):
                        lo = mid
                    else:
                        hi = mid
                return (lo + hi) / 2
            lo, left = hi, right
    raise ValueError("No bracketed rate")


def _present(log_rate, flows):
    # Horner evaluation preserves the period of each missing payment.
    x = math.exp(-log_rate)
    total = 0.0
    for amount in reversed(flows):
        total = total * x + (amount or 0.0)
    return total


@scalar()
def npv(rate, freq, *flows):
    if freq < 0 or len(flows) < 2:
        raise ValueError("Invalid frequency or cash flows")
    r = rate / 100
    return _present(math.log1p(r) / freq if freq else r, flows)


@scalar()
def irr(freq, *flows):
    if freq < 0 or not any((x or 0) > 0 for x in flows) or not any((x or 0) < 0 for x in flows):
        raise ValueError("IRR requires positive and negative cash flows")
    log_rate = _root(lambda r: _present(r, flows))
    return 100 * (math.expm1(log_rate * freq) if freq else log_rate)


@scalar()
def compound(a, f, r, n):
    if (a, f, r, n).count(None) != 1:
        raise ValueError("COMPOUND needs exactly one unknown")
    if r is None or any(x < 0 for x in (a, f, r, n) if x is not None):
        raise ValueError("COMPOUND requires nonnegative parameters and a known rate")
    if n is None:
        return math.log(f / a) / math.log1p(r)
    growth = math.exp(n * math.log1p(r))
    return f / growth if a is None else a * growth


def _annuity(amount, payment, rate, periods, saving):
    if (amount, payment, rate, periods).count(None) != 1:
        raise ValueError("An annuity needs exactly one unknown")

    def factor(log_rate):
        if not log_rate:
            return periods
        if saving:
            return math.expm1(periods * log_rate) / -math.expm1(-log_rate)
        return -math.expm1(-periods * log_rate) / math.expm1(log_rate)

    if periods is None:
        ratio = amount / payment
        if rate == 0:
            return ratio
        if saving:
            return math.log1p(ratio * rate / (1 + rate)) / math.log1p(rate)
        return -math.log1p(-ratio * rate) / math.log1p(rate)
    if rate is None:
        return math.expm1(_root(lambda x: payment * factor(x) - amount))
    scale = factor(math.log1p(rate))
    return payment * scale if amount is None else amount / scale


@scalar()
def mort(a, p, r, n):
    return _annuity(a, p, r, n, False)


@scalar()
def saving(f, p, r, n):
    return _annuity(f, p, r, n, True)
