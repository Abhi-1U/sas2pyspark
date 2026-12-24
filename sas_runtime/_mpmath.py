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

"""Optional scalar kernels omitted from standalone jobs."""

from ._scalar import scalar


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
