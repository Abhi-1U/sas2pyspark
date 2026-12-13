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

"""Task-local random streams. These do not reproduce SAS random sequences."""
import math
import random

from pyspark import TaskContext

from ._scalar import scalar

_task = None
_streams = {}


def _stream(seed=None):
    global _task
    task = TaskContext.get()
    key = (task.stageId(), task.taskAttemptId()) if task else ()
    if key != _task:
        _streams.clear()
        _task = key
    seed = int(seed) if seed and seed > 0 else None
    if seed not in _streams:
        if len(_streams) >= 256:
            _streams.pop(next(iter(_streams)))
        partition = task.partitionId() if task else 0
        _streams[seed] = random.Random(None if seed is None else (seed << 32) + partition)
    return _streams[seed]


def _binomial(rng, n, p):
    if n < 0 or int(n) != n or not 0 <= p <= 1:
        raise ValueError("Invalid binomial parameters")
    # Split uniform order statistics at the median for large trial counts.
    n, hits = int(n), 0
    while n > 32 and 0 < p < 1:
        k = n // 2
        pivot = rng.betavariate(k, n - k + 1)
        if p < pivot:
            n, p = k - 1, p / pivot
        else:
            hits += k
            n, p = n - k, (p - pivot) / (1 - pivot)
    return hits + (int(n * p) if p in (0, 1) else sum(rng.random() < p for _ in range(n)))


def _poisson(rng, mean):
    if not math.isfinite(mean) or mean < 0:
        raise ValueError("Invalid Poisson mean")
    # Skip blocks of arrivals using gamma waiting times.
    hits = 0
    while mean > 32:
        k = int(mean * 0.875)
        elapsed = rng.gammavariate(k, 1)
        if elapsed > mean:
            return hits + _binomial(rng, k - 1, mean / elapsed)
        hits += k
        mean -= elapsed
    while mean > 0:
        mean -= rng.expovariate(1)
        if mean >= 0:
            hits += 1
    return hits


def _positive(x):
    if not x > 0:
        raise ValueError("Expected a positive distribution parameter")
    return x


@scalar(nondeterministic=True)
def rand(distribution, *args):
    rng = _stream()
    name = distribution.strip().upper()
    if name in ("UNIFORM", "UNIF") and not args:
        return rng.random()
    if name in ("NORMAL", "NORM", "GAUSSIAN") and len(args) <= 2:
        return rng.normalvariate(args[0] if args else 0, _positive(args[1]) if len(args) == 2 else 1)
    if name in ("BERNOULLI", "BERN") and len(args) == 1:
        return _binomial(rng, 1, args[0])
    if name in ("BINOMIAL", "BINO") and len(args) == 2:
        return _binomial(rng, args[1], args[0])
    if name in ("POISSON", "POIS") and len(args) == 1:
        return _poisson(rng, args[0])
    if name in ("INTEGER", "INT") and len(args) in (1, 2):
        return rng.randint(int(args[0]) if len(args) == 2 else 1, int(args[-1]))
    if name in ("EXPONENTIAL", "EXPO", "EXP") and len(args) <= 1:
        return rng.expovariate(1) * (_positive(args[0]) if args else 1)
    if name == "BETA" and len(args) == 2:
        return rng.betavariate(*args)
    if name in ("GAMMA", "GAMM") and len(args) in (1, 2):
        return rng.gammavariate(args[0], args[1] if len(args) == 2 else 1)
    if name in ("CHISQUARE", "CHISQ", "CHIS") and len(args) == 1:
        return rng.gammavariate(args[0] / 2, 2)
    if name in ("LOGNORMAL", "LOGN") and len(args) == 2:
        return rng.lognormvariate(args[0], _positive(args[1]))
    if name in ("WEIBULL", "WEIB") and len(args) in (1, 2):
        return rng.weibullvariate(_positive(args[1]) if len(args) == 2 else 1, _positive(args[0]))
    if name == "T" and len(args) == 1:
        return rng.normalvariate(0, 1) / math.sqrt(rng.gammavariate(args[0] / 2, 2) / args[0])
    if name == "F" and len(args) == 2:
        a, b = args
        return rng.gammavariate(a / 2, 2 / a) / rng.gammavariate(b / 2, 2 / b)
    if name in ("TABLE", "TABL") and args and min(args) >= 0 and sum(args) <= 1:
        x = rng.random()
        for i, prob in enumerate(args, 1):
            x -= prob
            if x < 0:
                return i
        return len(args) + 1
    raise ValueError("Unsupported RAND distribution or arguments")


@scalar(nondeterministic=True)
def ranuni(seed):
    return _stream(seed).random()


@scalar(nondeterministic=True)
def uniform(seed):
    return ranuni.__wrapped__(seed)


@scalar(nondeterministic=True)
def rannor(seed):
    return _stream(seed).normalvariate(0, 1)


@scalar(nondeterministic=True)
def normal(seed):
    return rannor.__wrapped__(seed)


@scalar(nondeterministic=True)
def ranexp(seed):
    return _stream(seed).expovariate(1)


@scalar(nondeterministic=True)
def ranbin(seed, n, p):
    return _binomial(_stream(seed), n, p)


@scalar(nondeterministic=True)
def ranpoi(seed, mean):
    return _poisson(_stream(seed), mean)
