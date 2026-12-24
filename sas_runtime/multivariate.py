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


"""Principal components and bounded Ward clustering for PySpark."""

import heapq
import math

from pyspark.sql import functions as F


def _variable(name):
    return F.col("`" + name.replace("`", "``") + "`").cast("double")


def _complete_cases(frame, variables):
    values = [_variable(v).alias(f"x{i}") for i, v in enumerate(variables)]
    return frame.select(*values).na.drop()


def _symmetric_eigen(matrix):
    """Cyclic Jacobi rotations for a small positive semidefinite matrix."""
    n = len(matrix)
    scale = max(abs(x) for row in matrix for x in row)
    if not scale:
        raise ValueError("PRINCOMP needs at least one nonconstant variable")
    a = [[x / scale for x in row] for row in matrix]
    # Store the eigenvectors as columns and apply each rotation to both.
    vectors = [[float(i == j) for j in range(n)] for i in range(n)]
    for sweep in range(64):
        done = True
        for p in range(n):
            for q in range(p + 1, n):
                off = a[p][q]
                if abs(off) <= 1e-15:
                    continue
                done = False
                half = (a[q][q] - a[p][p]) / 2.
                t = off / (half + math.copysign(math.hypot(half, off), half))
                c = 1. / math.hypot(1., t)
                s = c * t
                a[p][p] -= off * t
                a[q][q] += off * t
                a[p][q] = a[q][p] = 0.
                for k in range(n):
                    if k != p and k != q:
                        x, y = a[k][p], a[k][q]
                        a[k][p] = a[p][k] = c*x - s*y
                        a[k][q] = a[q][k] = s*x + c*y
                    x, y = vectors[k][p], vectors[k][q]
                    vectors[k][p], vectors[k][q] = c*x - s*y, s*x + c*y
        if done:
            break
    else:
        raise ArithmeticError("PRINCOMP eigensolver did not converge")

    pairs = []
    for j in sorted(range(n), key=lambda k: -a[k][k]):
        if a[j][j] < -1e-12:
            raise ArithmeticError("PRINCOMP covariance matrix is not positive semidefinite")
        vector = [row[j] for row in vectors]
        # A fixed orientation makes scores reproducible for simple eigenvalues.
        if max(vector, key=abs) < 0.:
            vector = [-x for x in vector]
        pairs.append((max(0., a[j][j]) * scale, vector))
    return pairs


def model_princomp(frame, variables, count, prefix, cov, standard, has_out):
    """Fit on Spark's summary row, then score observations in Spark."""
    p = len(variables)
    if not 1 <= count <= p <= 16:
        raise ValueError("PRINCOMP requires 1 to 16 variables and a valid component count")
    rows = _complete_cases(frame, variables)
    fields = [F.col(name) for name in rows.columns]
    pairs = [(i, j) for i in range(p) for j in range(i + 1)]
    summary = rows.agg(F.count("*"), *[F.avg(x) for x in fields],
                       *[F.covar_samp(fields[i], fields[j]) for i, j in pairs]).first()
    n = summary[0]
    if n < 2 or not all(x is not None and math.isfinite(x) for x in summary[1:]):
        raise ValueError("PRINCOMP needs two or more complete observations and finite moments")
    means = summary[1:1+p]
    matrix = [[0.] * p for _ in range(p)]
    for (i, j), value in zip(pairs, summary[1+p:]):
        matrix[i][j] = matrix[j][i] = value
    scales = [1.] * p
    if not cov:
        if any(matrix[i][i] <= 0 for i in range(p)):
            raise ValueError("PRINCOMP correlation matrix requires nonconstant variables")
        scales = [math.sqrt(matrix[i][i]) for i in range(p)]
        for i in range(p):
            for j in range(i):
                matrix[i][j] = matrix[j][i] = matrix[i][j] / scales[i] / scales[j]
            matrix[i][i] = 1.

    components = _symmetric_eigen(matrix)
    total = math.fsum(value for value, _ in components)
    if not math.isfinite(total) or total <= 0.:
        raise ArithmeticError("PRINCOMP total variance must be finite and positive")
    if has_out:
        scores = []
        for k, (value, vector) in enumerate(components[:count], 1):
            if standard and value <= total * 1e-14:
                raise ValueError("PRINCOMP STD cannot normalize a zero-variance component. Reduce N=.")
            score = F.lit(0.)
            for name, mean, scale, loading in zip(variables, means, scales, vector):
                x = _variable(name)
                score = score + (F.when(~F.isnan(x), x) - mean) / scale * loading
            if standard:
                score = score / math.sqrt(value)
            scores.append(score.alias(f"{prefix}{k}"))
        return frame.select("*", *scores)

    report = []
    cumulative = 0.
    for k, (value, vector) in enumerate(components[:count], 1):
        fraction = value / total
        cumulative += fraction
        for name, loading in zip(variables, vector):
            report.append((f"{prefix}{k}", name, value, fraction, cumulative, loading, n))
    return frame.sparkSession.createDataFrame(
        report, "Component string, Variable string, Eigenvalue double, Proportion double, "
                "Cumulative double, Loading double, N long")


def _ward_history(points, labels):
    """Greedily merge the active pair with least increase in within-cluster SSE."""
    n = len(points)
    active = {i: (labels[i], 1, point) for i, point in enumerate(points)}
    costs = []

    def offer(i, j):
        _, a, x = active[i]
        _, b, y = active[j]
        distance = math.dist(x, y)
        increase = a * b / (a + b) * distance * distance
        if not math.isfinite(increase):
            raise ValueError("CLUSTER requires finite squared distances")
        heapq.heappush(costs, (increase, i, j))

    for j in range(n):
        for i in range(j):
            offer(i, j)
    history = []
    for k in range(n, 2*n-1):
        # Pairs with a retired endpoint are stale. Numeric IDs break cost ties.
        while True:
            delta, i, j = heapq.heappop(costs)
            if i in active and j in active:
                break
        left, a, x = active.pop(i)
        right, b, y = active.pop(j)
        count = len(active) + 1
        name = f"CL{count}"
        centroid = [u + (v - u) * (b / (a + b)) for u, v in zip(x, y)]
        history.append((count, name, left, right, a + b, delta))
        active[k] = (name, a + b, centroid)
        for other in active:
            if other != k:
                offer(other, k)
    # The final cluster contains every point. Summing the increments gives
    # the corrected total sum of squares without subtracting large moments.
    total = math.fsum(row[-1] for row in history)
    between = 0.
    for index in reversed(range(len(history))):
        row = history[index]
        history[index] = row + (between / total if total else None,)
        between += row[-1]
    return history


def model_ward(frame, variables, id_or_false):
    if not 1 <= len(variables) <= 32:
        raise ValueError("CLUSTER supports 1 to 32 variables")
    fields = [_variable(v).alias(f"x{i}") for i, v in enumerate(variables)]
    if id_or_false:
        identifier = F.col("`" + id_or_false.replace("`", "``") + "`")
        fields.append(F.rtrim(identifier.cast("string")).alias("id"))
    source = frame.select(*fields).na.drop(subset=[f"x{i}" for i in range(len(variables))])
    rows = source.limit(513).collect()
    if not 2 <= len(rows) <= 512:
        raise ValueError("CLUSTER requires 2 to 512 complete observations")
    if not all(math.isfinite(x) for row in rows for x in row[:len(variables)]):
        raise ValueError("CLUSTER requires finite coordinates")
    if id_or_false:
        labels = {row[-1] for row in rows}
        reserved = {f"CL{i}" for i in range(1, len(rows))}
        if len(labels) != len(rows) or not all(labels) or labels & reserved:
            raise ValueError("CLUSTER requires unique nonblank IDs distinct from cluster names")
    rows.sort()
    points = [row[:len(variables)] for row in rows]
    labels = [row[-1] if id_or_false else f"OBS{i}" for i, row in enumerate(rows, 1)]
    return frame.sparkSession.createDataFrame(
        _ward_history(points, labels),
        "Clusters long, Node string, Left string, Right string, Size long, Delta double, RSquared double")

