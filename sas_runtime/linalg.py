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

"""Small positive definite systems for the analytical procedures."""
import math


def solve(matrix, vector):
    """Cholesky solve, inverse, and log determinant with a relative rank check."""
    n = len(vector)
    chol = [[0.] * n for _ in range(n)]
    for i, row in enumerate(matrix):
        for j in range(i + 1):
            v = row[j] - math.fsum(chol[i][k] * chol[j][k] for k in range(j))
            if i == j:
                if not math.isfinite(v) or v <= abs(row[i]) * 1e-12:
                    raise ValueError("Singular or ill-conditioned model. Check predictors and response levels.")
                chol[i][i] = math.sqrt(v)
            else:
                chol[i][j] = v / chol[j][j]

    def substitute(rhs):
        x = list(rhs)
        for i in range(n):
            x[i] = (x[i] - math.fsum(chol[i][j] * x[j] for j in range(i))) / chol[i][i]
        for i in reversed(range(n)):
            x[i] = (x[i] - math.fsum(chol[j][i] * x[j] for j in range(i + 1, n))) / chol[i][i]
        return x

    inverse = [substitute([float(i == j) for j in range(n)]) for i in range(n)]
    return substitute(vector), inverse, 2 * math.fsum(math.log(chol[i][i]) for i in range(n))
