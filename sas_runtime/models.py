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

"""Main-effect regression, scoring and random intercept models with Spark inputs."""
import math

from pyspark.sql import functions as F

from .linalg import solve
from .statistics import _t_probability


def _term(frame, name):
    value = frame[name]
    if dict(frame.dtypes)[name] == "string":
        value = F.rtrim(value)
        return F.when(value != "", value)
    value = value.cast("double")
    return F.when(~F.isnan(value), value)


def _design(frame, y, effects, categorical, subject=None):
    """Use the last observed level as the reference for each CLASS effect."""
    columns = [_term(frame, v) for v in effects]
    target = _term(frame, y)
    group = _term(frame, subject) if subject else F.lit(0)
    valid = target.isNotNull() & group.isNotNull()
    for col in columns:
        valid = valid & col.isNotNull()
    names, design = [], []
    for name, col in zip(effects, columns):
        if name not in categorical:
            names.append(name)
            design.append(col)
            continue
        levels = sorted(r[0] for r in frame.where(valid).select(col).distinct().limit(18).collect())
        if len(levels) < 2 or len(levels) > 17:
            raise ValueError("CLASS requires 2 to 17 observed levels per effect")
        for level in levels[:-1]:
            names.append(f"{name}={level}")
            design.append(F.when(col.isin(levels), (col == level).cast("double")))
    if len(names) > 16:
        raise ValueError("Models support up to 16 predictors after CLASS expansion")
    rows = frame.where(valid).select(group.alias("g"), target.alias("v0"),
                                     *[v.alias(f"v{i}") for i, v in enumerate(design, 1)])
    return rows, design, names


def _moments(rows, size, grouped=False):
    """Transfer only group sizes, means, and centered sums of cross-products."""
    cols = [F.col(f"v{i}") for i in range(size)]
    pairs = [(i, j) for i in range(size) for j in range(i + 1)]
    summary = rows.groupBy(*(["g"] if grouped else [])).agg(
        F.count("*"), *[F.avg(v) for v in cols],
        *[F.covar_pop(cols[i], cols[j]) for i, j in pairs])
    records = summary.limit(5001).collect()
    if len(records) > 5000:
        raise ValueError("MIXED supports at most 5000 subjects")
    matrix = [[0.] * size for _ in cols]
    means = []
    for row in records:
        data = row[1:] if grouped else row
        n = data[0]
        if n:
            means.append((n, data[1:size + 1]))
            for (i, j), cov in zip(pairs, data[size + 1:]):
                matrix[i][j] += n * cov
                matrix[j][i] = matrix[i][j]
    if not means:
        raise ValueError("No complete observations for model")
    return matrix, means


def _regression(matrix, means, weight, intercept):
    # First index is the response. Centering before solving keeps large offsets
    # such as SAS dates out of the predictor matrix when fitting an intercept.
    rhs = matrix[0][1:]
    beta, inverse, logdet = solve([r[1:] for r in matrix[1:]], rhs)
    sse = max(0., matrix[0][0] - math.fsum(x * b for x, b in zip(rhs, beta)))
    variances = [row[i] for i, row in enumerate(inverse)]
    if intercept:
        beta.insert(0, means[0] - math.fsum(x * b for x, b in zip(means[1:], beta)))
        variances.insert(0, 1 / weight + math.fsum(
            means[i+1] * means[j+1] * c for i, row in enumerate(inverse) for j, c in enumerate(row)))
        logdet += math.log(weight)
    return beta, variances, sse, logdet


def _predict(columns, slopes, intercept):
    result = F.lit(intercept)
    for x, b in zip(columns, slopes):
        result = result + x * b
    return result


def model_linear(frame, y, effects, categorical, noint, results, proc):
    rows, design, names = _design(frame, y, effects, categorical)
    matrix, [(n, means)] = _moments(rows, len(names) + 1)
    if noint:
        for i, row in enumerate(matrix):
            for j in range(len(row)):
                row[j] += n * means[i] * means[j]
    else:
        names.insert(0, "Intercept")
    beta, variances, sse, _ = _regression(matrix, means, n, not noint)
    df = n - len(beta)
    rmse = math.sqrt(sse / df) if df > 0 else None
    results = results or {}
    if results.get("est"):
        fields = "_MODEL_ string, _TYPE_ string, _DEPVAR_ string, _RMSE_ double"
        fields += "".join(f", `{v}` double" for v in names + [y])
        return frame.sparkSession.createDataFrame([("MODEL1", "PARMS", y, rmse, *beta, -1.)], fields)
    if results:
        fitted = _predict(design, beta if noint else beta[1:], 0. if noint else beta[0])
        extra = []
        if "pred" in results:
            extra.append(fitted.alias(results["pred"]))
        if "resid" in results:
            extra.append((_term(frame, y) - fitted).alias(results["resid"]))
        return frame.select("*", *extra)
    r2 = 1 - sse / matrix[0][0] if matrix[0][0] else None
    report = []
    for name, b, var in zip(names, beta, variances):
        se = math.sqrt(var) * rmse if rmse is not None else None
        t = b / se if se else None
        report.append((proc, name, b, se, t, _t_probability(t, df), n, df, r2, rmse))
    return frame.sparkSession.createDataFrame(report,
        "Procedure string, Variable string, Estimate double, StdErr double, tValue double, "
        "Probt double, N long, ErrorDF long, RSquare double, RootMSE double")


def model_mixed(frame, y, effects, categorical, subject):
    """Profile REML for a single random intercept using sufficient statistics."""
    rows, _, names = _design(frame, y, effects, categorical, subject)
    names.insert(0, "Intercept")
    size = len(names)
    within, groups = _moments(rows, size, grouped=True)
    n = sum(count for count, _ in groups)
    df = n - size
    if len(groups) <= 1 or df <= 0 or n == len(groups):
        raise ValueError("MIXED needs multiple subjects, replication and positive residual degrees of freedom")

    def profile(log_ratio):
        ratio = math.expm1(log_ratio)
        # V = I + ratio * 11' within each subject. Within-subject products
        # stay fixed and each subject mean gets weight n / (1 + n * ratio).
        weights = [k / (1 + k * ratio) for k, _ in groups]
        total = math.fsum(weights)
        means = [math.fsum(w * v[i] for w, (_, v) in zip(weights, groups)) / total for i in range(size)]
        products = [row[:] for row in within]
        for w, (_, group) in zip(weights, groups):
            delta = [v - mean for v, mean in zip(group, means)]
            for i, x in enumerate(delta):
                for j in range(i + 1):
                    products[i][j] += w * x * delta[j]
                    products[j][i] = products[i][j]
        beta, variances, sse, logdet = _regression(products, means, total, True)
        error = sse / df
        if error <= 0:
            raise ValueError("MIXED requires nonzero residual variance")
        loss = df * math.log(error) + logdet + math.fsum(math.log1p(k * ratio) for k, _ in groups)
        return loss, ratio, beta, variances, error

    lo, hi = 0., math.log1p(1e8)
    phi = (math.sqrt(5) - 1) / 2
    a, b = hi * (1 - phi), hi * phi
    left, right = profile(a), profile(b)
    for _ in range(48):
        if left[0] < right[0]:
            hi, b, right = b, a, left
            a = hi - (hi - lo) * phi
            left = profile(a)
        else:
            lo, a, left = a, b, right
            b = lo + (hi - lo) * phi
            right = profile(b)
    _, ratio, beta, variances, error = min(profile(0.), left, right, key=lambda x: x[0])
    if ratio > 9.99e7:
        raise ValueError("MIXED variance ratio reached the search limit")
    result = [(key, b, math.sqrt(error * v), error * ratio, error, len(groups), n)
              for key, b, v in zip(names, beta, variances)]
    return frame.sparkSession.createDataFrame(result, "Variable string, Estimate double, StdErr double, "
        "SubjectVariance double, ResidualVariance double, Subjects long, N long")


def model_score(frame, weights, variables, kind, labels, id_name, predict, nostd):
    """Apply one column per declared score without broadcasting an unknown number of models."""
    row_type = F.upper(F.trim(weights["_TYPE_"]))
    types = [kind] if kind == "PARMS" else ["SCORE", "USCORE"]
    if not nostd:
        types.extend(["MEAN", "STD", "USTD"])
    rows = weights.filter(row_type.isin(types)).limit(len(labels) + 4).collect()
    parameters, scale = {}, {}
    for row in rows:
        values = {key.lower(): value for key, value in row.asDict().items()}
        category = values["_type_"].strip().upper()
        if category in ("MEAN", "STD", "USTD"):
            if category in scale:
                raise ValueError("Duplicate SCORE standardization row")
            scale[category] = values
        else:
            label = (values[id_name.lower()] or "").rstrip()
            if label not in labels or label in parameters:
                raise ValueError("Unexpected or repeated score label: " + label)
            parameters[label] = values
    if parameters.keys() != labels.keys():
        raise ValueError("Missing coefficient rows for declared score names")
    scores = []
    for label, output in labels.items():
        row = parameters[label]
        score = F.lit(float(row.get("intercept") or 0.))
        std = scale.get("USTD" if row["_type_"].strip().upper() == "USCORE" else "STD")
        for name in variables:
            key = name.lower()
            coeff = row[key]
            if not coeff or predict and coeff == -1:
                continue
            mean = scale["MEAN"][key] if "MEAN" in scale else 0.
            divisor = std[key] if std else 1.
            if mean is None or not divisor or divisor < 0:
                raise ValueError("Invalid SCORE standardization for " + name)
            score = score + (_term(frame, name) - float(mean)) * (float(coeff) / float(divisor))
        scores.append(score.alias(output))
    return frame.select("*", *scores)


def _softmax_fit(patterns, levels, width):
    """Multinomial Newton iteration with a zero logit for the last category."""
    size = width * (levels - 1)

    def evaluate(beta, derivatives):
        likelihood = 0.
        score = [0.] * size
        information = [[0.] * size for _ in range(size)]
        for x, counts in patterns:
            total = sum(counts)
            logits = [sum(b * v for b, v in zip(beta[i:i+width], x))
                      for i in range(0, size, width)] + [0.]
            peak = max(logits)
            weights = [math.exp(z - peak) for z in logits]
            norm = sum(weights)
            likelihood += sum(c * (z - peak) for c, z in zip(counts, logits)) - total * math.log(norm)
            if not derivatives:
                continue
            probs = [w / norm for w in weights[:-1]]
            for k, p in enumerate(probs):
                for r, a in enumerate(x):
                    i = k * width + r
                    score[i] += a * (counts[k] - total * p)
                    for h in range(k + 1):
                        factor = a * total * p * ((k == h) - probs[h])
                        for j, v in enumerate(x):
                            information[i][h * width + j] += factor * v
        for i in range(size):
            for j in range(i):
                information[j][i] = information[i][j]
        return likelihood, score, information

    beta = [0.] * size
    for _ in range(40):
        current, score, information = evaluate(beta, True)
        try:
            step, covariance, _ = solve(information, score)
        except ValueError as exc:
            raise ValueError("LOGISTIC has singular information. Check for separation or redundant predictors.") from exc
        if max(abs(d) for d in step) < 1e-8:
            return beta, covariance
        rate = 1.
        while rate >= 2 ** -20:
            candidate = [b + rate * d for b, d in zip(beta, step)]
            if evaluate(candidate, False)[0] >= current - 1e-12 * max(1., abs(current)):
                beta = candidate
                break
            rate /= 2
        else:
            break
    raise ValueError("LOGISTIC did not converge. Check for separation or redundant predictors.")


def model_logistic(frame, y, effects, event, descending, glogit, pred):
    records = frame.select(*[_term(frame, v).alias(f"v{i}") for i, v in enumerate([y] + effects)]).na.drop()
    grouped = records.groupBy(*records.columns).count().limit(25001).collect()
    if len(grouped) > 25000:
        raise ValueError("LOGISTIC supports at most 25000 response and predictor patterns")
    levels = sorted({r[0] for r in grouped}, reverse=descending)
    width = 1 + len(effects)
    if len(levels) < 2 or (len(levels) != 2 and not glogit):
        raise ValueError("LOGIT requires two observed levels. Use GLOGIT for multiple categories.")
    if (len(levels) - 1) * width > 32:
        raise ValueError("LOGISTIC supports at most 32 fitted parameters")
    if event is not False:
        if not isinstance(levels[0], str):
            event = float(event)
        if event not in levels:
            raise ValueError("LOGISTIC event level is missing from complete observations")
        levels.remove(event)
        levels.insert(0, event)
    counts = {}
    for row in grouped:
        frequencies = counts.setdefault(row[1:-1], [0] * len(levels))
        frequencies[levels.index(row[0])] = row[-1]
    n = sum(row[-1] for row in grouped)
    mean = [math.fsum(row[i] * row[-1] for row in grouped) / n for i in range(1, width)]
    sd = [math.sqrt(math.fsum((row[i] - m) ** 2 * row[-1] for row in grouped) / n)
          for i, m in enumerate(mean, 1)]
    if not all(sd):
        raise ValueError("LOGISTIC requires nonconstant predictors")
    patterns = [([1.] + [(v - m) / s for v, m, s in zip(x, mean, sd)], frequencies)
                for x, frequencies in sorted(counts.items())]
    beta, covariance = _softmax_fit(patterns, len(levels), width)
    if pred:
        x = [(_term(frame, v) - m) / s for v, m, s in zip(effects, mean, sd)]
        eta = _predict(x, beta[1:], beta[0])
        return frame.withColumn(pred, 1 / (1 + F.exp(-eta)))
    records = []
    for k, level in enumerate(levels[:-1]):
        offset = k * width
        for j, name in enumerate(["Intercept"] + effects):
            # Undo centering and scaling for both coefficients and covariance.
            if j:
                transform = [(offset + j, 1 / sd[j-1])]
            else:
                transform = [(offset, 1.)] + [(offset + i, -m / s)
                             for i, (m, s) in enumerate(zip(mean, sd), 1)]
            estimate = math.fsum(a * beta[i] for i, a in transform)
            variance = math.fsum(a * b * covariance[i][h] for i, a in transform for h, b in transform)
            se = math.sqrt(variance)
            z = estimate / se
            records.append((str(level), str(levels[-1]), name, estimate, se, z*z, math.erfc(abs(z) / math.sqrt(2)), n))
    return frame.sparkSession.createDataFrame(records,
        "Response string, Reference string, Variable string, Estimate double, StdErr double, "
        "WaldChiSq double, ProbChiSq double, N long")
