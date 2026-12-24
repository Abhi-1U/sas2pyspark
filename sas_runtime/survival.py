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

"""Right-censored Kaplan-Meier curves and Cox proportional hazards reports."""
import math
from itertools import groupby

from pyspark.sql import Window, functions as F

from .linalg import solve


def _survival_input(frame, y, status, censors, terms):
    # A tied event and censoring both contribute to the risk set at that time.
    time = frame[y].cast("double")
    complete = (time >= 0) & (time < float("inf"))
    event = F.lit(1.)
    if status:
        flag = frame[status].cast("double")
        complete = complete & (F.abs(flag) < float("inf"))
        event = (~flag.isin(censors)).cast("double")
    keys = []
    for i, name in enumerate(terms):
        value = frame[name]
        if frame.schema[name].dataType.typeName() == "string":
            value = F.rtrim(value)
            complete = complete & (value != "")
        else:
            value = value.cast("double")
            complete = complete & (F.abs(value) < float("inf"))
        keys.append(value.alias(f"_x{i}"))
    source = frame.where(complete).select(time.alias("_time"), event.alias("_event"), *keys)
    return source.groupBy("_time", *(f"_x{i}" for i in range(len(terms)))).agg(
        F.count("*").cast("double").alias("_n"), F.sum("_event").alias("_d"))


def model_survival(frame, y, status, censors, groups):
    """One baseline and one row per observed time in each stratum."""
    counts = _survival_input(frame, y, status, censors, groups)
    keys = [f"_x{i}" for i in range(len(groups))]
    ordered = Window.partitionBy(*keys).orderBy("_time")
    forward = ordered.rowsBetween(Window.currentRow, Window.unboundedFollowing)
    through = ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    counts = counts.withColumn("_risk", F.sum("_n").over(forward))
    d, n, risk = F.col("_d"), F.col("_n"), F.col("_risk")
    # At a terminal failure, survival is zero and Greenwood's last term is undefined.
    logfactor = F.when(d < risk, F.log1p(-d / risk)).otherwise(0.)
    greenwood = F.when(d < risk, d / (risk * (risk - d))).otherwise(0.)
    curve = (counts.withColumn("_surv", F.when(d == risk, 0.).otherwise(F.exp(F.sum(logfactor).over(through))))
             .withColumn("_se", F.col("_surv") * F.sqrt(F.sum(greenwood).over(through)))
             .withColumn("_first", F.row_number().over(ordered) == 1))
    # Duplicate only the first observed time to include a baseline, even for events at zero.
    flags = F.when(F.col("_first"), F.array(F.lit(True), F.lit(False))).otherwise(F.array(F.lit(False)))
    result = curve.withColumn("_base", F.explode(flags))
    base = F.col("_base")
    return result.orderBy(*keys, "_time", base.desc()).select(
        *(F.col(k).alias(v) for k, v in zip(keys, groups)),
        F.when(base, 0.).otherwise(F.col("_time")).alias(y),
        F.when(base, 1.).otherwise(F.col("_surv")).alias("SURVIVAL"),
        F.when(base, 0.).otherwise(F.col("_se")).alias("SDF_STDERR"),
        ((~base) & (d == 0)).cast("double").alias("_CENSOR_"),
        risk.alias("_AT_RISK_"),
        F.when(base, 0.).otherwise(d).alias("_EVENTS_"),
        F.when(base, 0.).otherwise(n - d).alias("_CENSORED_"))


def _breslow(patterns, beta):
    """Log partial likelihood, score and information in a single descending time sweep."""
    p = len(beta)
    loglik = mass = 0.
    shift = -math.inf
    mean, score = [0.] * p, [0.] * p
    moment = [[0.] * p for _ in beta]
    info = [[0.] * p for _ in beta]
    for _, tied in groupby(patterns, key=lambda r: r[0]):
        failures = 0.
        for _, x, n, events in tied:
            eta = math.fsum(b * v for b, v in zip(beta, x))
            # Scale by the largest linear predictor in the current risk set.
            if eta > shift:
                factor = math.exp(shift - eta)
                mass *= factor
                for row in moment:
                    for j in range(p):
                        row[j] *= factor
                shift = eta
            weight = n * math.exp(eta - shift)
            new_mass = mass + weight
            delta = [x[j] - mean[j] for j in range(p)]
            for j in range(p):
                mean[j] += weight / new_mass * delta[j]
                score[j] += events * x[j]
                update = weight * (mass / new_mass) * delta[j]
                for k in range(j + 1):
                    moment[j][k] += update * delta[k]
            mass = new_mass
            loglik += events * eta
            failures += events
        if failures:
            loglik -= failures * (shift + math.log(mass))
            for j in range(p):
                score[j] -= failures * mean[j]
                for k in range(j + 1):
                    info[j][k] += failures / mass * moment[j][k]
                    info[k][j] = info[j][k]
    return loglik, score, info


def _fit_cox(patterns, p):
    if not any(d for _, _, _, d in patterns):
        raise ValueError("PHREG needs at least one failure among complete observations")
    # Center and scale so the Newton step tolerance is independent of the predictor units.
    count = sum(n for _, _, n, _ in patterns)
    means = [math.fsum(x[j] * n for _, x, n, _ in patterns) / count for j in range(p)]
    scales = [math.sqrt(math.fsum(n * (x[j] - means[j]) ** 2 for _, x, n, _ in patterns) / count)
              for j in range(p)]
    if not all(scales):
        raise ValueError("PHREG requires nonconstant predictors")
    rows = [(t, [(x[j] - means[j]) / scales[j] for j in range(p)], n, d) for t, x, n, d in patterns]
    rows.sort(reverse=True)
    beta = [0.] * p
    value, score, info = _breslow(rows, beta)
    for _ in range(50):
        step, inverse, _logdet = solve(info, score)
        if max(map(abs, step)) < 1e-10:
            return [(beta[j] / scales[j], math.sqrt(inverse[j][j]) / scales[j]) for j in range(p)]
        for h in range(20):
            trial = [b + delta * 0.5 ** h for b, delta in zip(beta, step)]
            updated, score, info = _breslow(rows, trial)
            if math.isfinite(updated) and updated >= value - 1e-12 * (1 + abs(value)):
                beta, value = trial, updated
                break
        else:
            break
    raise ValueError("PHREG failed to converge. Check separation and collinear predictors.")


def model_cox(frame, y, status, censors, effects):
    counts = _survival_input(frame, y, status, censors, effects).limit(25001).collect()
    if len(counts) > 25000:
        raise ValueError("PHREG supports up to 25000 distinct time and covariate patterns")
    patterns = [(row[0], row[1:-2], row[-2], row[-1]) for row in counts]
    estimates = _fit_cox(patterns, len(effects))
    report = []
    for name, (coef, se) in zip(effects, estimates):
        z = abs(coef / se)
        prob = math.erfc(z / math.sqrt(2.))
        ratio = math.exp(coef) if coef <= 709.782712893384 else None
        report.append((name, 1., coef, se, z * z, prob, ratio))
    return frame.sparkSession.createDataFrame(report,
        "Parameter string, DF double, Estimate double, StdErr double, ChiSq double, ProbChiSq double, HazardRatio double")
