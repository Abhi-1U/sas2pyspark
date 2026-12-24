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

"""Calendar windows and univariate forecasts on Spark, with SAS day numbers."""
import math

from pyspark.sql import Window, functions as F
from pyspark.sql.types import ArrayType, DoubleType


def _days(frame, name):
    col = frame[name]
    if frame.schema[name].dataType.typeName() in ("date", "timestamp", "timestamp_ntz"):
        return F.datediff(col.cast("date"), F.lit("1960-01-01"))
    return col.cast("double")


def _groups(frame, by):
    result = []
    for i, name in enumerate(by):
        col = frame[name]
        if frame.schema[name].dataType.typeName() == "string":
            col = F.rtrim(F.coalesce(col, F.lit("")))
        result.append(col.alias(f"_b{i}"))
    return result


def _names(by):
    return [f"_b{i}" for i in range(len(by))]


def _period(day, interval):
    day = F.when(day.isNull() | (day != F.floor(day)), F.raise_error("Expected a nonmissing SAS date")).otherwise(day.cast("int"))
    if interval == "DAY":
        return day
    if interval == "WEEK":  # Week begins on Sunday, 1960-01-03 is day 2.
        return F.floor((day - 2) / 7).cast("int")
    date = F.date_add(F.lit("1960-01-01").cast("date"), day)
    months = 12 * (F.year(date) - 1960) + F.month(date) - 1
    return F.floor(months / {"MONTH": 1, "QTR": 3, "YEAR": 12}[interval]).cast("int")


def _aligned(index, interval, align):
    def start(i):
        if interval == "DAY":
            return i
        if interval == "WEEK":
            return 7 * i + 2
        date = F.lit("1960-01-01").cast("date")
        month = i.cast("int") * {"MONTH": 1, "QTR": 3, "YEAR": 12}[interval]
        return F.datediff(F.add_months(date, month), date)

    first = start(index)
    if align == "B":
        return first.cast("double")
    last = start(index + 1) - 1
    return (F.floor((first + last) / 2) if align == "M" else last).cast("double")


def _calendar(frame, by, ident, variables, interval, mode, fill):
    keys = _names(by)
    values = [f"_v{i}" for i in range(len(variables))]
    projected = frame.select(*_groups(frame, by), _period(_days(frame, ident), interval).alias("_t"),
                             *(frame[v].cast("double").alias(alias) for v, alias in zip(variables, values)))
    agg = {"NONE": F.max, "AVG": F.avg, "SUM": F.sum, "MIN": F.min, "MAX": F.max,
           "MEDIAN": F.median, "N": F.count, "NMISS": lambda v: F.count("*") - F.count(v)}[mode]
    grouped = projected.groupBy(*keys, "_t").agg(F.count("*").alias("_size"),
                                                 *(agg(v).cast("double").alias(v) for v in values))
    win = Window.partitionBy(*keys).orderBy("_t")
    grouped = grouped.withColumn("_next", F.lead("_t").over(win))
    current = F.col("_t")
    distance = F.coalesce(F.col("_next") - current, F.lit(1))
    if mode == "NONE":
        valid = (F.col("_size") == 1) & (distance == 1)
        checked = F.when(valid, current).otherwise(F.raise_error(
            "Duplicate or skipped period. Specify ACCUMULATE= to aggregate transactions and fill gaps."))
        periods = grouped.withColumn("_period", checked)
    else:
        # Only expand each observed period up to the next period in its own BY group.
        end = F.when(distance > 1000000, F.raise_error("Series gap exceeds one million periods")).otherwise(
            current + distance - 1)
        periods = grouped.withColumn("_period", F.explode(F.sequence(current, end)))
    outputs = []
    for v in values:
        col = F.when(current == F.col("_period"), F.col(v))
        if fill is not False:
            col = F.coalesce(col, F.lit(float(fill)))
        outputs.append(col.alias(v))
    return periods.select(*keys, F.col("_period").alias("_t"), *outputs)


def _calendar_output(periods, by, ident, variables, interval, align):
    return periods.orderBy(*_names(by), "_t").select(
        *(F.col(k).alias(v) for k, v in zip(_names(by), by)), _aligned(F.col("_t"), interval, align).alias(ident),
        *(F.col(f"_v{i}").alias(name) for i, name in enumerate(variables)))


def forecast_timeseries(frame, by, ident, variables, interval, align, mode, fill):
    periods = _calendar(frame, by, ident, variables, interval, mode, fill)
    return _calendar_output(periods, by, ident, variables, interval, align)


def _smooth(series, model, lead):
    """Fit a level or trend to observed periods, preserving time through missing periods."""
    if model == "NONE":
        return [None] * lead
    first = next((i for i, x in enumerate(series) if x is not None), None)
    if first is None:
        return [None] * lead
    second = next((i for i in range(first + 1, len(series)) if series[i] is not None), None)
    trend = 0.
    if model == "LINEAR" and second is not None:
        trend = (series[second] - series[first]) / (second - first)

    def fit(alpha, beta):
        level, slope, sse = series[first], trend, 0.
        for actual in series[first + 1:]:
            level += slope
            if actual is None:
                continue
            error = actual - level
            sse += error * error
            if model == "DOUBLE":  # Brown's one-parameter local linear trend.
                level += alpha * (2 - alpha) * error
                slope += alpha * alpha * error
            else:
                level += alpha * error
                slope += alpha * beta * error
        return sse, level, slope

    # Bounded deterministic grid refinement avoids requiring a numerical library.
    alpha, beta, width = .5, .5 if model == "LINEAR" else 0., .5
    for _ in range(6):
        choices = [max(0., min(1., alpha + width * i / 5)) for i in range(-5, 6)]
        trends = [max(0., min(1., beta + width * i / 3)) for i in range(-3, 4)] if model == "LINEAR" else [0.]
        alpha, beta = min(((a, b) for a in choices for b in trends), key=lambda pair: fit(*pair)[0])
        width /= 3
    _, level, slope = fit(alpha, beta)
    return [float(level + i * slope) for i in range(1, lead + 1)]


def _model_rows(frame, by, inputs, names, predict):
    """Run one independent series per group on the executor. Only plain Python data crosses the UDF."""
    keys = _names(by)
    arrays = ArrayType(ArrayType(DoubleType()))
    grouped = frame.groupBy(*keys).agg(F.sort_array(F.collect_list(F.struct(*inputs))).alias("_series"))
    result = grouped.select(*keys, F.posexplode(F.udf(predict, arrays)("_series")).alias("_idx", "_row"))
    return result.orderBy(*keys, "_idx").select(*keys, *(F.col("_row")[i].alias(v) for i, v in enumerate(names)))


def forecast_esm(frame, by, ident, variables, interval, align, mode, fill, lead, model):
    periods = _calendar(frame, by, ident, variables, interval, mode, fill)
    if lead:
        fields = ["_t"] + [f"_v{i}" for i in range(len(variables))]

        def predict(rows):
            if not rows:
                return []
            future = [_smooth([row[i] for row in rows], model, lead) for i in range(1, len(fields))]
            return [[float(rows[-1][0] + h + 1)] + [values[h] for values in future] for h in range(lead)]

        periods = periods.unionByName(_model_rows(periods, by, fields, fields, predict))
    return _calendar_output(periods, by, ident, variables, interval, align)


def _ordered(frame, by, order):
    clauses = [frame[k].desc_nulls_last() if desc else frame[k].asc_nulls_first() for k, desc in order]
    groups = _groups(frame, by)
    win = Window.partitionBy(*groups).orderBy(*clauses)
    duplicate = F.count("*").over(Window.partitionBy(*groups, *(frame[k] for k, _ in order))) > 1
    return F.when(duplicate, F.raise_error("Ambiguous time-series order within BY group")).otherwise(
        F.row_number().over(win))


def _spline_curvature(x, y):
    """Second derivatives at the knots of a not-a-knot interpolating spline."""
    h = [b - a for a, b in zip(x, x[1:])]
    slopes = [(b - a) / width for a, b, width in zip(y, y[1:], h)]
    if len(x) == 2:
        return [0., 0.]
    if len(x) == 3:
        return [2 * (slopes[1] - slopes[0]) / sum(h)] * 3
    # Eliminate endpoint curvatures by equating the first two and last two
    # third derivatives. The remaining interior equations are tridiagonal.
    lower, upper = h[:-1], h[1:]
    diag = [2 * (a + b) for a, b in zip(lower, upper)]
    rhs = [6 * (b - a) for a, b in zip(slopes, slopes[1:])]
    diag[0], upper[0] = h[0] + 2 * h[1], h[1] - h[0]
    rhs[0] *= h[1] / (h[0] + h[1])
    diag[-1], lower[-1] = h[-1] + 2 * h[-2], h[-2] - h[-1]
    rhs[-1] *= h[-2] / (h[-1] + h[-2])
    for i in range(1, len(diag)):
        factor = lower[i] / diag[i - 1]
        diag[i] -= factor * upper[i - 1]
        rhs[i] -= factor * rhs[i - 1]
    rhs[-1] /= diag[-1]
    for i in range(len(diag) - 2, -1, -1):
        rhs[i] = (rhs[i] - upper[i] * rhs[i + 1]) / diag[i]
    left = rhs[0] + (rhs[0] - rhs[1]) * h[0] / h[1]
    right = rhs[-1] + (rhs[-1] - rhs[-2]) * h[-1] / h[-2]
    return [left] + rhs + [right]


def _spline_fill(times, values):
    """Fill interior gaps at their actual ID coordinates, leaving endpoints unchanged."""
    knots = [i for i, y in enumerate(values) if y is not None]
    if len(knots) < 2 or knots[-1] - knots[0] + 1 == len(knots):
        return values
    curv = _spline_curvature([times[i] for i in knots], [values[i] for i in knots])
    for i, (lo, hi) in enumerate(zip(knots, knots[1:])):
        width = times[hi] - times[lo]
        for j in range(lo + 1, hi):
            b = (times[j] - times[lo]) / width
            a = 1. - b
            correction = (a ** 3 - a) * curv[i] + (b ** 3 - b) * curv[i + 1]
            values[j] = a * values[lo] + b * values[hi] + width ** 2 * correction / 6
    return values


def _interpolate(frame, keys, ident, count):
    axis = "_id" if ident else "_position"
    variables = [f"_v{i}" for i in range(count)]
    preserved = [c for c in frame.columns if c not in keys and c not in variables]

    def fill(rows):
        times = [r[axis] for r in rows]
        if any(t is None or not math.isfinite(t) for t in times) or any(a >= b for a, b in zip(times, times[1:])):
            raise ValueError("EXPAND needs distinct finite IDs within each BY group")
        return [_spline_fill(times, [r[v] for r in rows]) for v in variables]

    # Keep original columns in Spark to preserve their types and row alignment.
    grouped = frame.groupBy(*keys).agg(F.sort_array(F.collect_list(F.struct(*preserved, *variables))).alias("_rows"))
    filled = F.udf(fill, ArrayType(ArrayType(DoubleType())))("_rows")
    result = grouped.select(*keys, filled.alias("_filled"), F.posexplode("_rows").alias("_idx", "_row"))
    return result.select(*keys, *(F.col("_row")[name].alias(name) for name in preserved),
                         *(F.col("_filled")[i][F.col("_idx")].alias(v) for i, v in enumerate(variables)))


def forecast_expand_spline(frame, by, ident, order, plans, copy):
    return forecast_expand(frame, by, ident, order, plans, copy, _interpolate)


def forecast_expand(frame, by, ident, order, plans, copy, interpolate=None):
    keys = _names(by)
    expressions = [*_groups(frame, by), _ordered(frame, by, order).alias("_position")]
    if ident:
        expressions.append(_days(frame, ident).alias("_id"))
    expressions.extend(frame[name].alias(f"_c{i}") for i, name in enumerate(copy))
    expressions.extend(frame[name].cast("double").alias(f"_v{i}") for i, (name, _, _) in enumerate(plans))
    result = frame.select(*expressions)
    if interpolate:
        result = interpolate(result, keys, ident, len(plans))
    win = Window.partitionBy(*keys).orderBy("_position")
    for i, (_, _, ops) in enumerate(plans):
        alias = f"_v{i}"
        for op, n in ops:
            col = F.col(alias)
            if op.startswith("MOV"):
                agg = {"MOVAVE": F.avg, "MOVSUM": F.sum, "MOVMIN": F.min, "MOVMAX": F.max,
                       "MOVSTD": F.stddev_samp}[op]
                value = agg(col).over(win.rowsBetween(1 - n, 0))
            elif op in ("TRIMLEFT", "TRIMRIGHT"):
                keep = F.col("_position") > n if op == "TRIMLEFT" else F.lead("_position", n).over(win).isNotNull()
                value = F.when(keep, col)
            elif op == "LEAD":
                value = F.lead(col, n).over(win)
            else:
                prior = F.lag(col, n).over(win)
                value = prior if op == "LAG" else col - prior
                if op == "PCTDIF":
                    value = F.try_divide(value, prior) * 100.
            result = result.withColumn(alias, value)
    time = F.col("_id") if ident else F.col("_position") - 1
    return result.orderBy(*keys, "_position").select(
        *(F.col(k).alias(v) for k, v in zip(keys, by)), time.cast("double").alias(ident or "TIME"),
        *(F.col(f"_v{i}").alias(dest) for i, (_, dest, _) in enumerate(plans)),
        *(F.col(f"_c{i}").alias(name) for i, name in enumerate(copy)))


def _ar_input(frame, by, order, variable, ident=False, interval=False):
    pos = _ordered(frame, by, order)
    time = pos
    if ident:
        time = _days(frame, ident)
        if interval:
            time = _period(time, interval)
    return frame.select(*_groups(frame, by), pos.alias("_pos"), time.alias("_time"),
                        frame[variable].cast("double").alias("_value"))


def _difference(rows, diff, allow_missing=False):
    values = [r[2] if r[2] is not None and math.isfinite(r[2]) else None for r in rows]
    if not allow_missing and None in values:
        raise ValueError("ARIMA requires a complete finite series. Fill gaps before fitting.")
    if diff:
        values = [b - a if a is not None and b is not None else None for a, b in zip(values, values[1:])]
    return values


def _autoreport(rows, diff, nlag):
    values = _difference(rows, diff, allow_missing=True)
    n = len(values)
    if not n:
        return []
    observed = [v for v in values if v is not None]
    mean = math.fsum(observed) / len(observed) if observed else None
    z = [x - mean if x is not None else None for x in values]
    last = min(n - 1, nlag or min(24, n // 4))
    cov = []
    for lag in range(last + 1):
        products = [z[i] * z[i - lag] for i in range(lag, n) if z[i] is not None and z[i - lag] is not None]
        divisor = n if len(observed) == n else len(products)
        cov.append(math.fsum(products) / divisor if divisor else None)
    # Durbin-Levinson recursion on the sample autocovariance sequence.
    partial, variance = [], cov[0]
    result = [[0., cov[0], 1. if variance else None, 1. if variance else None]]
    for k in range(1, last + 1):
        value = None
        if variance and variance > 0 and cov[k] is not None:
            value = (cov[k] - math.fsum(coef * cov[k - i - 1] for i, coef in enumerate(partial))) / variance
        if value is None or abs(value) >= 1:
            # Pairwise covariances need not be positive definite. Stop the PACF recursion.
            value, variance = None, None
        else:
            partial = [a - value * b for a, b in zip(partial, reversed(partial))] + [value]
            variance *= 1. - value * value
        corr = cov[k] / cov[0] if cov[0] and cov[k] is not None else None
        result.append([float(k), cov[k], corr, value])
    return result


def forecast_identify(frame, by, order, variable, diff, nlag):
    source = _ar_input(frame, by, order, variable)
    names = ["LAG", "COV", "CORR", "PARTCORR"]
    result = _model_rows(source, by, ["_pos", "_time", "_value"], names,
                         lambda rows: _autoreport(rows, diff, nlag))
    return result.select(*(F.col(k).alias(v) for k, v in zip(_names(by), by)), *names)


def _ar_lags(values, p, intercept):
    """Conditional least squares on the available complete lag vectors."""
    n = len(values) - p
    if n <= p + int(intercept):
        raise ValueError("Too few observations to fit the requested autoregression")
    y = values[p:]
    x = [values[p - k:len(values) - k] for k in range(1, p + 1)]
    means = [math.fsum(vec) / n if intercept else 0. for vec in [y] + x]

    def dot(a, b):
        return math.fsum(i * j for i, j in zip(a, b))

    # Fit by modified Gram-Schmidt QR, avoiding normal equations and third-party libraries.
    q, r, rhs = [], [], []
    target = [v - means[0] for v in y]
    for i, vec in enumerate(x):
        column = [v - means[i + 1] for v in vec]
        scale = math.sqrt(dot(column, column))
        upper = []
        for basis in q:
            a = dot(column, basis)
            upper.append(a)
            column = [u - a * v for u, v in zip(column, basis)]
        diagonal = math.sqrt(dot(column, column))
        if diagonal <= 1e-12 * scale:
            raise ValueError("Singular ARIMA lag design. Choose a lower order or first difference.")
        r.append(upper + [diagonal])
        q.append([v / diagonal for v in column])
        rhs.append(dot(q[-1], target))
    coefs = [0.] * p
    for j in reversed(range(p)):
        coefs[j] = (rhs[j] - math.fsum(r[k][j] * coefs[k] for k in range(j + 1, p))) / r[j][j]
    constant = means[0] - dot(coefs, means[1:])
    return constant, coefs, n - p - int(intercept)


def _ar_fit(rows, diff, p, intercept, lead):
    if not rows:
        return []
    if any(b[1] is None or a[1] is None or b[1] - a[1] != 1 for a, b in zip(rows, rows[1:])):
        raise ValueError("ARIMA needs equally spaced observations in ID order")
    y = _difference(rows, diff)
    constant, phi, df = _ar_lags(y, p, intercept)

    def prediction(i):
        return constant + math.fsum(a * y[i - k] for k, a in enumerate(phi, 1))

    residuals = [y[i] - prediction(i) for i in range(p, len(y))]
    sigma = math.sqrt(math.fsum(v * v for v in residuals) / df)
    first = p + int(diff)
    result = []

    def emit(t, observed, fitted, se):
        half = 1.959963984540054 * se if se is not None else None
        result.append([float(t), observed, fitted, se,
                       fitted - half if fitted is not None else None,
                       fitted + half if fitted is not None else None,
                       observed - fitted if observed is not None and fitted is not None else None])

    for i, row in enumerate(rows):
        fitted = row[2] - residuals[i - first] if i >= first else None
        emit(row[1], row[2], fitted, sigma if fitted is not None else None)
    impulse = [1.]
    previous, total, variance = rows[-1][2], 0., 0.
    for h in range(lead):
        estimate = prediction(len(y))
        y.append(estimate)
        previous = previous + estimate if diff else estimate
        total = total + impulse[h] if diff else impulse[h]
        variance += total * total
        emit(rows[-1][1] + h + 1, None, previous, sigma * math.sqrt(variance))
        impulse.append(math.fsum(a * impulse[h - k] for k, a in enumerate(phi) if k <= h))
    return result


def forecast_arima(frame, by, order, variable, diff, p, intercept, lead, ident, interval):
    source = _ar_input(frame, by, order, variable, ident, interval)
    fields = ["_time", "_value", "_forecast", "_std", "_lo", "_hi", "_res"]
    model = _model_rows(source, by, ["_pos", "_time", "_value"], fields,
                        lambda rows: _ar_fit(rows, diff, p, intercept, lead))
    output = [F.col(k).alias(v) for k, v in zip(_names(by), by)]
    if ident:
        time = F.col("_time")
        output.append((_aligned(time, interval, "B") if interval else time).alias(ident))
    names = [variable, "FORECAST", "STD", "L95", "U95", "RESIDUAL"]
    return model.select(*output, *(F.col(k).alias(v) for k, v in zip(fields[1:], names)))
