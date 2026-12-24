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

"""Statistical procedures for Spark, with scalar inference on grouped summaries."""
import math
from decimal import Decimal

from pyspark.sql import Window, functions as F


def _beta_fraction(a, b, x):
    """Modified Lentz continued fraction for the regularized incomplete beta."""
    def nonzero(v):
        return v if abs(v) >= 1e-290 else math.copysign(1e-290, v)
    c = 1.
    d = 1. / nonzero(1. - (a + b) * x / (a + 1.))
    value = d
    for m in range(1, 1025):
        t = a + 2 * m
        for coefficient in (m * (b - m) * x / ((t - 1) * t),
                            -(a + m) * (a + b + m) * x / (t * (t + 1))):
            d = 1. / nonzero(1. + coefficient * d)
            c = nonzero(1. + coefficient / c)
            update = c * d
            value *= update
        if abs(1. - update) < 1e-14:
            return value
    raise ArithmeticError("Incomplete beta continued fraction did not converge")


def _beta_cdf(x, a, b):
    if x <= 0. or x >= 1.:
        return 0. if x <= 0. else 1.
    log_factor = (math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b)
                  + a * math.log(x) + b * math.log1p(-x))
    factor = math.exp(log_factor)
    if x < (a + 1.) / (a + b + 2.):
        result = factor * _beta_fraction(a, b, x) / a
    else:
        result = 1. - factor * _beta_fraction(b, a, 1. - x) / b
    return min(1., max(0., result))


def _t_probability(t, df):
    """Two-sided Student probability, including nonintegral Welch degrees of freedom."""
    if t is None or df is None or df <= 0 or math.isnan(t):
        return None
    return _beta_cdf(df / (df + t * t), df / 2., .5)


def _f_probability(f, df1, df2):
    """F upper tail."""
    if f is None or df1 <= 0 or df2 <= 0 or not f >= 0:
        return None
    return _beta_cdf(df2 / (df2 + df1 * f), df2 / 2., df1 / 2.)


def _chi_probability(chi, df):
    """Chi-square upper tail for positive integral degrees of freedom."""
    if chi is None or df <= 0 or not chi >= 0:
        return None
    if int(df) != df:
        raise ValueError("Chi-square degrees of freedom must be an integer")
    if not math.isfinite(chi):
        return 0.
    if chi == 0:
        return 1.
    # Q(a+1,x) = Q(a,x) + exp(-x) x**a / Gamma(a+1).
    x = chi / 2.
    if x == 0.:
        return 1.
    a = .5 if df % 2 else 1.
    tail = math.erfc(math.sqrt(x)) if a == .5 else math.exp(-x)
    while a < df / 2:
        tail += math.exp(a * math.log(x) - x - math.lgamma(a + 1))
        a += 1
    return min(1., tail)


def _t_limit(alpha, df):
    lo, hi = 0., 1.
    while _t_probability(hi, df) > alpha:
        hi *= 2.
    for _ in range(60):
        mid = (lo + hi) / 2.
        if _t_probability(mid, df) > alpha:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2.


def _report(frame, labels, values, rows):
    """Return double-valued statistics even when an entire result field is null."""
    names = values.split() if isinstance(values, str) else values
    fields = [name + " string" for name in labels.split()]
    fields.extend("`" + name.replace("`", "``") + "` double" for name in names)
    start = len(labels.split())
    data = [tuple(row[:start]) + tuple(float(x) if x is not None else None for x in row[start:])
            for row in rows]
    return frame.sparkSession.createDataFrame(data, ", ".join(fields))


def _field(name):
    return F.col("`" + name.replace("`", "``") + "`")


def _number(name):
    return F.nanvl(_field(name).cast("double"), F.lit(None).cast("double"))


def _group(name, character):
    if character:
        return F.rtrim(F.coalesce(_field(name), F.lit("")))
    return _number(name)


def _keys(keys):
    return [_group(name, character) for name, character in keys]


def _ordered_values(values, pct):
    """SAS percentile definition 5 with an integer percentile argument."""
    n = F.size(values)
    scaled = n.cast("long") * pct
    # An exact boundary averages the adjacent order statistics.
    position = (scaled / 100).cast("int")
    right = F.get(values, position)
    return F.when(n == 0, F.lit(None).cast("double")).when(
        (scaled % 100) == 0, F.get(values, position - 1) * .5 + right * .5).otherwise(right)


def stats_univariate(frame, names, outputs):
    measures = []
    for i, name in enumerate(names):
        col = _number(name)
        measures.append(F.struct(
            F.count(col).cast("double").alias("N"),
            (F.count("*") - F.count(col)).cast("double").alias("NMISS"),
            F.avg(col).alias("MEAN"), F.stddev_samp(col).alias("STD"),
            F.var_samp(col).alias("VAR"), F.sum(col).alias("SUM"),
            F.min(col).alias("MIN"), F.max(col).alias("MAX"),
            F.sort_array(F.collect_list(col)).alias("values")).alias("s" + str(i)))
    summary = frame.agg(*measures)
    def measure(i, stat):
        result = F.col("s" + str(i))
        if stat == "RANGE":
            return result.MAX - result.MIN
        if stat == "QRANGE":
            return _ordered_values(result["values"], 75) - _ordered_values(result["values"], 25)
        if stat.startswith("P"):
            return _ordered_values(result["values"], int(stat[1:]))
        return result[stat]
    if outputs:
        return summary.select(*[measure(i, stat).alias(alias) for i, stat, alias in outputs])
    fields = {"N":"N", "NMISS":"NMiss", "MEAN":"Mean", "STD":"StdDev", "VAR":"Variance",
              "SUM":"Sum", "MIN":"Min", "P1":"P1", "P5":"P5", "P10":"P10",
              "P25":"Q1", "P50":"Median", "P75":"Q3", "P90":"P90", "P95":"P95",
              "P99":"P99", "MAX":"Max", "RANGE":"Range", "QRANGE":"QRange"}
    rows = [F.struct(F.lit(name).alias("Variable"),
                     *(measure(i, stat).alias(label) for stat, label in fields.items()))
            for i, name in enumerate(names)]
    return summary.select(F.explode(F.array(*rows)).alias("row")).select("row.*")


def stats_corr(frame, names, other, nomiss, matrix):
    """Pearson coefficients with pairwise deletion, optionally complete-case."""
    columns = list(dict.fromkeys(names + other))
    if nomiss:
        for name in columns:
            frame = frame.where(_number(name).isNotNull())
    measures, pairs = [], {}
    for left in names:
        for right in other or names:
            key = tuple(sorted([left, right]))
            if key in pairs:
                continue
            x, y = _number(left), _number(right)
            present = x.isNotNull() & y.isNotNull()
            pairs[key] = len(measures)
            coefficient = F.nanvl(F.corr(x, y), F.lit(None).cast("double"))
            measures.append(F.struct(F.count(F.when(present, 1)).alias("n"),
                                     coefficient.alias("r")).alias("pair" + str(len(measures))))
    if matrix:
        for name in names:
            x = _number(name)
            measures.append(F.struct(F.avg(x).alias("mean"), F.stddev_samp(x).alias("std"),
                                     F.count(x).alias("n")).alias("var" + str(len(measures))))
    data = frame.agg(*measures).first()
    if matrix:
        rows = [(kind, "", *(data[len(pairs) + i][kind.lower()] for i in range(len(names))))
                for kind in ("MEAN", "STD", "N")]
        rows.extend(("CORR", a, *(data[pairs[tuple(sorted([a,b]))]].r for b in names)) for a in names)
        return _report(frame, "_TYPE_ _NAME_", names, rows)
    rows = []
    for left in names:
        for right in other or names:
            n, r = data[pairs[tuple(sorted([left, right]))]]
            prob = None
            if n > 2 and r is not None and left != right:
                prob = _t_probability(r * math.sqrt((n-2)/(1-r*r)), n-2) if abs(r) < 1 else 0.
            rows.append((left, right, n, r, prob))
    return _report(frame, "Variable WithVariable", "N Pearson Prob", rows)


def stats_standardize(frame, names, groups, method, options):
    window = Window.partitionBy(*_keys(groups))
    columns = {}
    for name in names:
        x = _number(name)
        mean = F.avg(x).over(window)
        sd = (F.stddev_pop(x) if options.get("VARDEF") == "N" else F.stddev_samp(x)).over(window)
        if method == "STANDARD":
            target = F.lit(options["MEAN"]) if "MEAN" in options else mean
            value = x
            if "STD" in options:
                value = target + F.when(sd > 0., ((x - mean) / sd) * options["STD"]).otherwise(F.lit(0.))
            elif "MEAN" in options:
                value = target + (x - mean)
            missing = target if options.get("REPLACE") else F.lit(None)
        else:
            if method == "RANGE":
                center = F.min(x).over(window)
                scale = F.max(x).over(window) - center
            elif method == "MEDIAN":
                center, scale = F.median(x).over(window), F.lit(1.)
            else:
                center, scale = mean, sd if method == "STD" else F.lit(1.)
            if options.get("REPONLY"):
                columns[name] = F.coalesce(x, center)
                continue
            value = F.when(scale > 0., (x - center) / scale).otherwise(F.lit(0.))
            value = value * options.get("MULT", 1.) + options.get("ADD", 0.)
            missing = F.lit(options.get("ADD", 0.)) if options.get("REPLACE") else F.lit(None)
        columns[name] = F.when(x.isNull(), missing).otherwise(value).cast("double")
    return frame.withColumns(columns)


def stats_srs(frame, strata, options):
    """Simple random sampling without replacement, including exact stratum sizes."""
    keys = _keys(strata)
    window = Window.partitionBy(*keys)
    # Add an independent priority to every observation, including duplicate rows.
    random = F.rand(int(options["SEED"])) if options.get("SEED") else F.rand()
    size = F.count("*").over(window)
    # Keep exact decimal boundaries when rounding a fractional sample count up.
    goal = (F.ceil(size * F.lit(Decimal(str(options["SAMPRATE"])))) if "SAMPRATE" in options
            else F.lit(int(options["SAMPSIZE"])))
    if options.get("SELECTALL"):
        goal = F.least(size, goal)
    else:
        goal = F.when(goal <= size, goal).otherwise(F.raise_error("SURVEYSELECT sample exceeds available units"))
    selected = (F.row_number().over(window.orderBy(random)) <= goal).cast("double")
    flag = "__sample_selected"
    while flag.lower() in {name.lower() for name in frame.columns}:
        flag += "_"
    fields = {flag: selected}
    if options.get("STATS"):
        fields.update(SelectionProb=goal / size, SamplingWeight=size / goal)
    result = frame.withColumns(fields)
    if options.get("OUTALL"):
        return result.withColumnRenamed(flag, "Selected")
    return result.where(_field(flag) == 1.).drop(flag)


def _sample_ci(mean, stderr, df, alpha):
    if mean is None or stderr is None or df is None or df <= 0:
        return None, None
    amount = _t_limit(alpha, df) * stderr
    return mean - amount, mean + amount


def stats_surveymeans(frame, names, weight, alpha):
    """Unstratified independent PSUs with no finite-population correction."""
    rows = []
    for name in names:
        weight_expr = _number(weight) if weight else F.lit(1.)
        sample = frame.select(_number(name).alias("x"), weight_expr.alias("w"))
        sample = sample.where(F.col("x").isNotNull() & (F.col("w") > 0.))
        x, w = F.col("x"), F.col("w")
        n, mass, total = sample.agg(F.count("*"), F.sum(w), F.sum(x * w)).first()
        mean, stderr = None, None
        if n:
            mean = total / mass
            if n > 1:
                if weight:
                    ss = sample.agg(F.sum(F.pow(w * (x - mean), 2))).first()[0]
                    stderr = math.sqrt(ss * (n / (n - 1))) / mass
                else:
                    stderr = sample.agg(F.stddev_samp(x)).first()[0] / math.sqrt(n)
        rows.append((name, n, mass, total, mean, stderr, *_sample_ci(mean, stderr, n - 1, alpha)))
    return _report(frame, "Variable", "N SumWgt Sum Mean StdErr LowerCLMean UpperCLMean", rows)


def _classified(frame, name, group):
    sample = frame.select(_group(*group).alias("g"), _number(name).alias("x"))
    valid = F.col("g").isNotNull() & F.col("x").isNotNull()
    if group[1]:
        valid = valid & (F.col("g") != "")
    return sample.where(valid)


def _class_moments(frame, name, group, limit):
    classes = _classified(frame, name, group).groupBy("g").agg(
        F.count("*").alias("n"), F.avg("x").alias("mean"), F.var_samp("x").alias("var"))
    rows = classes.orderBy("g").limit(limit + 1).collect()
    if len(rows) > limit:
        raise ValueError(f"Too many class levels for {name} (maximum {limit})")
    return rows


def stats_ttest(frame, names, group, h0, alpha):
    """One- and independent two-sample t tests, with two-sided confidence intervals."""
    rows = []
    for name in names:
        first, second = "", ""
        def record(method, n, mean, variance, df):
            stderr = math.sqrt(variance) if variance is not None else None
            t = (mean - h0) / stderr if stderr else None
            rows.append((name, method, first, second, n, mean, stderr, df, t, _t_probability(t, df),
                         *_sample_ci(mean, stderr, df, alpha)))
        if not group:
            x = _number(name)
            n, mean, var = frame.agg(F.count(x), F.avg(x), F.var_samp(x)).first()
            record("One-sample", n, mean, var / n if n >= 2 else None, n - 1 if n else None)
        else:
            classes = _class_moments(frame, name, group, 2)
            if len(classes) != 2:
                raise ValueError("TTEST requires two nonmissing classes with observations")
            a, b = classes
            first, second = str(a.g), str(b.g)
            n = a.n + b.n
            diff = a.mean - b.mean
            if a.n < 2 or b.n < 2:
                raise ValueError("TTEST requires at least two nonmissing values per class")
            pooled = ((a.n - 1) * a.var + (b.n - 1) * b.var) / (n - 2)
            record("Pooled", n, diff, pooled * (1 / a.n + 1 / b.n), n - 2)
            va, vb = a.var / a.n, b.var / b.n
            denominator = va**2 / (a.n - 1) + vb**2 / (b.n - 1)
            df = (va + vb)**2 / denominator if denominator else None
            record("Satterthwaite", n, diff, va + vb, df)
    return _report(frame, "Variable Method Class1 Class2", "N Mean StdErr DF tValue Probt LowerCL UpperCL", rows)


def stats_anova(frame, names, group):
    rows = []
    for name in names:
        classes = _class_moments(frame, name, group, 4096)
        k = len(classes)
        n = sum(r.n for r in classes)
        if k < 2:
            raise ValueError("ANOVA requires at least two nonmissing class levels")
        mean = math.fsum(r.n * r.mean for r in classes) / n
        model = math.fsum(r.n * (r.mean - mean)**2 for r in classes)
        error = math.fsum((r.n - 1) * r.var for r in classes if r.n > 1)
        df1, df2 = k - 1, n - k
        msm, mse = model / df1, error / df2 if df2 else None
        f = msm / mse if mse else None
        rows.extend([(name, "Model", df1, model, msm, f, _f_probability(f, df1, df2)),
                     (name, "Error", df2, error, mse, None, None),
                     (name, "Corrected Total", n - 1, model + error, None, None, None)])
    return _report(frame, "Variable Source", "DF SumSq MeanSq FValue ProbF", rows)


def stats_npar1way(frame, names, group, correction):
    """Wilcoxon rank sums with midranks and tie-adjusted Kruskal-Wallis."""
    rows = []
    for name in names:
        sample = _classified(frame, name, group)
        ties = F.count("*").over(Window.partitionBy("x"))
        rank = F.rank().over(Window.orderBy("x")) + (ties - 1) / 2.
        scores = sample.select("g", rank.alias("rank"), ties.cast("double").alias("ties"))
        # Repeating (t²-1) across t equal observations yields the cubic tie correction.
        levels = scores.groupBy("g").agg(F.count("*").alias("n"), F.sum("rank").alias("total"),
                                         F.sum(F.col("ties")**2 - 1.).alias("correction"))
        groups = levels.orderBy("n", "g").limit(4097).collect()
        if not 2 <= len(groups) <= 4096:
            raise ValueError("NPAR1WAY requires between 2 and 4096 nonempty classes")
        n = sum(r.n for r in groups)
        adjusted = 1 - sum(r.correction for r in groups) / (n**3 - n)
        center = (n + 1) / 2.
        between = math.fsum(r.n * (r.total / r.n - center)**2 for r in groups)
        df = len(groups) - 1
        chi = (12. * between / (n * (n + 1))) / adjusted if adjusted else None
        for r in groups:
            rows.append((name, "Rank sums", str(r.g), r.n, r.total, r.n * center,
                         r.total / r.n, None, None, None))
        if len(groups) == 2:
            a, b = groups
            sigma = math.sqrt(a.n * b.n * (n + 1) * adjusted / 12.)
            diff = a.total - a.n * center
            if correction:
                diff = math.copysign(max(0., abs(diff) - .5), diff)
            z = diff / sigma if sigma else None
            p = math.erfc(abs(z) / math.sqrt(2.)) if z is not None else None
            rows.append((name, "Wilcoxon Z", str(a.g), n, a.total, a.n * center,
                         None, z, None, p))
        rows.append((name, "Kruskal-Wallis", "", n, None, None, None, chi, df, _chi_probability(chi, df)))
    return _report(frame, "Variable Test Level", "N SumScores Expected MeanScore Statistic DF Prob", rows)
