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

"""Compare native Columns with the retained SAS kernels and exercise generated Delta jobs."""
import math
from datetime import date
from tempfile import TemporaryDirectory

from pyspark.sql import functions as F, SparkSession
from sas_runtime import calendar, characters, functions as S, prx
from spark_ordering import run


def native(df):
    plan = df._jdf.queryExecution().executedPlan().toString()
    assert "Python" not in plan and "BatchEval" not in plan, plan
    return df


def compare(df, module, cases):
    # Tuples designate field names, all other arguments are driver literals.
    for start in range(0, len(cases), 6):
        batch = cases[start:start+6]
        fields = []
        for i, (name, *args) in enumerate(batch):
            args = [F.col(x[0]) if isinstance(x, tuple) else x for x in args]
            fields.append(getattr(S, name)(*args).alias("out" + str(i)))
        for row in native(df.select("*", *fields)).collect():
            for i, (name, *args) in enumerate(batch):
                args = [row[x[0]] if isinstance(x, tuple) else x for x in args]
                try:
                    expected = getattr(module, name).__wrapped__(*args)
                except (ValueError, TypeError, OverflowError):
                    expected = None
                actual = row["out" + str(i)]
                assert actual == expected or (isinstance(expected, float) and actual is not None
                    and math.isclose(actual, expected, abs_tol=1e-12)), (name, args, actual, expected)


def verify(spark, root):
    text = spark.createDataFrame([(s, "a", n) for n, s in enumerate(
        [None, "", "é/x.a-b", "aA a a1", "  a  ", "X😀 a", "xßé-a", "A-Z\E", "aaab"])],
        "s string, needle string, n long")
    s, needle = ("s",), ("needle",)
    compare(text, characters, [
        ("propcase", s), ("propcase", s, "-"), ("propcase", s, needle),
        ("repeat", s, 2), ("repeat", s, -1), ("repeat", s, ("n",)),
        ("translate", s, "AB", "aAb", "z", "a"), ("translate", s, "x", needle),
        ("verify", s, "aé"), ("verify", s, needle), ("indexc", s, "é", "b"), ("indexc", s, needle),
        ("findc", s, "A", "ib"), ("findc", s, "b", -4), ("findc", s, "a", "kt", 2),
        ("findc", s, "", "d"), ("findc", s, needle, "i"), ("countc", s, "A", "it"),
        ("countc", s, "a", "k"), ("countc", s, needle), ("count", s, "aa"),
        ("count", s, needle, "i"), ("count", s, ""), ("findw", s, "a"),
        ("findw", s, needle, " ", "i"), ("indexw", s, "a"), ("indexw", s, " a "),
        ("indexw", s, ""), ("findw", s, r"A-Z\E", " ")])
    compare(text, prx, [
        ("prxmatch", "/[a-z]+/i", s), ("prxmatch", r"/\d+/", s),
        ("prxchange", "s/(a)/x$1/i", 1, s), ("prxchange", "s/a/x/i", -1, s),
        ("prxchange", "s/[a-z]+//", 1, s)])
    dates = [calendar._day(date.fromisoformat(d)) for d in
             ("2020-02-29", "2019-02-28", "2024-01-01", "2023-01-01", "2020-12-31", "1960-01-01")]
    d = spark.createDataFrame([(float(v), float(dates[i-1]), 2024., 2024060.) for i, v in enumerate(dates)]
        + [(None, 1., None, None), (1.5, 0., 24., 23366.), (-1., 90., 23., 24060.)],
        "d double, e double, y double, jul double")
    a, b, y = ("d",), ("e",), ("y",)
    compare(d, calendar, [
        ("week", a), ("week", a, "V"), ("week", a, "W"), ("juldate", a, 1926),
        ("juldate7", a), ("datejul", ("jul",), 1926), ("yyq", y, 2, 1926),
        ("nwkdom", 5, 2, 2, y), ("holiday", "Christmas", y), ("holiday", "Thanksgiving", y),
        *[("holiday", key, y) for key in ("victoria", "canadaobserved", "veteransusg", "veteransusps")],
        ("datdif", a, b, "30/360"), ("datdif", a, b, "ACT/ACT"),
        *[("yrdif", a, b, method) for method in ("ACT/ACT", "30/360", "AGE", "ACT/365", "ACT/360")]])
    options = d.withColumn("method", F.lit("W")).withColumn("basis", F.lit("30/360"))
    compare(options, calendar, [("week", a, ("method",)), ("datdif", a, b, ("basis",))])
    src = spark.createDataFrame([(1., 2., "é a a", 1.)], "id double, amount double, code string, seq double")
    frames, queries = run(spark, """
        data dst;set src;name=propcase(code); pos=findw(code,'a');
          hits=countc(code,'a'); edited=prxchange('s/a/Z/',1,code);
          holiday_day=holiday('christmas',2024);run;
        proc sql;select indexw(code,'a') as pos, count(code,'a') as hits,
          prxmatch('/[A-Z]/i',code) as matchpos, week(amount,'V') as wk from src;quit;
        """, {"src": src})
    assert tuple(native(queries[0]).first()) == (4, 2, 4, 53)
    native(frames["dst"]).write.format("delta").save(root + "/dst")
    row = spark.read.format("delta").load(root + "/dst").first()
    assert (row.name.rstrip(), row.pos, row.hits, row.edited.rstrip()) == ("É A A", 4, 2, "é Z a")
    assert row.holiday_day == calendar._day(date(2024, 12, 25))
    _, fallback = run(spark, """
        proc sql;select prxchange("s/a/z/",2,code) as edited,
          findw(code,"a"," ","b") as lastword from src;quit;
        """, {"src": src})
    assert "Python" in fallback[0]._jdf.queryExecution().executedPlan().toString()
    assert tuple(fallback[0].first()) == ("é z z", 6)
if __name__ == "__main__":
    with TemporaryDirectory() as root:
        spark = (SparkSession.builder.master("local[2]")
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", root + "/warehouse")
                 .config("spark.sql.shuffle.partitions", 2)
                 .config("spark.databricks.delta.snapshotPartitions", 2)
                 .config("spark.ui.showConsoleProgress", "false")
                 .config("spark.sql.ansi.enabled", "true").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            verify(spark, root)
            print("Native P1 regressions passed", spark.version)
        finally:
            spark.stop()
