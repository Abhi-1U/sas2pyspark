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

"""Compare old Python kernels with native expressions on the same cached Spark rows."""
import argparse
from statistics import median
from time import perf_counter

from pyspark.sql import SparkSession, functions as F
from sas_runtime import functions as S, numeric, characters, dynamic_formats


def benchmark(spark, count, repeats):
    data = spark.range(count, numPartitions=4).selectExpr(
        "cast(1970 + id % 100 as double) as y", "cast(1 + id % 12 as double) as m",
        "cast(id % 100000 - 50000 as double) / 10 as x").cache()
    assert data.count() == count
    y, m, x = map(F.col, ("y", "m", "x"))
    cases = [
        ("CATX", characters.cat_typed("catx", "-", y, True, m, True), S.catx("-", y, m)),
        ("MOD_integer", numeric.mod(y, m), S.mod(y, m)),
        ("MOD_fraction", numeric.mod(x, 0.3), S.mod(x, 0.3)),
        ("MODZ_fraction", numeric.modz(x, 0.3), S.modz(x, 0.3)),
        ("BEST12", dynamic_formats.putn(x, "BEST12."), S.put(x, "BEST12.")),
    ]
    print("case,rows,repeats,udf_median_s,native_median_s,speedup,checksum")
    for name, old, new in cases:
        frames = [data.select(F.sum(F.hash(value).cast("long")).alias("checksum")) for value in (old, new)]
        for i, frame in enumerate(frames):
            plan = frame._jdf.queryExecution().executedPlan().toString()
            assert ("BatchEvalPython" in plan) == (i == 0), plan[:300]
        times = [[], []]
        for run in range(repeats + 1):
            checks = []
            for i in ([0, 1] if run % 2 == 0 else [1, 0]):
                # Rebuild the action. Reusing a completed AQE plan can reuse its
                # materialized final shuffle and time only the driver fetch.
                action = data.select(F.sum(F.hash((old, new)[i]).cast("long")).alias("checksum"))
                start = perf_counter()
                checks.append(action.collect()[0].checksum)
                if run:
                    times[i].append(perf_counter() - start)
            assert checks[0] == checks[1], (name, checks)
        slow, fast = map(median, times)
        print(f"{name},{count},{repeats},{slow:.3f},{fast:.3f},{slow/fast:.2f},{checks[0]}", flush=True)
    data.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1000000)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    session = SparkSession.builder.master("local[2]").config("spark.sql.adaptive.enabled", "false").appName("SAS numeric benchmark").getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    try:
        benchmark(session, args.rows, args.repeats)
    finally:
        session.stop()
