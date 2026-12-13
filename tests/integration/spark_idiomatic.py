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

"""Differential smoke test for generic PySpark jobs on bounded fixtures.

Run with --generate DIR on the compiler host and --jobs DIR on Spark, or
without arguments where both are installed. --candidate accepts a reviewed
Python rewrite of the same fixture with a run(spark) entry point.
"""
import argparse
import math
import runpy
import subprocess
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

SOURCE = """data report;
  set orders;
  copy=amount;
  discarded=amount+42;
  money=round(copy, 0.01);
  ratio=amount/divisor;
  if amount>10 then band=3;
  else if amount>0 then band=2;
  else band=1;
  drop discarded copy;
run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,ORDERS,id,numeric,8,1
WORK,ORDERS,amount,numeric,8,2
WORK,ORDERS,divisor,numeric,8,3
"""
SEED = [(1., 12.25, 2.), (2., 0., 1.), (1., 12.25, 2.)]
EDGES = [(3., None, 1.), (4., 1.005, 0.), (5., -1.005, None),
         (6., float(2**53), 2.), (7., 10., 1.), (8., 1e300, 1e-30)]


def generate(directory):
    directory.mkdir(exist_ok=True, parents=True)
    source, schema = directory / "sample.sas", directory / "schema.csv"
    source.write_text(SOURCE)
    schema.write_text(SCHEMA)
    compiler = Path(__file__).resolve().parents[2] / "cli/sas2pyspark"
    for mode in ("strict", "idiomatic"):
        subprocess.run(["lua", compiler, "-i", source, "-s", schema, "-t", "pyspark",
                        "--spark-profile", "generic", "--spark-fidelity", mode,
                        "-o", directory / f"{mode}.py"], check=True)


def matches(expected, actual, unit=None):
    if expected is None or actual is None:
        other = expected if actual is None else actual
        return other is None or (isinstance(other, float) and not math.isfinite(other))
    if expected == actual:
        return True
    if unit is None or not math.isfinite(expected) or not math.isfinite(actual):
        return False
    return abs(Decimal(str(expected)) - Decimal(str(actual))) <= Decimal(str(unit)) / 2


def compare(reference, candidate, units):
    schema, rows = reference
    if candidate[0] != schema or len(rows) != len(candidate[1]):
        raise AssertionError((schema, candidate[0], len(rows), len(candidate[1])))
    # Each fixture id identifies one logical record, including identical copies.
    for left, right in zip(rows, candidate[1]):
        for (name, _), a, b in zip(schema, left, right):
            if not matches(a, b, units.get(name)):
                raise AssertionError(f"id {left.id}, {name}: expected {a}, got {b}")


def verify(jobs, warehouse, candidate):
    from pyspark.sql import SparkSession
    from sas_runtime import functions as sas

    assert matches(1.0, 1.005, .01) and not matches(1.0, 1.006, .01)
    assert matches(None, float("nan")) and not matches(None, 0.)
    spark = (SparkSession.builder.master("local[2]").appName("PySpark fidelity")
             .config("spark.sql.catalogImplementation", "in-memory")
             .config("spark.sql.warehouse.dir", warehouse.as_uri())
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", 2).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    def execute(job, data):
        db = "test_" + uuid4().hex
        spark.sql(f"CREATE DATABASE {db}")
        spark.catalog.setCurrentDatabase(db)
        spark.createDataFrame(data, "id double, amount double, divisor double").createOrReplaceTempView("orders")
        runpy.run_path(str(job))["run"](spark)
        table = spark.table("report")
        return table.dtypes, table.orderBy("id").collect()

    try:
        for data in (SEED, EDGES, []):
            expected = execute(jobs / "strict.py", data)
            compare(expected, execute(jobs / "idiomatic.py", data), {"money": .01})
            if candidate:
                compare(expected, execute(candidate, data), {"money": .01})
        for unit in (.03, 0., -1.):
            assert spark.range(1).select(
                sas.round_native(1.01, unit).eqNullSafe(sas.round(1.01, unit))
            ).first()[0]
        print("Passed seed, edge, empty and parameter comparisons")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--generate", type=Path)
    group.add_argument("--jobs", type=Path)
    parser.add_argument("--candidate", type=Path)
    args = parser.parse_args()
    if args.generate:
        generate(args.generate)
    else:
        with TemporaryDirectory() as tmp:
            jobs = args.jobs or Path(tmp) / "jobs"
            if not args.jobs:
                generate(jobs)
            verify(jobs, Path(tmp) / "warehouse", args.candidate)
