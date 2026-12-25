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


"""Benchmark generated INTNX/INTCK Spark plans through the permanent-output projection.

Run locally with Spark 3.5, or use --generate DIR on the compiler host and --jobs DIR
on the Spark host. Timings include the Parquet scan and checksum, excluding Delta I/O.
"""
import argparse
from datetime import date
from pathlib import Path
from runpy import run_path
from statistics import median
from subprocess import check_output
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

ROWS, WARMUPS, RUNS = 4_000_000, 3, 8
CASES = ("date", "date_where", "timestamp")
CUTOFF = date(2020, 1, 1)
SAS_OFFSET_US = 315_619_200_000_000
SOURCE = """data computed;
set src;
{where}format shifted {fmt};
shifted=intnx('{interval}',began,1,'same');
n=intck('{interval}',began,ended);
run;
data results.cycle; set computed; run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,id,numeric,8,1
WORK,SRC,began,{kind},8,2
WORK,SRC,ended,{kind},8,3
"""


def generate(directory):
    directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as tmp:
        sas, csv = Path(tmp) / "cycle.sas", Path(tmp) / "schema.csv"
        for case in CASES:
            dt = case == "timestamp"
            sas.write_text(SOURCE.format(where="where began >= '01JAN2020'd;\n" if case == "date_where" else "",
                                         fmt="datetime20." if dt else "date9.",
                                         interval="dtmonth" if dt else "month"))
            csv.write_text(SCHEMA.format(kind="datetime" if dt else "date"))
            for mode in ("default", "native"):
                args = ["--spark-temporal-mode", "native"] if mode == "native" else []
                code = check_output([
                    "lua", "cli/sas2pyspark", "-i", sas, "-s", csv, "-t", "pyspark",
                    "--spark-code-style", "clean", "--spark-profile", "minio-delta",
                    "--spark-fidelity", "idiomatic", "--spark-lazy-work", "--spark-native-inputs",
                    "--spark-schema", "analytics", "--standalone", "--fail-on-incomplete", *args, "-o", "-",
                ], text=True, cwd=Path(__file__).resolve().parents[2])
                path = directory / f"temporal_{case}_{mode}.py"
                compile(code, str(path), "exec")
                assert "sas_runtime" not in code and "addPyFile" not in code, path
                path.write_text(code)


def generated(spark, directory, case, mode, source):
    from pyspark.sql import functions as F

    job = run_path(str(directory / f"temporal_{case}_{mode}.py"))
    adapted = case == "timestamp" and mode == "default"
    # Default DTMONTH expects SAS seconds. Include both UTC adapters in the timed plan.
    if adapted:
        source = source.withColumns({c: (F.unix_micros(c) + SAS_OFFSET_US) / 1_000_000.
                                     for c in ("began", "ended")})
    with patch.object(type(job["JobIO"](spark)._delta), "write", autospec=True) as write:
        job["run"](spark, inputs={"src": source})
        write.assert_called_once()
        _, frame, target = write.call_args.args
        assert target == "analytics.cycle", target
    if adapted:
        numeric = [c for c, dtype in frame.dtypes if c in ("began", "ended", "shifted") and dtype == "double"]
        frame = frame.withColumns({
            c: F.timestamp_micros(F.rint(F.col(c) * 1_000_000).cast("long") - SAS_OFFSET_US)
            for c in numeric
        })
    dtype = "timestamp" if case == "timestamp" else "date"
    assert dict(frame.dtypes) == dict(id="double", began=dtype, ended=dtype, shifted=dtype, n="double"), frame.dtypes
    plan = frame._jdf.queryExecution().executedPlan().toString()
    assert not any(token in plan for token in ("BatchEvalPython", "ArrowEvalPython", "PythonUDF")), plan
    if case == "date_where":
        pushed = plan.partition("PushedFilters: ")[2].partition("]")[0]
        print(mode, "PushedFilters", pushed + "]", flush=True)
        if mode == "native":
            assert f"GreaterThanOrEqual(began,{CUTOFF})" in pushed, plan
    return frame.select("id", "began", "ended", "shifted", "n")


def inputs():
    """Repeatable values from the row ID, including leap days, varying spans and fractional seconds."""
    from pyspark.sql import functions as F

    i = F.col("id").cast("long")
    start = F.date_add(F.lit(date(1999, 1, 1)), F.pmod(F.hash(i), F.lit(8766)))
    end = F.date_add(start, F.pmod(F.hash(i + 1), F.lit(700)) - 15)
    us = F.pmod(F.hash(i + 2), F.lit(86400)).cast("long") * 1_000_000 + 123456
    stamps = [F.timestamp_micros(F.unix_micros(d.cast("timestamp")) + us) for d in (start, end)]
    return start, end, *stamps


def validate(frame, case, count):
    from pyspark.sql import functions as F

    # Compare every row to a direct Spark calculation, outside the measured loop.
    start, end, a, b = inputs()
    shift = F.add_months(start, 1)
    months = 12 * (F.year(end) - F.year(start)) + F.month(end) - F.month(start)
    if case == "timestamp":
        start, end = a, b
        shift = F.expr("began + INTERVAL 1 MONTH")
    same = (frame.began.eqNullSafe(start) & frame.ended.eqNullSafe(end)
            & frame.shifted.eqNullSafe(shift) & frame.n.eqNullSafe(months))
    if case == "date_where":
        same = same & (frame.began >= CUTOFF)
    result = frame.agg(F.count("*"), F.count(F.when(~same, 1))).first()
    assert tuple(result) == (count, 0), (case, count, result)


def benchmark(case, frames):
    from pyspark.sql import functions as F

    times = {name: [] for name in frames}
    expected = None
    for repeat in range(WARMUPS + RUNS):
        for name in (reversed(frames) if repeat % 2 else frames):
            # A fresh action forces every output expression on every pass.
            frame = frames[name]
            action = frame.agg(F.sum(F.hash(*frame.columns).cast("long")))
            start = perf_counter()
            digest = action.collect()[0][0]
            elapsed = (perf_counter() - start) * 1000
            if expected is None:
                expected = digest
            assert digest == expected, (case, name, digest, expected)
            if repeat >= WARMUPS:
                times[name].append(elapsed)
    baseline, native = map(median, times.values())
    first = "adapted_default" if case == "timestamp" else "default"
    print(f"{case} {first}_ms={baseline:.1f} native_ms={native:.1f} speedup={baseline/native:.2f}x "
          f"checksum={expected}", flush=True)


def verify(spark, root):
    from pyspark.sql import functions as F

    spark = spark.newSession()
    for k, value in {"ansi.enabled": "true", "adaptive.enabled": "false",
                     "session.timeZone": "UTC", "parquet.filterPushdown": "true"}.items():
        spark.conf.set("spark.sql." + k, value)
    print(f"Spark {spark.version} {spark.sparkContext.master}, UTC, ANSI on, {ROWS:,} rows, "
          f"{WARMUPS} warmups, {RUNS} measured runs per median", flush=True)
    with TemporaryDirectory() as scratch:
        path = Path(scratch, "source").as_uri()
        names = ("began", "ended", "ts1", "ts2")
        spark.range(ROWS, numPartitions=2).select(
            F.col("id").cast("double").alias("id"), *(v.alias(k) for k, v in zip(names, inputs()))
        ).write.parquet(path)
        data = spark.read.parquet(path)
        for case in CASES:
            source = (data.selectExpr("id", "ts1 as began", "ts2 as ended") if case == "timestamp"
                      else data.select("id", "began", "ended"))
            count = source.filter(F.col("began") >= CUTOFF).count() if case == "date_where" else ROWS
            assert 0 < count <= ROWS
            frames = {mode: generated(spark, root, case, mode, source) for mode in ("default", "native")}
            for frame in frames.values():
                validate(frame, case, count)
            print(case, "validated", count, "rows in both plans", flush=True)
            benchmark(case, frames)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--generate", type=Path)
    group.add_argument("--jobs", type=Path)
    args = parser.parse_args()
    if args.generate:
        generate(args.generate)
    else:
        from pyspark.sql import SparkSession
        with TemporaryDirectory() as tmp:
            folder = args.jobs or Path(tmp)
            if not args.jobs:
                generate(folder)
            session = SparkSession.builder.master("local[2]").appName("SAS temporal benchmark").getOrCreate()
            try:
                verify(session, folder)
            finally:
                session.stop()
