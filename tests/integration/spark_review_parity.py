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

"""Compile three profiles and execute generic jobs on an isolated local Spark catalog.

Run from the repository root with PYTHONPATH=. and both Lua and PySpark installed.
All mismatches are reported before returning nonzero. See docs/review-follow-up.md.
"""
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from spark_review_edges import MODES, ROWS, SCHEMA

# Compare in ID order, preserving padding. Numeric results use SAS days or seconds.
PROGRAMS = {
    "leapday": ("y=input('29FEB2000',date9.); z=input('29FEB1900',date9.);", [(14669, None)] * 3),
    "pre_epoch": ("y=datepart(-0.125); z=timepart(-0.125);", [(-1, 86399.875)] * 3),
    "signs": ("y=mod(x,2); z=abs(x);", [(None, None), (0, 2), (1, 3)]),
    "nullbranch": ("y=ifn(x,1,0,9); z=coalesce(x,7);", [(9, 7), (1, -2), (1, 3)]),
    "nestedcase": ("proc sql; create table nestedcase as select id, case when x is missing "
                   "then 9 else case when x<0 then 1 else 2 end end as y from seed; quit;",
                   [(9,), (1,), (2,)]),
    "money": ("y=input('($1,234.50)',dollar12.); z=input('28.5%',percent8.);",
              [(-1234.5, .285)] * 3),
    "bytelength": ("y=lengthn(s); z=lengthc(s);", [(0, 8), (4, 8), (3, 8)]),
    "chars": ("y=index(s,'x'); z=kindex(s,'x');", [(0, 0), (0, 0), (3, 2)]),
    "emptywords": ("y=countw('a,,b,',',','m'); z=countw('a,,b,',',');", [(4, 2)] * 3),
    "charwidth": ("y=put('é',$char1.); z=input('é',$char2.);", [(" ", "é")] * 3),
    "validregex": ("y=prxmatch('/[A-Z]+/i',s);", [(0,), (1,), (3,)]),
    "nullregex": ("y=prxmatch('/[/',s);", [(None,)] * 3),
    "overflowread": ("y=input('1E999',best32.); z=inputn('1E999','best32.');", [(None, None)] * 3),
}


def generate(root, failures):
    schema = root / "seed.csv"
    schema.write_text(SCHEMA)
    jobs = {}
    for name, (program, _) in PROGRAMS.items():
        source = root / (name + ".sas")
        source.write_text(program if program.startswith("proc ") else f"data {name}; set seed; {program} run;")
        for profile in ("generic", "minio-hive", "minio-delta"):
            for mode in MODES:
                tag = f"{profile}/{mode}/{name}"
                try:
                    result = subprocess.run(
                        ["lua", "cli/sas2pyspark", "-i", source, "-s", schema, "-t", "pyspark",
                         "--spark-profile", profile, "--spark-fidelity", mode, "-o", "-"],
                        capture_output=True, timeout=15, check=True)
                    code = compile(result.stdout, tag, "exec")
                    if profile == "generic":
                        jobs[mode, name] = code
                except subprocess.CalledProcessError as exc:
                    failures.append((tag, exc.stderr.decode()[:300]))
                except (SyntaxError, subprocess.TimeoutExpired) as exc:
                    failures.append((tag, str(exc)))
    print("Syntax checks", len(PROGRAMS) * 3 * len(MODES), "failures", len(failures), flush=True)
    return jobs


def verify(root, jobs, failures):
    from pyspark.sql import SparkSession, functions as F
    from sas_runtime import functions as sas
    spark = (SparkSession.builder.master("local[2]").appName("SAS parity")
             .config("spark.sql.catalogImplementation", "in-memory")
             .config("spark.sql.warehouse.dir", (root / "warehouse").as_uri())
             .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark.createDataFrame(ROWS, "id double,x double,s string").createOrReplaceTempView("seed")
        for mode in MODES:
            spark.sql(f"CREATE DATABASE parity_{mode}")
            spark.catalog.setCurrentDatabase(f"parity_{mode}")
            for name, (_, expected) in PROGRAMS.items():
                if (mode, name) not in jobs:
                    continue
                try:
                    scope = {"__name__": "generated_job"}
                    exec(jobs[mode, name], scope)
                    scope["run"](spark)
                    fields = ["y", "z"][:len(expected[0])]
                    data = spark.table(name).orderBy("id").select(*fields)
                    actual = [tuple(row) for row in data.collect()]
                    if actual != expected:
                        failures.append((mode, name, actual, expected))
                except Exception as exc:
                    failures.append((mode, name, type(exc).__name__, str(exc)[:240]))
        # Hold the value constant and change only how the format is supplied.
        formats = [("é", "$hex.", "C3A9"), ("A", "$hex6.", "41    "),
                   ("AB", "$hex4.", "4142"), ("é", "$char1.", " "),
                   ("é", "$char2.", "é"), ("a😀", "$char4.", "a   "),
                   ("😀", "$char4.", "😀"), ("é", "$hex3.", "C3A"),
                   ("", "$hex.", ""), (None, "$hex6.", None)]
        for text, fmt, expected in formats:
            pair = spark.range(1).select(sas.putc(text, fmt), sas.putc(text, F.lit(fmt))).first()
            if tuple(pair) != (expected, expected):
                failures.append(("PUTC literal vs dynamic", text, fmt, tuple(pair)))
        overflow = spark.range(1).select(sas.input("1E999", "best32."),
                                         sas.inputn("1E999", F.lit("best32."))).first()
        if tuple(overflow) != (None, None):
            failures.append(("overflow literal vs dynamic", tuple(overflow)))
        widths = spark.range(1).select(F.octet_length(sas.putc("é", "$char1.")),
                                       F.octet_length(sas.putc("é", F.lit("$char1.")))).first()
        if any(width is None or width > 1 for width in widths):
            failures.append(("$CHAR1. exceeds one byte", tuple(widths)))
        invalid = spark.range(1).select(sas.prxmatch(F.lit("/[/"), "x")).first()[0]
        if invalid is not None:
            failures.append(("invalid dynamic regex", invalid))
    finally:
        spark.stop()


if __name__ == "__main__":
    failures = []
    with TemporaryDirectory() as directory:
        root = Path(directory)
        jobs = generate(root, failures)
        verify(root, jobs, failures)
    for mismatch in failures:
        print("FAIL", mismatch)
    print("Executed", len(jobs), "jobs and 13 direct probes.", len(failures), "total failures")
    raise SystemExit(bool(failures))
