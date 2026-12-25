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

"""Check weekday arithmetic in standalone Spark jobs across every day of the week."""
import argparse
from datetime import date, timedelta
from pathlib import Path
from runpy import run_path
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
EPOCH = date(1960, 1, 1)
# Standard, Friday/Saturday weekend, split weekend, exact week multiple,
# and only Saturday worked. The last case also has a negative SAS anchor.
INTERVALS = ("weekday", "weekday67w", "weekday24w3.2", "weekday5.2", "weekday123456w")
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,id,numeric,8,1
WORK,SRC,a,date,8,2
WORK,SRC,b,date,8,3
WORK,SRC,inc,numeric,8,4
WORK,SRC,align,character,8,5
WORK,SRC,method,character,8,6
"""


def generate(folder):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    source, schema = folder / "weekdays.sas", folder / "weekdays.csv"
    schema.write_text(SCHEMA)
    for mode in ("sas", "native"):
        steps = []
        for i, unit in enumerate(INTERVALS):
            # The numeric mode's static options are the reference for both
            # static and per-observation options in the native plan.
            steps.append(f"""data w{i}; set src;
                shifted=intnx('{unit}',a,inc,'same');
                firstday=intnx('{unit}',a,inc,'beginning');
                lastday=intnx('{unit}',a,inc,'end');
                crossed=intck('{unit}',a,b);
                elapsed=intck('{unit}',a,b,'continuous');""")
            if mode == "native" and unit == "weekday24w3.2":
                steps.append(f"""chosen=intnx('{unit}',a,inc,align);
                    counted=intck('{unit}',a,b,method);""")
            steps.append("run;")
        source.write_text("\n".join(steps))
        job = folder / f"weekdays_{mode}.py"
        subprocess.run(["lua", "cli/sas2pyspark", "-i", source.resolve(), "-s", schema.resolve(),
                        "-o", job.resolve(), "-t", "pyspark", "--spark-temporal-mode", mode,
                        "--spark-lazy-work", "--spark-native-inputs", "--standalone",
                        "--fail-on-incomplete"], cwd=ROOT, check=True)
        code = job.read_text()
        compile(code, str(job), "exec")
        assert "sas_runtime" not in code and "addPyFile" not in code
        if mode == "native":
            assert "SAS.weekday_periods(" in code and "def _indexed_periods(" not in code


def verify(spark, root):
    spark = spark.newSession()
    spark.conf.set("spark.sql.ansi.enabled", "true")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    rows = []
    for start in (date(1959, 12, 20), date(2024, 2, 25)):
        for day in range(7):
            for shift in range(-11, 12):
                a = start + timedelta(days=day)
                b = a + timedelta(days=shift)
                rows.append((a, b, float(shift)))
    rows.extend([(None, EPOCH, 1.), (EPOCH, None, -1.), (EPOCH, EPOCH, None),
                 (EPOCH, EPOCH, 0.5)])
    options = {"S": "shifted", "B": "firstday", "E": "lastday"}
    methods = {"D": "crossed", "C": "elapsed"}
    rows = [(float(i), a, b, n, tuple(options)[i % 3], tuple(methods)[i % 2])
            for i, (a, b, n) in enumerate(rows)]

    def days(v):
        return float((v - EPOCH).days) if isinstance(v, date) else v

    frames = {}
    fields = "id double, a date, b date, inc double, align string, method string"
    for mode in ("sas", "native"):
        source = (spark.createDataFrame([tuple(map(days, row)) for row in rows], fields.replace("date", "double"))
                  if mode == "sas" else spark.createDataFrame(rows, fields))
        run = run_path(str(Path(root) / f"weekdays_{mode}.py"))["run"]
        frames[mode] = run(spark, inputs={"src": source})[0]
    for i, unit in enumerate(INTERVALS):
        native = frames["native"][f"w{i}"]
        assert all(kind == "date" for name, kind in native.dtypes if name in options.values())
        reference = {r.id: r for r in frames["sas"][f"w{i}"].collect()}
        actual = {r.id: r for r in native.collect()}
        assert len(reference) == len(actual) == len(rows)
        for key, got in actual.items():
            want = reference[key]
            for col in (*options.values(), *methods.values()):
                assert days(got[col]) == want[col], (unit, col, got, want)
            if "chosen" in got:
                assert days(got.chosen) == want[options[got.align]], (unit, got, want)
                assert got.counted == want[methods[got.method]], (unit, got, want)
        print("PASS", unit, len(actual), "rows", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--generate", type=Path)
    options.add_argument("--jobs", type=Path)
    args = parser.parse_args()
    if args.generate:
        generate(args.generate)
    else:
        from pyspark.sql import SparkSession

        with TemporaryDirectory() as tmp:
            jobs = args.jobs or Path(tmp)
            if not args.jobs:
                generate(jobs)
            session = SparkSession.builder.master("local[2]").appName("Weekday intervals").getOrCreate()
            try:
                verify(session, jobs)
            finally:
                session.stop()
