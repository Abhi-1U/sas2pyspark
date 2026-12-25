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


"""Check FIRST.key calendar increments and wall-clock differences in standalone jobs."""
import argparse
from pathlib import Path
from runpy import run_path
from subprocess import run
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,seq,numeric,8,1
WORK,SRC,grp,numeric,8,2
WORK,SRC,d,date,8,3
WORK,SRC,ts,datetime,8,4
WORK,SRC,inc,numeric,8,5
WORK,SRC,secs,numeric,8,6
"""
PROGRAM = """
data cursors;
  set src; by grp;
  retain day_cursor time_cursor;
  format day_cursor date9. time_cursor datetime20.;
  if first.grp then do; day_cursor=d; time_cursor=ts; end;
  day_cursor=day_cursor+inc; time_cursor=time_cursor+secs;
run;
data sums;
  set src; by grp;
  format day_cursor date9. time_cursor datetime20.;
  if first.grp then do; day_cursor=d; time_cursor=ts; end;
  day_cursor+inc; time_cursor+secs;
run;
data timeline;
  set src;
  delta=dif(ts); shift=ts+secs;
run;
"""


def generate(folder):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    source, schema, order, job = (folder / ("cursor." + ext) for ext in ("sas", "csv", "order.csv", "py"))
    source.write_text(PROGRAM)
    schema.write_text(SCHEMA)
    order.write_text("dataset,sequence,sorted_by\nwork.src,seq,grp\n")
    run(["lua", ROOT / "cli/sas2pyspark", "-i", source.resolve(), "-s", schema.resolve(), "-o", job.resolve(),
         "-t", "pyspark", "--spark-temporal-mode", "native", "--observation-order", order.resolve(),
         "--spark-native-inputs", "--spark-lazy-work", "--standalone", "--fail-on-incomplete"], cwd=ROOT, check=True)
    code = job.read_text()
    compile(code, str(job), "exec")
    assert not any(t in code for t in ("sas_runtime", "addPyFile", "numeric=True", "SAS.sas_seconds("))
    body = code.split("def run(spark", 1)[1]
    assert "reset_segment" not in body and body.count("over(by_grp_to_date)") == 4


def verify(spark, folder):
    from pyspark.sql import functions as F

    job = run_path(str(Path(folder) / "cursor.py"))
    spark = spark.newSession()
    start = "2024-03-10 01:30:00.123456"
    end = "2024-03-10 03:30:00.123456"
    half = "2024-03-10 03:29:59.623456"
    stamp = "1960-01-01 00:00:00"
    rows = [(1, 1, "2024-02-28", start, 1., 7200.),
            (2, 1, "2024-03-01", end, -2., -0.5),
            (3, 1, "2024-03-02", end, None, None),
            (4, 1, "2024-03-03", end, 2., 0.5),
            (5, 2, None, None, 1., -0.25),
            (6, 2, "2024-03-04", start, 1., 0.5),
            (7, 3, "2024-01-01", stamp, 0., 0.0000005),
            (8, 4, "2024-01-01", stamp, 0., -0.0000005),
            (9, 5, "2024-01-01", stamp, 1e12, 1e12)]
    missing = (None, None)
    prefix = [("2024-02-29", end), ("2024-02-27", half)]
    tail = [("2024-01-01", stamp + ".000001"), ("2024-01-01", "1959-12-31 23:59:59.999999"), missing]
    expected = {
        "cursors": prefix + [missing] * 4 + tail,
        "sums": prefix + [prefix[1], prefix[0], ("1960-01-02", "1959-12-31 23:59:59.75"),
                          ("1960-01-03", stamp + ".25")] + tail,
    }
    for ansi in ("true", "false"):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        for zone in ("UTC", "America/New_York"):
            spark.conf.set("spark.sql.session.timeZone", zone)
            # Reverse input to exercise the declared sequence. String conversion
            # keeps the assertions independent of the driver's local timezone.
            source = spark.createDataFrame(rows[::-1], "seq int, grp int, d string, ts string, inc double, secs double")
            source = source.selectExpr("double(seq) seq", "double(grp) grp", "date(d) d", "timestamp(ts) ts", "inc", "secs")
            frames, _ = job["run"](spark, inputs={"src": source})
            for name, values in expected.items():
                frame = frames[name]
                assert dict(frame.dtypes)["day_cursor"] == "date" and dict(frame.dtypes)["time_cursor"] == "timestamp"
                actual = frame.orderBy("seq").selectExpr("string(day_cursor)", "string(time_cursor)").collect()
                assert actual == values, (ansi, zone, name, actual)
            timeline = frames["timeline"].orderBy("seq").selectExpr("delta", "string(shift)").collect()
            assert timeline[0] == (None, end) and timeline[1] == (7200., half), timeline
            assert timeline[2][1] is None and timeline[-1][1] is None, timeline
            if zone == "UTC":
                # Force signed microsecond overflow without collecting an
                # out-of-range Python datetime on the driver.
                hi = F.timestamp_micros(F.lit(9_000_000_000_000_000_000))
                lo = F.timestamp_micros(F.lit(-9_000_000_000_000_000_000))
                sas = job["SAS"]
                check = spark.range(1).select(sas.elapsed_seconds(hi, lo),
                                              sas.shift_datetime(hi, F.lit(5e11)).isNull()).first()
                assert tuple(check) == (18e12, True), check
            print("PASS standalone calendar increments", zone, "ANSI", ansi)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--generate")
    group.add_argument("--jobs")
    args = parser.parse_args()
    if args.generate:
        generate(args.generate)
    else:
        from pyspark.sql import SparkSession
        with TemporaryDirectory() as tmp:
            if not args.jobs:
                generate(tmp)
            session = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 2).getOrCreate()
            try:
                verify(session, args.jobs or tmp)
            finally:
                session.stop()
