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

"""Exercise native calendar slots in standalone lookup, anti and sequential MERGE."""
import argparse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,A,keyday,numeric,8,1
WORK,A,seq,numeric,8,2
WORK,A,a_day,date,8,3
WORK,A,a_stamp,datetime,8,4
WORK,A,recorded,datetime,8,5
WORK,B,keyday,date,8,1
WORK,B,seq,numeric,8,2
WORK,B,b_day,date,8,3
WORK,B,b_stamp,datetime,8,4
WORK,B,recorded,datetime,8,5
WORK,U,keyday,date,8,1
WORK,U,expiry,date,8,2
WORK,U,closes,datetime,8,3
"""
ORDER = """dataset,sequence,sorted_by,unique_by
work.a,seq,keyday,
work.b,seq,keyday,
work.u,,keyday,keyday
"""
SOURCE = """data combined;
    merge a(keep=keyday a_day a_stamp) u;
    by keyday;
    due=intnx('month',a_day,1,'same');
    days=intck('day',a_day,expiry);
    closed=datepart(closes);
run;
data kept;
    merge a(in=x keep=keyday a_day a_stamp) u;
    by keyday;
    if x;
run;
data unmatched;
    merge a(in=x keep=keyday a_day a_stamp) u(in=y);
    by keyday;
    if not x and y;
    copied=a_stamp;
run;
data zipped;
    merge a(drop=seq) b(drop=seq);
    by keyday;
    reported=datepart(recorded);
    gap=b_day-a_day;
run;
data carried;
    merge a(keep=keyday seq a_day) b(keep=keyday b_day b_stamp);
    by keyday;
    a_day=a_day + 1;
    b_day=b_day + 1;
    b_stamp=b_stamp + 0.25;
run;
"""


def generate(folder):
    folder = Path(folder).resolve()
    folder.mkdir(parents=True, exist_ok=True)
    source, schema, order = [folder / ("native_merge" + suffix) for suffix in (".sas", ".csv", "_order.csv")]
    source.write_text(SOURCE)
    schema.write_text(SCHEMA)
    order.write_text(ORDER)
    for variant in ("native", "explicit", "ntz"):
        job = folder / f"native_merge_{variant}.py"
        ntz = variant == "ntz"
        flags = ["--no-spark-native-inputs" if variant == "explicit" else "--spark-native-inputs"]
        if ntz:
            flags += ["--spark-timestamp-mode", "ntz"]
        subprocess.run(["lua", ROOT / "cli/sas2pyspark", "-i", source, "-s", schema, "-o", job,
                        "-t", "pyspark", "--spark-temporal-mode", "native", "--observation-order", order,
                        "--spark-lazy-work", *flags, "--standalone", "--fail-on-incomplete"], cwd=ROOT, check=True)
        code = job.read_text()
        compile(code, str(job), "exec")
        for token in ("sas_runtime", "addPyFile", "numeric=True", "SAS.sas_days(", "SAS.sas_seconds(",
                      "_sas_date_inputs", "spark.sql(", "SAS.intnx(", "SAS.intck("):
            assert token not in code, token
        stamp_type = "timestamp_ntz" if ntz else "timestamp"
        shift = "shift_datetime_ntz" if ntz else "shift_datetime"
        for token in ('"left_anti"', f'F.lit(None).cast("{stamp_type}")', "F.add_months(", "F.datediff(",
                      "SAS.with_calendar_state(", "shift=SAS.shift_date,", f"shift=SAS.{shift},",
                      'F.last(F.col("read_b_b_stamp"), ignorenulls=True)'):
            assert token in code, token


def verify(spark, folder):
    spark = spark.newSession()
    d, e, f = date(2024, 1, 31), date(2024, 2, 29), date(2024, 3, 31)
    for variant in ("native", "explicit", "ntz"):
        ntz = variant == "ntz"
        stamp_type = "timestamp_ntz" if ntz else "timestamp"
        spark.conf.set("spark.sql.session.timeZone", "America/New_York" if ntz else "UTC")
        t = (datetime(2024, 3, 10, 2, 30, 0, 123456) if ntz else
             datetime(1959, 12, 31, 23, 59, 59, 123456, tzinfo=timezone.utc))
        later = t + timedelta(days=1)
        # Only LTZ timestamps are collected as driver-local naive datetimes.
        pre, post = (t, later) if ntz else [datetime.fromtimestamp(x.timestamp()) for x in (t, later)]
        a = spark.createDataFrame([
            (d, 3., f, t, t), (d, 1., d, later, t), (d, 2., e, t, t),
            (e, 4., e, later, later), (None, 5., d, later, later)
        ], f"keyday date, seq double, a_day date, a_stamp {stamp_type}, recorded {stamp_type}")
        b = spark.createDataFrame([
            (d, 2., None, t, None), (d, 1., e, later, later),
            (e, 3., e, t, t), (e, 4., f, later, later), (f, 5., f, later, later), (None, 6., f, t, t)
        ], f"keyday date, seq double, b_day date, b_stamp {stamp_type}, recorded {stamp_type}")
        u = spark.createDataFrame([(d, e, t), (f, f, later), (None, f, later)],
                                  f"keyday date, expiry date, closes {stamp_type}")
        run = runpy.run_path(str(Path(folder) / f"native_merge_{variant}.py"))["run"]
        for ansi in (("true",) if ntz else ("true", "false")):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            frames, queries = run(spark, inputs=dict(a=a, b=b, u=u))
            assert not queries and set(frames) == {"combined", "kept", "unmatched", "zipped", "carried"}
            for frame in frames.values():
                for name, dtype in frame.dtypes:
                    expected = (stamp_type if name in ("a_stamp", "b_stamp", "recorded", "closes", "copied")
                                else "double" if name in ("days", "gap", "seq") else "date")
                    assert dtype == expected, (name, dtype, expected)
            rows = frames["combined"].orderBy("keyday", "a_day").collect()
            assert len(rows) == 6
            assert [(r.keyday, r.a_day, r.expiry, r.closed) for r in rows] == [
                (None, d, f, later.date()), (d, d, e, t.date()), (d, e, e, t.date()),
                (d, f, e, t.date()), (e, e, None, None), (f, None, f, later.date())
            ]
            assert rows[1].due == e and rows[1].days == 29.
            assert frames["kept"].orderBy("keyday", "a_day").collect() == [row[:5] for row in rows[:-1]]
            assert frames["unmatched"].collect() == [(f, None, None, f, post, None)]
            # A read of a null shared value must replace the prior value.
            # When an input is exhausted, retain its last read, even if null.
            actual = frames["zipped"].orderBy("keyday", "a_day", "b_day").select(
                "keyday", "a_day", "b_day", "a_stamp", "b_stamp", "recorded", "reported", "gap").collect()
            assert actual == [
                (None, d, f, post, pre, pre, t.date(), 60.),
                (d, d, e, post, post, post, later.date(), 29.),
                (d, e, None, pre, pre, None, None, None),
                (d, f, None, pre, pre, pre, t.date(), None),
                (e, e, e, post, pre, pre, t.date(), 0.),
                (e, e, f, post, post, post, later.date(), 31.),
                (f, None, f, None, post, post, later.date(), None)
            ], actual
            # Restart each running offset on a fresh read of that field.
            # A shorter source's values keep advancing within the group.
            day, tick = timedelta(days=1), timedelta(seconds=0.25)
            updated = frames["carried"].orderBy("keyday", "seq", "b_day").select(
                "keyday", "a_day", "b_day", "b_stamp").collect()
            assert updated == [
                (None, d + day, f + day, pre + tick),
                (d, d + day, e + day, post + tick),
                (d, e + day, None, pre + tick),
                (d, f + day, None, pre + 2 * tick),
                (e, e + day, e + day, pre + tick),
                (e, e + 2 * day, f + day, post + tick),
                (f, None, f + day, post + tick)
            ], updated
            print("PASS standalone native MERGE", variant, "ANSI", ansi)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    paths = parser.add_mutually_exclusive_group()
    paths.add_argument("--generate", type=Path)
    paths.add_argument("--jobs", type=Path)
    args = parser.parse_args()
    if args.generate:
        generate(args.generate)
    else:
        from pyspark.sql import SparkSession

        with TemporaryDirectory() as scratch:
            root = args.jobs or Path(scratch)
            if not args.jobs:
                generate(root)
            session = (SparkSession.builder.master("local[2]").appName("Standalone native MERGE")
                       .config("spark.sql.shuffle.partitions", 2).getOrCreate())
            try:
                verify(session, root)
            finally:
                session.stop()
