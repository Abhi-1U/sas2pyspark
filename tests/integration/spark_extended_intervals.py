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

"""Compare standalone extended calendars against the original SAS-unit plans."""
import argparse
from datetime import date, datetime, timezone
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,id,numeric,8,1
WORK,SRC,a,date,8,2
WORK,SRC,b,date,8,3
WORK,SRC,ta,datetime,8,4
WORK,SRC,tb,datetime,8,5
WORK,SRC,inc,numeric,8,6
WORK,SRC,alignment,character,10,7
WORK,SRC,method,character,10,8
"""

# Split complex projections to avoid generating a single enormous JVM method.
GROUPS = (
    ("month", "year.4", "qtr2.3", "semiyear", "dtmonth2.2"),
    ("week.2", "weekv2.3", "day3.2", "dtweek2.3", "dthour8.7"),
    ("semimonth2.2", "tenday", "dtsemimonth"),
    ("weekday", "weekday67w", "dtweekday2.2"),
    ("yearv", "yearv2.4"),
    ("r445mon", "r454qtr.2", "dtr544yr"),
)
EPOCH = date(1960, 1, 1)
START = datetime(1960, 1, 1, tzinfo=timezone.utc)


def expressions(group):
    for index, unit in enumerate(group):
        first, last = ("ta", "tb") if unit.startswith("dt") else ("a", "b")
        for alignment in ("same", "middle", "beginning", "end"):
            yield f"{alignment}{index}", f"intnx('{unit}',{first},inc,'{alignment}')"
        for method in ("discrete", "continuous"):
            yield f"{method}{index}", f"intck('{unit}',{first},{last},'{method}')"


def generate(folder):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    source, schema = folder / "extended.sas", folder / "extended.csv"
    schema.write_text(SCHEMA)
    blocks = []
    for i, group in enumerate(GROUPS):
        lines = [f"data g{i}; set src;"]
        lines.extend(f"  {name}={expr};" for name, expr in expressions(group))
        blocks.append("\n".join([*lines, "run;"]))
    options = """data options;
  set src;
  shifted=intnx('month',a,inc,alignment);
  counted=intck('month',a,b,method);
  alarm=intnx('dthour8.7',ta,inc,alignment);
  periods=intck('dtmonth2.2',ta,tb,method);
run;"""
    for mode in ("sas", "native", "ntz"):
        source.write_text("\n".join(blocks if mode == "sas" else [*blocks, options]))
        timestamp_args = ["--spark-timestamp-mode", "ntz"] if mode == "ntz" else []
        job = folder / f"extended_{mode}.py"
        subprocess.run(["lua", ROOT / "cli/sas2pyspark", "-i", source, "-s", schema, "-o", job,
                        "-t", "pyspark", "--spark-temporal-mode", "sas" if mode == "sas" else "native",
                        *timestamp_args, "--spark-native-inputs",
                        "--spark-fidelity", "idiomatic", "--spark-lazy-work", "--standalone",
                        "--fail-on-incomplete"], cwd=ROOT, check=True)
        code = job.read_text()
        compile(code, str(job), "exec")
        assert "sas_runtime" not in code and "addPyFile" not in code
        if mode != "sas":
            for token in ("SAS.intnx(", "SAS.intck(", "SAS.sas_days(", "SAS.sas_seconds(", "numeric=True"):
                assert token not in code, token
            suffix = "_ntz" if mode == "ntz" else ""
            for fn in ("intnx", "intck"):
                assert f"SAS.native_{fn}{suffix}(" in code
            if mode == "ntz":
                assert all(token not in code for token in ("F.unix_micros(", "F.unix_seconds(", "F.current_timezone("))


def as_number(value, ntz=False):
    if isinstance(value, datetime):
        if ntz:
            # Collected NTZ values are naive local fields on every Python driver.
            return (value - START.replace(tzinfo=None)).total_seconds()
        return (value.astimezone(timezone.utc) - START).total_seconds()
    if isinstance(value, date):
        return float((value - EPOCH).days)
    return value


def check_timestamps(spark, run):
    """Check the UTC and local plans independently of double-precision SAS seconds."""
    def evaluate(values):
        source = spark.sql(f"""SELECT id, cast(ta as date) as a, cast(tb as date) as b, ta, tb,
            inc, 's' as alignment, 'c' as method FROM VALUES {values} AS src(id,ta,tb,inc)""")
        return run(spark, inputs={"src": source})[0]

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    frames = evaluate("""
        (0D, timestamp '1969-12-31 23:59:59.999999', timestamp '1970-01-01 07:59:59.999998', 0D),
        (1D, timestamp '2024-01-31 23:00:00.123456', timestamp '2024-03-31 23:00:00.123455', 1D),
        (2D, timestamp '2024-03-31 23:00:00.123456', timestamp '2024-01-31 23:00:00.123456', -1D),
        (3D, timestamp '1960-01-01 00:00:00', timestamp '1960-01-01 00:00:00', 1000000000D)
    """)
    # g0[4] is DTMONTH2.2, g1[4] is DTHOUR8.7. Use session-local strings
    # so the assertions are independent of the Python driver's time zone.
    months = frames["g0"].filter("id in (1,2)").orderBy("id").selectExpr(
        "cast(same4 as string)", "continuous4").collect()
    assert months == [("2024-03-31 23:00:00.123456", 0.), ("2024-01-31 23:00:00.123456", -1.)], months
    clocks = frames["g1"].filter("id in (0,3)").orderBy("id").selectExpr(
        "cast(same4 as string)", "cast(beginning4 as string)", "cast(middle4 as string)",
        "cast(end4 as string)", "continuous4").collect()
    assert clocks == [("1969-12-31 23:59:59.999999", "1969-12-31 22:00:00", "1970-01-01 01:59:59",
                       "1970-01-01 05:59:59", 0.), (None, None, None, None, 0.)], clocks

    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    # The anniversary at 02:30 is in the spring gap. Compare on the local
    # clock for INTCK, but resolve a returned TIMESTAMP to 03:30 for INTNX.
    frames = evaluate("(1D, timestamp '2024-01-10 02:30:00', timestamp '2024-03-10 03:00:00', 1D)")
    gap = frames["g0"].selectExpr("cast(same4 as string)", "continuous4").first()
    assert gap == ("2024-03-10 03:30:00", 1.), gap
    print("PASS fractional anniversaries, pre-epoch UTC buckets, overflow and DST gap", flush=True)


def verify(spark, folder):
    spark = spark.newSession()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    runs = {mode: runpy.run_path(str(Path(folder) / f"extended_{mode}.py"))["run"]
            for mode in ("sas", "native", "ntz")}
    rows = []
    for i, (a, b, n, align, method) in enumerate([
        ("2024-01-31 13:45:22.125", "2024-02-28 07:04:22", 1., "same", "c"),
        ("2024-02-29 23:00:00", "2023-12-30 06:30:22", -1., "end", "discrete"),
        ("1959-12-26 23:59:59.500000", "1960-01-04 03:13:11", 2., "b", "cont"),
        ("1960-01-01 00:00:00", "1959-12-31 23:59:59.500000", 0., "Middle", "d"),
        ("2020-12-31 13:15:20", "2021-01-04 13:15:00", 1., "M", "CONTINUOUS"),
        ("2024-01-07 02:30:00", "2024-03-01 00:00:00", 1., "unknown", "unknown"),
        ("2024-01-06 22:30:00", "2024-01-01 00:00:00", 1.5, "S", "D"),
        ("2024-01-01 00:00:00", None, None, "b", "c"),
        (None, "2024-01-01 00:00:00", 1., "s", "c"),
        ("2024-01-10 02:30:00", "2024-03-10 03:00:00", 1., "S", "c"),
        ("2024-03-10 02:30:00", "2024-11-03 01:30:00", 0., "S", "c"),
    ]):
        ta = a and datetime.fromisoformat(a).replace(tzinfo=timezone.utc)
        tb = b and datetime.fromisoformat(b).replace(tzinfo=timezone.utc)
        rows.append((float(i), ta and ta.date(), tb and tb.date(), ta, tb, n, align, method))
    fields = "id double, a date, b date, ta timestamp, tb timestamp, inc double, alignment string, method string"
    native = spark.createDataFrame(rows, fields)
    numeric = spark.createDataFrame([tuple(map(as_number, row)) for row in rows],
                                    fields.replace("date", "double").replace("timestamp", "double"))
    # Preserve the fields even for nonexistent wall times on the spring transition.
    naive = [tuple(v.replace(tzinfo=None) if isinstance(v, datetime) else v for v in row) for row in rows]
    ntz = spark.createDataFrame(naive, fields.replace("timestamp", "timestamp_ntz"))

    def check(mode, source, zone, expected, ansi):
        spark.conf.set("spark.sql.session.timeZone", zone)
        actual = runs[mode](spark, inputs={"src": source})[0]
        dtype = "timestamp_ntz" if mode == "ntz" else "timestamp"
        by_output = {}
        for i, group in enumerate(GROUPS):
            name = f"g{i}"
            plan = actual[name]._jdf.queryExecution().executedPlan().toString()
            assert all(token not in plan for token in ("BatchEvalPython", "ArrowEvalPython", "PythonUDF"))
            types = dict(actual[name].dtypes)
            for index, unit in enumerate(group):
                for field in ("same", "beginning", "end", "middle"):
                    assert types[field + str(index)] == (dtype if unit.startswith("dt") else "date")
                for field in ("discrete", "continuous"):
                    assert types[field + str(index)] == "double"
            got = sorted(actual[name].collect(), key=lambda row: row.id)
            want = expected[name]
            assert len(got) == len(want) == len(rows)
            for row, reference in zip(got, want):
                for col, expr in expressions(group):
                    assert as_number(row[col], ntz=mode == "ntz") == reference[col], (
                        mode, ansi, row.id, expr, row[col], reference[col])
            by_output[name] = got
            print("PASS", mode, zone, ", ".join(group), "ANSI", ansi, flush=True)
        # Check actual boundaries independently of the numeric implementation.
        assert by_output["g0"][0].beginning1 == date(2024, 4, 1)
        assert by_output["g0"][0].end1 == date(2025, 3, 31)
        assert by_output["g0"][0].continuous0 == 0
        assert by_output["g1"][3].beginning2 == date(1959, 12, 30)
        assert by_output["g2"][0].beginning0 == date(2024, 2, 16)
        assert by_output["g2"][0].beginning1 == date(2024, 2, 1)
        assert by_output["g3"][5].same0 == date(2024, 1, 8)
        assert by_output["g4"][4].beginning0 == date(2021, 1, 4)
        assert by_output["g5"][4].beginning0 == date(2021, 1, 4)
        assert dict(actual["options"].dtypes)["alarm"] == dtype
        options = sorted(actual["options"].collect(), key=lambda row: row.id)
        for i, (alignment, method) in enumerate([
            ("same", "continuous"), ("end", "discrete"), ("beginning", "continuous"),
            ("middle", "discrete"), ("middle", "continuous"), (None, None),
            ("same", "discrete"), ("beginning", "continuous"), ("same", "continuous"),
            ("same", "continuous"), ("same", "continuous"),
        ]):
            row = options[i]
            assert row.shifted == (by_output["g0"][i][alignment + "0"] if alignment else None)
            assert row.counted == (by_output["g0"][i][method + "0"] if method else None)
            assert row.alarm == (by_output["g1"][i][alignment + "4"] if alignment else None)
            assert row.periods == (by_output["g0"][i][method + "4"] if method else None)
        print("PASS", mode, "dynamic alignment and counting methods, ANSI", ansi, flush=True)

    for ansi in ("false", "true"):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        frames = runs["sas"](spark, inputs={"src": numeric})[0]
        expected = {name: sorted(frame.collect(), key=lambda row: row.id) for name, frame in frames.items()}
        check("native", native, "UTC", expected, ansi)
        check("ntz", ntz, "America/New_York", expected, ansi)

    # Use timestamp literals in the session zone and compare wall-clock
    # fields as strings, independent of the Python driver's local time.
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    local = spark.sql("""SELECT id, day AS a, day AS b,
        cast(day as timestamp) + interval 30 minutes AS ta,
        cast(day as timestamp) + interval 12 hours AS tb, inc,
        'same' AS alignment, 'c' AS method
        FROM VALUES (1D, date '2024-03-10', 1D), (2D, date '2024-11-03', 1D),
                    (3D, date '1960-01-01', 40000000D), (4D, date '1960-01-01', -40000000D),
                    (5D, date '1960-01-01', 1000000000D) AS src(id,day,inc)""")
    clocks = runs["native"](spark, inputs={"src": local})[0]["g1"]
    # DTHOUR8.7 moves by eight local hours. The large displacements exceed
    # the DECIMAL(18,6) seconds field, but fit in the timestamp itself.
    rows = clocks.orderBy("id").selectExpr(
        "datediff(same4,ta)", "hour(same4)", "minute(same4)").collect()
    assert rows == [(0, 8, 30), (0, 8, 30), (13333333, 8, 30), (-13333334, 16, 30),
                    (None, None, None)], rows
    # The corresponding DTWEEK2.3 boundaries fit a DATE but overflow a TIMESTAMP.
    assert clocks.filter("id >= 3").select("beginning3", "middle3", "end3").collect() == [(None, None, None)] * 3
    print("PASS DST and large signed clock increments", flush=True)
    check_timestamps(spark, runs["native"])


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
            session = SparkSession.builder.master("local[2]").appName("Native interval tests").getOrCreate()
            try:
                verify(session, jobs)
            finally:
                session.stop()
