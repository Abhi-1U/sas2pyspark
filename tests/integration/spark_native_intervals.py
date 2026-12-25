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

"""Generate a standalone native calendar job, then check its typed Spark results."""
import argparse
from calendar import monthrange
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum,format
WORK,SRC,id,numeric,8,1,
WORK,SRC,a,numeric,8,2,date9.
WORK,SRC,b,numeric,8,3,date9.
WORK,SRC,ta,numeric,8,4,datetime22.6
WORK,SRC,tb,numeric,8,5,datetime22.6
WORK,SRC,inc,numeric,8,6,
"""

MONTHS = {"month": 1, "qtr": 3, "year": 12}
SECONDS = {"week": 604800, "day": 86400, "hour": 3600, "minute": 60, "second": 1}


def cases():
    for prefix in ("", "dt"):
        for unit in ("day", "week", "month", "qtr", "year", "hour", "minute", "second"):
            if not prefix and SECONDS.get(unit, 86400) < 86400:
                continue
            for mode in ("same", "beginning", "end", "discrete", "middle"):
                if mode != "middle" or unit in SECONDS:
                    yield prefix + unit, mode


def generate(folder):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    source, schema, job = folder / "intervals.sas", folder / "intervals.csv", folder / "intervals.py"
    lines = ["data calendar; set src;"]
    for unit, mode in cases():
        a, b = ("ta", "tb") if unit.startswith("dt") else ("a", "b")
        call = f"intck('{unit}', {a}, {b})" if mode == "discrete" else f"intnx('{unit}', {a}, inc, '{mode}')"
        lines.append(f"  {unit}_{mode} = {call};")
    source.write_text("\n".join([*lines, "run;"]))
    schema.write_text(SCHEMA)
    subprocess.run(["lua", ROOT / "cli/sas2pyspark", "-i", source, "-s", schema, "-o", job,
                    "-t", "pyspark", "--spark-temporal-mode", "native", "--spark-native-inputs",
                    "--spark-fidelity", "idiomatic", "--spark-lazy-work", "--standalone",
                    "--fail-on-incomplete"], cwd=ROOT, check=True)
    text = job.read_text()
    assert all(token in text for token in ("F.add_months(", "F.make_interval(", "F.datediff("))
    assert all(token not in text for token in ("sas_runtime", "SAS.intnx(", "SAS.intck("))
    literals = folder / "literals.py"
    subprocess.run(["lua", ROOT / "cli/sas2pyspark", "-i", Path(__file__).with_name("spark_temporal.sas"),
                    "-o", literals, "-t", "pyspark", "--spark-temporal-mode", "native",
                    "--spark-lazy-work", "--standalone", "--fail-on-incomplete"], cwd=ROOT, check=True)
    assert "sas_runtime" not in literals.read_text()


def expected(unit, mode, start, stop, inc):
    timestamp = unit.startswith("dt")
    unit = unit.removeprefix("dt")
    if start is None or (mode == "discrete" and stop is None):
        return None
    if mode != "discrete" and (inc is None or not inc.is_integer() or abs(inc) > 1e9):
        return None
    # Sunday origin also aligns day, hour, minute and second boundaries.
    origin = datetime(1970, 1, 4, tzinfo=timezone.utc)
    tick = timedelta(seconds=1 if timestamp else 86400)
    width = MONTHS.get(unit)

    def index(value):
        if width:
            return (value.year * 12 + value.month - 1) // width
        return (value - origin) // timedelta(seconds=SECONDS[unit])

    if mode == "discrete":
        return float(index(stop) - index(start))
    shift = int(inc) + (mode == "end")
    if width:
        if mode != "same":
            start = start.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        month = start.year * 12 + start.month - 1 if mode == "same" else index(start) * width
        y, m = divmod(month + width * shift, 12)
        result = start.replace(year=y, month=m + 1, day=min(start.day, monthrange(y, m + 1)[1]))
    else:
        span = timedelta(seconds=SECONDS[unit])
        result = start + shift * span if mode == "same" else origin + (index(start) + shift) * span
        if mode == "middle":
            result += ((span // tick - 1) // 2) * tick
    if mode == "end":
        result -= tick
    # PySpark collects timestamps as driver-local naive datetime values.
    return datetime.fromtimestamp(result.timestamp()) if timestamp else result.date()


def verify(spark, folder):
    spark = spark.newSession()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    run = runpy.run_path(str(Path(folder) / "intervals.py"))["run"]
    x = datetime(2024, 1, 31, 23, 59, 58, 500000, tzinfo=timezone.utc)
    y = datetime(2024, 2, 29, 12, 15, 8, 300000, tzinfo=timezone.utc)
    s = datetime(1959, 12, 26, 23, 59, 59, 500000, tzinfo=timezone.utc)
    t = datetime(1959, 12, 27, tzinfo=timezone.utc)
    edge = datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc)
    rows = [(edge, x, 1.), (x, y, 1.), (y, x, 1.), (x, s, -1.), (s, t, 0.), (t, s, -2.), (None, x, 1.),
            (x, None, 1.), (x, y, None), (x, y, 1.5), (x, y, 1.e25)]
    src = spark.createDataFrame(
        [(float(i), a and a.date(), b and b.date(), a, b, inc) for i, (a, b, inc) in enumerate(rows)],
        "id double, a date, b date, ta timestamp, tb timestamp, inc double")
    for ansi in ("true", "false"):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        work, _ = run(spark, inputs={"src": src})
        actual = work["calendar"].orderBy("id").collect()
        assert len(actual) == len(rows)
        for row, values in zip(actual, rows):
            for unit, mode in cases():
                got = row[f"{unit}_{mode}"]
                want = expected(unit, mode, *values)
                assert got == want, (ansi, unit, mode, values, got, want)
        print(f"PASS {len(list(cases()))} calendar expressions on {len(rows)} rows, ANSI {ansi}")

    for fmt in ("numeric", "strings", "ntz"):
        fields = {
            "numeric": ["-1", "0", "-0.875", "0.5"],
            "strings": ["'31DEC1959'", "'19600101'", "'1959-12-31 23:59:59.125'", "'1960-01-01 00:00:00.5'"],
            "ntz": ["DATE '1959-12-31'", "DATE '1960-01-01'", "TIMESTAMP_NTZ '1959-12-31 23:59:59.125'",
                    "TIMESTAMP_NTZ '1960-01-01 00:00:00.5'"],
        }[fmt]
        source = spark.range(1).selectExpr("id", *(f"{v} as {k}" for v, k in zip(fields, ("a", "b", "ta", "tb"))),
                                            "1D as inc")
        result = run(spark, inputs={"src": source})[0]["calendar"]
        assert dict(result.dtypes)["ta"] == "timestamp"
        got = result.selectExpr("day_discrete", "dtsecond_discrete", "cast(dtmonth_same as string)").first()
        assert got == (1., 1., "1960-01-31 23:59:59.125"), (fmt, got)

    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    for day in ("2024-03-10", "2024-11-03"):
        src = spark.sql(f"""select 1D as id, date '{day}' as a, date '{day}' as b,
                            timestamp '{day} 00:30:00' as ta, timestamp '{day} 04:30:00' as tb, 4D as inc""")
        result = run(spark, inputs={"src": src})[0]["calendar"]
        got = result.selectExpr("dthour_discrete", "cast(dthour_same as string)", "cast(dtday_middle as string)",
                                "cast(dtmonth_same as string)", "dtmonth_discrete").first()
        assert tuple(got) == (4., f"{day} 04:30:00", str(datetime.fromisoformat(day) + timedelta(days=4, seconds=43199)),
                              "2024-07-10 00:30:00" if day.endswith("10") else "2025-03-03 00:30:00", 0.), got
    print("PASS numeric, strings, TIMESTAMP_NTZ, and both New York clock changes")

    literals = runpy.run_path(str(Path(folder) / "literals.py"))["run"]
    for zone in ("UTC", "Asia/Kolkata"):
        spark.conf.set("spark.sql.session.timeZone", zone)
        frame = literals(spark)[0]["temporal_results"]
        assert dict(frame.dtypes)["before"] == "timestamp"
        assert dict(frame.dtypes)["now_stamp"] == "timestamp"
        assert dict(frame.dtypes)["today_date"] == "date"
        row = frame.selectExpr("*", "cast(before as string) as prior", "cast(rolled as string) as shifted").first()
        assert (row.prior, row.shifted) == ("1959-12-31 23:59:59.75", "1959-12-31 23:00:00.5")
        assert row.clock_time == 45296.125 and row.fraction == 86399.75
        assert (row.day_before, row.epoch_date, row.due) == (date(1959, 12, 31), date(1960, 1, 1), date(1960, 1, 4))
        assert row.invalid is None and row.dynamic_missing is None
        assert row.leap == row.month_same == row.dynamic_next == date(2024, 2, 29)
        assert row.month_discrete == 1 and row.month_continuous == row.reverse_continuous == row.dynamic_count == 0
        print("PASS standalone temporal literals, date arithmetic and continuous intervals", zone)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--generate")
    group.add_argument("--jobs")
    options = parser.parse_args()
    if options.generate:
        generate(options.generate)
    else:
        from pyspark.sql import SparkSession

        with TemporaryDirectory() as temp:
            if not options.jobs:
                generate(temp)
            session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                       .config("spark.sql.session.timeZone", "UTC")
                       .config("spark.sql.warehouse.dir", temp).getOrCreate())
            try:
                verify(session, options.jobs or temp)
            finally:
                session.stop()
