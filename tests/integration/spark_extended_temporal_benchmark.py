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

"""Compare standalone --spark-temporal-mode sas and native on identical typed Parquet.

Use --generate DIR on a compiler host and --jobs DIR on a Spark host, or run
without arguments on a machine with both Lua and PySpark 3.5.
Add --include-ntz on both hosts for 12 rounds across all three timestamp modes.
Use --ntz-parquet to keep NTZ on both sides of the measured transformation.
"""
import argparse
from datetime import date
from itertools import permutations
import json
from pathlib import Path
from runpy import run_path
from statistics import median
from subprocess import run
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import NamedTuple

MODES = ("sas", "native")
NTZ_MODES = (*MODES, "ntz")
FLAGS = """--target pyspark --output-format python
--spark-code-style clean
--spark-profile minio-delta
--spark-fidelity idiomatic
--spark-rounding idiomatic
--spark-native-inputs
--retain-macros
--spark-lazy-work
--spark-row-number unique --collapse-special-missing --standalone
--fail-on-incomplete --allow-incomplete mpmath,openpyxl
--spark-schema analytics""".split()
EPOCH = date(1960, 1, 1)
OFFSET_US = 315_619_200_000_000
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,seq,numeric,8,1
WORK,SRC,grp,numeric,8,2
WORK,SRC,d,date,8,3
WORK,SRC,e,date,8,4
WORK,SRC,ts,datetime,8,5
WORK,SRC,te,datetime,8,6
WORK,SRC,inc,numeric,8,7
WORK,SRC,alignment,character,10,8
WORK,SRC,method,character,10,9
WORK,A,keyday,date,8,1
WORK,A,seq,numeric,8,2
WORK,A,a_day,date,8,3
WORK,A,recorded,datetime,8,4
WORK,B,keyday,date,8,1
WORK,B,seq,numeric,8,2
WORK,B,b_day,date,8,3
WORK,B,recorded,datetime,8,4
WORK,U,keyday,date,8,1
WORK,U,expiry,date,8,2
WORK,U,closes,datetime,8,3
"""
ORDER = """dataset,sequence,sorted_by,unique_by
work.src,seq,grp,
work.a,seq,keyday,
work.b,seq,keyday,
work.u,,keyday,keyday
"""


class Case(NamedTuple):
    rows: int
    program: str
    dates: str = ""
    timestamps: str = ""
    copies: int = 1


def step(rows, statements, dates="", timestamps="", numbers="", copies=1):
    keep = " ".join(f"seq {dates} {timestamps} {numbers}".split())
    return Case(rows, f"data result(keep={keep}); set src;\n{statements}\nrun;",
                dates, timestamps, copies)


CASES = {
    "shifted": step(1_000_000, """
        mid=intnx('qtr2.3',d,inc,'middle');
        renewal=intnx('dtmonth2.2',ts,inc,'same');
        cutoff=intnx('dthour8.7',ts,inc,'end');""", "mid", "renewal cutoff"),
    "continuous": step(1_000_000, """
        months=intck('month',d,e,'continuous');
        periods=intck('dtmonth2.2',ts,te,'continuous');""", numbers="months periods"),
    "submonth": step(500_000, """
        next_day=intnx('semimonth2.2',d,inc,'same');
        spans=intck('tenday',d,e,'continuous');""", "next_day", numbers="spans"),
    "weekday": step(500_000, """
        next_day=intnx('weekday67w',d,inc,'same');
        days=intck('weekday',d,e,'continuous');""", "next_day", numbers="days"),
    "iso_retail": step(500_000, """
        anchor=intnx('yearv2.4',d,inc,'beginning');
        periods=intck('r445mon',d,e,'discrete');""", "anchor", numbers="periods"),
    "per_row": step(50_000, """
        shifted=intnx('month',d,inc,alignment);
        months=intck('month',d,e,method);""", "shifted", numbers="months"),
    "lookup": Case(400_000, """
        data result; merge a(in=x) u; by keyday; if x;
          due=intnx('month',a_day,1,'same');
          days=intck('day',a_day,expiry);
          closed=datepart(closes);
        run;""", "keyday a_day expiry due closed", "recorded closes"),
    "sequential": Case(120_000, """
        data result; merge a b(drop=seq); by keyday;
          reported=datepart(recorded); gap=b_day-a_day;
        run;""", "keyday a_day b_day reported", "recorded"),
    "grouped": step(200_000, """
        by grp;
        retain first_day peak earliest;
        format first_day peak date9. earliest datetime20.;
        if first.grp then do; first_day=d; peak=.; earliest=.; end;
        peak=max(peak,d); earliest=min(earliest,ts);
        prev_day=lag(d); if first.grp then prev_day=.;
        prev_ts=lag(ts); if first.grp then prev_ts=.;
        gap=dif(d); elapsed=dif(ts);""", "first_day peak prev_day", "earliest prev_ts", "gap elapsed"),
    "cursors": step(200_000, """
        by grp;
        retain day_cursor time_cursor;
        format day_cursor date9. time_cursor datetime20.;
        if first.grp then do; day_cursor=d; time_cursor=ts; end;
        day_cursor=day_cursor+1; time_cursor=time_cursor+0.5;""", "day_cursor", "time_cursor"),
    "dependent": step(1_200, """
        retain day1 day2 stamp1 stamp2;
        format day1 day2 date9. stamp1 stamp2 datetime20.;
        day2=day1; day1=d;
        stamp2=stamp1; stamp1=ts;""", "day1 day2", "stamp1 stamp2"),
    "loop": step(100_000, """
        do i=1 to 3;
          next_day=d+i; alarm=ts+i; next_month=intnx('month',d,i,'same'); output;
        end;""", "next_day next_month", "alarm", "i", 3),
    "date_index": step(100_000, """
        do idx=d to d+2;
          yr=year(idx); output;
        end;""", "idx", numbers="yr", copies=3),
    "union_rank": Case(100_000, """
        proc sql;
          create table stacked as
            select seq, d, ts from src
            union all select seq, e, te from src;
        quit;
        proc rank data=stacked out=result;
          var d ts; ranks dr tr;
        run;""", "d", "ts", 2),
    # Isolate each expression in the two mixed million-row cases above.
    "quarter_mid": step(1_000_000, "mid=intnx('qtr2.3',d,inc,'middle');", "mid"),
    "month_same": step(1_000_000, "renewal=intnx('dtmonth2.2',ts,inc,'same');", timestamps="renewal"),
    "hour_end": step(1_000_000, "cutoff=intnx('dthour8.7',ts,inc,'end');", timestamps="cutoff"),
    "count_date": step(1_000_000, "months=intck('month',d,e,'continuous');", numbers="months"),
    "count_stamp": step(1_000_000, "periods=intck('dtmonth2.2',ts,te,'continuous');", numbers="periods"),
}


def generate(folder, cases=CASES, include_ntz=False):
    folder.mkdir(parents=True, exist_ok=True)
    schema, order = folder / "schema.csv", folder / "order.csv"
    schema.write_text(SCHEMA)
    order.write_text(ORDER)
    for name in cases:
        case = CASES[name]
        source = folder / f"{name}.sas"
        source.write_text(case.program)
        for mode in (NTZ_MODES if include_ntz else MODES):
            job = folder / f"{name}_{mode}.py"
            options = ["--spark-temporal-mode", "sas" if mode == "sas" else "native"]
            if mode == "ntz":
                options.extend(["--spark-timestamp-mode", "ntz"])
            run(["lua", "cli/sas2pyspark", "-i", source.resolve(), "-s", schema.resolve(),
                 "--observation-order", order.resolve(), *FLAGS, *options,
                 "-o", job.resolve()], cwd=Path(__file__).resolve().parents[2], check=True)
            code = job.read_text()
            compile(code, str(job), "exec")
            assert not any(t in code for t in ("sas_runtime", "addPyFile", "mpmath", "openpyxl")), job
            if mode != "sas":
                assert not any(t in code for t in ("_sas_date_inputs(", "SAS.sas_days(", "SAS.sas_seconds(",
                                                   "SAS.intnx(", "SAS.intck(")), job


def inputs(spark, folder, name, n, ntz_parquet=False):
    """Materialize two input partitions once per case. Each key has 4 A, 2 B or 1 U rows."""
    from pyspark.sql import functions as F

    def source(table, repetitions=1):
        size = n if table == "src" else n // 4 * repetitions
        i = F.col("id")
        seq = i.cast("double").alias("seq")
        d = F.date_add(F.lit(date(1999, 1, 1)), F.pmod(F.hash(i), F.lit(8766)))
        e = F.date_add(d, F.pmod(F.hash(i + 1), F.lit(1461)) - 730)

        def stamp(day, seed):
            seconds = F.pmod(F.hash(i + seed), F.lit(86400)).cast("long")
            ts = F.timestamp_micros(F.unix_micros(day.cast("timestamp")) + seconds * 1_000_000 + 125000)
            return ts.cast("timestamp_ntz") if ntz_parquet else ts

        key = F.date_add(F.lit(date(1990, 1, 1)), F.floor(i / repetitions).cast("int")).alias("keyday")
        if table == "src":
            fields = [seq, F.floor(i / 16).cast("double").alias("grp"),
                      d.alias("d"), e.alias("e"), stamp(d, 2).alias("ts"), stamp(e, 3).alias("te"),
                      (i % 5 - 2).cast("double").alias("inc"),
                      F.expr("array('B','M','E','S')[int(id % 4)]").alias("alignment"),
                      F.expr("if(id % 8 < 4,'C','D')").alias("method")]
        elif table == "u":
            fields = [key, e.alias("expiry"), stamp(e, 3).alias("closes")]
        else:
            day = d if table == "a" else e
            fields = [key, seq, day.alias(table + "_day"), stamp(day, 2).alias("recorded")]
        path = (folder / table).as_uri()
        spark.range(size, numPartitions=2).select(*fields).write.parquet(path)
        frame = spark.read.parquet(path)
        expected = "timestamp_ntz" if ntz_parquet else "timestamp"
        assert {kind for _, kind in frame.dtypes if kind.startswith("timestamp")} == {expected}
        return frame

    if name == "lookup":
        return {"a": source("a", 4), "u": source("u")}
    if name == "sequential":
        return {"a": source("a", 4), "b": source("b", 2)}
    return {"src": source("src")}


def numeric_inputs(frame):
    """Supply SAS days and seconds as lazy projections of the same typed data."""
    from pyspark.sql import functions as F

    updates = {}
    for column, kind in frame.dtypes:
        if kind == "date":
            updates[column] = F.datediff(F.col(column), F.lit(EPOCH)).cast("double")
        elif kind in ("timestamp", "timestamp_ntz"):
            stamp = F.col(column).cast("timestamp_ltz") if kind == "timestamp_ntz" else F.col(column)
            updates[column] = (F.unix_micros(stamp) + OFFSET_US) / 1_000_000.
    return frame.withColumns(updates)


def generated(spark, root, name, mode, data, ntz_parquet=False):
    from pyspark.sql import functions as F

    job = run_path(str(root / f"{name}_{mode}.py"))
    # Each native job must adapt the same physical inputs itself.
    if mode == "sas":
        data = {key: numeric_inputs(frame) for key, frame in data.items()}
    work, queries = job["run"](spark, inputs=data)
    assert not queries
    frame = work["result"]
    case = CASES[name]
    dates, timestamps = case.dates.split(), case.timestamps.split()
    if mode == "sas":
        # Bring numeric WORK results back to the same consumer-facing Spark types.
        assert all(dict(frame.dtypes)[c] == "double" for c in dates + timestamps), frame.dtypes
        updates = {c: F.date_add(F.lit(EPOCH), F.col(c).cast("int")) for c in dates}
        updates.update({c: F.timestamp_micros(F.rint(F.col(c) * 1_000_000).cast("long") - OFFSET_US)
                        for c in timestamps})
        if updates:
            frame = frame.withColumns(updates)
    expected = dict.fromkeys(frame.columns, "double")
    expected.update(dict.fromkeys(dates, "date"))
    expected.update(dict.fromkeys(timestamps, "timestamp_ntz" if mode == "ntz" else "timestamp"))
    assert dict(frame.dtypes) == expected, (name, mode, frame.dtypes, expected)
    if (mode == "ntz") != ntz_parquet and timestamps:
        # After checking the actual WORK schema, deliver the input lake's
        # timestamp type. Any consumer conversion is inside the timer.
        target = "timestamp_ntz" if ntz_parquet else "timestamp_ltz"
        frame = frame.withColumns({c: F.col(c).cast(target) for c in timestamps})
    plan = frame._jdf.queryExecution().executedPlan().toString()
    python = any(x in plan for x in ("BatchEvalPython", "ArrowEvalPython", "PythonUDF"))
    assert python == (name == "per_row" and mode == "sas"), (name, mode, plan[:500])
    return frame.select(*sorted(frame.columns))


def validate(sas, native, rows, ntz=None):
    """Compare all values, nulls and multiplicities without collecting rows on the driver."""
    from pyspark.sql import functions as F

    frames = [sas, native] if ntz is None else [sas, native, ntz]
    union = sas.withColumn("_mode", F.lit(0))
    for i, frame in enumerate(frames[1:], 1):
        assert sas.dtypes == frame.dtypes, (sas.dtypes, frame.dtypes)
        union = union.union(frame.withColumn("_mode", F.lit(i)))
    # A single signed sum can mask differences between three multisets.
    # Count each mode separately for every distinct row.
    names = [f"_copies{i}" for i in range(len(frames))]
    groups = union.groupBy(*sas.columns).agg(*[
        F.count(F.when(F.col("_mode") == i, 1)).alias(name) for i, name in enumerate(names)
    ])
    mismatch = F.greatest(*names) != F.least(*names)
    counts = groups.agg(F.sum(names[0]), F.count(F.when(mismatch, 1))).first()
    assert tuple(counts) == (rows, 0), (rows, counts)


def execution_order(modes, warmups, runs):
    """Preserve two-mode alternation and balance all six three-mode orders."""
    orders = list(permutations(modes))
    if len(modes) == 2:
        return [orders[i % 2] for i in range(warmups + runs)]
    # Rotate through the three positions during warmup, then repeat blocks
    # of six permutations so each mode runs first, second and last equally.
    initial = [modes[i % 3:] + modes[:i % 3] for i in range(warmups)]
    return initial + [orders[i % len(orders)] for i in range(runs)]


def measure(frames, warmups, runs):
    from pyspark.sql import functions as F

    timings = {mode: [] for mode in frames}
    expected = None
    for repeat, order in enumerate(execution_order(tuple(frames), warmups, runs)):
        for mode in order:
            frame = frames[mode]
            # Construct a fresh aggregate so Spark cannot reuse a previous action.
            action = frame.agg(F.sum(F.hash(*frame.columns).cast("long")))
            start = perf_counter()
            digest = action.collect()[0][0]
            ms = (perf_counter() - start) * 1000
            if expected is None:
                expected = digest
            assert digest == expected, (mode, digest, expected)
            if repeat >= warmups:
                timings[mode].append(round(ms, 3))
    return timings, expected


def verify(spark, root, cases=CASES, warmups=3, runs=None, limit=None, include_ntz=False, ntz_parquet=False):
    modes = NTZ_MODES if include_ntz else MODES
    if runs is None:
        runs = 12 if include_ntz else 8
    spark = spark.newSession()
    for key, value in {"ansi.enabled": "true", "adaptive.enabled": "false",
                       "session.timeZone": "UTC", "timestampType": "TIMESTAMP_LTZ",
                       "shuffle.partitions": "2"}.items():
        spark.conf.set("spark.sql." + key, value)
    print(f"Spark {spark.version} {spark.sparkContext.master}, UTC, ANSI on, "
          f"{warmups} warmups, {runs} timed actions per mode", flush=True)
    for name in cases:
        case = CASES[name]
        n = min(case.rows, limit) if limit else case.rows
        print("Checking", name, n, flush=True)
        with TemporaryDirectory() as folder:
            data = inputs(spark, Path(folder), name, n, ntz_parquet)
            frames = {mode: generated(spark, root, name, mode, data, ntz_parquet) for mode in modes}
            validate(**frames, rows=n * case.copies)
            print("Matched", name, n * case.copies, "rows", flush=True)
            times, digest = measure(frames, warmups, runs)
            result = dict(case=name, inputs={t: n // {"b": 2, "u": 4}.get(t, 1) for t in data},
                          rows=n * case.copies, checksum=digest, ms=times)
            if include_ntz:
                result["order"] = execution_order(modes, warmups, runs)[warmups:]
            result["parquet"] = "ntz" if ntz_parquet else "ltz"
            print("RESULT", json.dumps(result), flush=True)
            sas, native = (median(times[m]) for m in MODES)
            summary = (f"{name} SAS {sas:.1f} ms, native {native:.1f} ms, "
                       f"change {100 * (native / sas - 1):+.1f}%")
            if include_ntz:
                ntz = median(times["ntz"])
                summary += (f", NTZ {ntz:.1f} ms, vs SAS {100 * (ntz / sas - 1):+.1f}%, "
                            f"vs native {100 * (ntz / native - 1):+.1f}%")
            print(summary, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--generate", type=Path)
    group.add_argument("--jobs", type=Path)
    parser.add_argument("--cases", choices=CASES, nargs="+", default=CASES)
    parser.add_argument("--include-ntz", action="store_true",
                        help="Also run native TIMESTAMP_NTZ jobs using 12 measured rounds for each mode")
    parser.add_argument("--ntz-parquet", action="store_true",
                        help="Read and deliver timezone-free Parquet timestamps in all modes")
    args = parser.parse_args()
    if args.generate:
        generate(args.generate, args.cases, include_ntz=args.include_ntz)
    else:
        from pyspark.sql import SparkSession
        with TemporaryDirectory() as tmp:
            directory = args.jobs or Path(tmp)
            if not args.jobs:
                generate(directory, args.cases, include_ntz=args.include_ntz)
            session = (SparkSession.builder.master("local[2]").appName("Standalone temporal benchmark")
                       .config("spark.driver.memory", "2g").getOrCreate())
            try:
                verify(session, directory, args.cases, include_ntz=args.include_ntz, ntz_parquet=args.ntz_parquet)
            finally:
                session.stop()
