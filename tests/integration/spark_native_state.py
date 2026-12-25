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

"""Run standalone calendar windows, retained chains and typed DO snapshots."""
import argparse
from calendar import monthrange
from datetime import date, datetime, timedelta
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SALES,seq,numeric,8,1
WORK,SALES,store,numeric,8,2
WORK,SALES,d,date,8,3
WORK,SALES,ts,datetime,8,4
"""
PROGRAM = """
data grouped;
  set sales; by store;
  retain first_day peak earliest;
  if first.store then do;
    first_day=d; peak=.; earliest=.;
  end;
  peak=max(peak,d); earliest=min(earliest,ts);
  prev_day=lag(d); if first.store then prev_day=.;
  prev_ts=lag(ts); if first.store then prev_ts=.;
  gap=dif(d); elapsed=dif(ts);
run;
data carried;
  set sales; by store;
  retain latest last_seen day_cursor time_cursor;
  format latest last_seen time_cursor datetime20. day_cursor date9.;
  latest=max(latest,ts);
  if not missing(ts) then last_seen=ts;
  if first.store then do;
    day_cursor=d; time_cursor=ts;
  end;
  day_cursor=day_cursor+1; time_cursor=time_cursor+0.5;
run;
data chained;
  set sales;
  retain day1 day2 stamp1 stamp2 day_due stamp_due;
  format day1 day2 day_due date9. stamp1 stamp2 stamp_due datetime20.;
  day_due=intnx('month',day1,1,'same');
  stamp_due=intnx('dtmonth',stamp1,1,'same');
  day2=day1; day1=d;
  stamp2=stamp1; stamp1=ts;
run;
data bounds;
  set sales; by store;
  retain cursor;
  if first.store then cursor=d;
  cursor=cursor+1000000000000;
run;
data expanded;
  set sales;
  do i=1 to 2;
    next_day=d+i; alarm=ts+i;
    next_month=intnx('month', d, i, 'same');
    output;
  end;
run;
data expanded_dates(keep=seq idx next_day yr);
  set sales;
  where not missing(d);
  do idx=d+2*store-1 to d by -1;
    next_day=idx+1; yr=year(next_day); output;
  end;
run;
data dependent(keep=seq i cursor);
  set sales;
  cursor=d;
  do i=1 to 3;
    cursor=cursor+i; output;
  end;
run;
data conditional;
  set sales;
  next_day=d;
  do while(next_day < d+2);
    next_day=next_day+1;
  end;
run;
data calendar_index;
  do idx='28FEB2024'd to '02MAR2024'd;
    if idx='01MAR2024'd then leave;
    yr=year(idx); output;
  end;
run;
data stamp_index;
  format idx datetime20.;
  do idx='01JAN1960:00:00:01'dt to '31DEC1959:23:59:59'dt by -1;
    observed=datepart(idx); output;
  end;
run;
"""


def generate(folder):
    folder = Path(folder).resolve()
    folder.mkdir(parents=True, exist_ok=True)
    source, schema, order = (folder / ("state." + ext) for ext in ("sas", "csv", "order.csv"))
    source.write_text(PROGRAM)
    schema.write_text(SCHEMA)
    order.write_text("dataset,sequence,sorted_by\nwork.sales,seq,store\n")
    for suffix in ("", "_ntz"):
        job = folder / f"state{suffix}.py"
        flags = ["--spark-timestamp-mode", "ntz"] if suffix else []
        subprocess.run(["lua", ROOT / "cli/sas2pyspark", "-i", source, "-s", schema, "-o", job,
                        "-t", "pyspark", "--spark-temporal-mode", "native", "--observation-order", order,
                        "--spark-native-inputs", "--spark-lazy-work", "--standalone",
                        "--fail-on-incomplete", *flags], cwd=ROOT, check=True)
        code = job.read_text()
        compile(code, str(job), "exec")
        for token in ("sas_runtime", "addPyFile", "SAS.sas_days(", "SAS.sas_seconds(", "numeric=True",
                      "SAS.spark_date(", "SAS.spark_timestamp(", "_sas_date_inputs("):
            assert token not in code, token
        assert code.count("SAS.do_sequence(") == 3
        for token in ("SAS.with_calendar_state(", "F.lag(", f"SAS.elapsed_seconds{suffix}(", "SAS.do_fold(", "SAS.do_calendar_fold(",
                      "F.aggregate(", f"SAS.shift_datetime{suffix}(", "SAS.do_conditional("):
            assert token in code, token


def verify(spark, folder):
    for ntz in (False, True):
        verify_mode(spark.newSession(), folder, ntz)


def verify_mode(spark, folder, ntz):
    job = runpy.run_path(str(Path(folder) / ("state_ntz.py" if ntz else "state.py")))
    stamp_type = "timestamp_ntz" if ntz else "timestamp"
    spark.conf.set("spark.sql.session.timeZone", "America/New_York" if ntz else "UTC")
    dates = [date(1959, 12, 31), date(1960, 1, 1), None, date(2024, 2, 29), date(2024, 1, 31), None, None]
    stamps = [datetime(1959, 12, 31, 23, 59, 59, 125000), datetime(1960, 1, 1, 0, 0, 0, 250000), None,
              datetime(2024, 2, 29, 12, 34, 56, 125000), datetime(2024, 1, 31, 13, 34, 56, 125000), None, None]
    if ntz:
        # RETAIN / LAG must keep the gap time, even in a session where
        # assigning an instant to it would move the clock forward an hour.
        stamps[3] = datetime(2024, 3, 10, 2, 30, 0, 123456)
        dates[3] = stamps[3].date()
    rows = [(float(i), float(i // 3), d, stamp) for i, (d, stamp) in enumerate(zip(dates, stamps))]
    source = spark.createDataFrame(rows[::-1], f"seq double, store double, d date, ts {stamp_type}").repartition(2)
    for ansi in (("true",) if ntz else ("false", "true")):
        spark.conf.set("spark.sql.ansi.enabled", ansi)
        work, queries = job["run"](spark, inputs={"sales": source})
        assert set(work) == {"grouped", "carried", "chained", "expanded", "expanded_dates", "dependent", "conditional", "bounds",
                             "calendar_index", "stamp_index"} and not queries
        # Zero trips for the first group, descending DATE indices for later groups.
        assert work["expanded_dates"].orderBy("seq", "idx").collect() == [
            (seq, day + timedelta(days=j), day + timedelta(days=j+1), (day + timedelta(days=j+1)).year)
            for seq, store, day, _ in rows if day for j in range(2*int(store))]
        assert work["dependent"].select("seq", "i", "cursor").orderBy("seq", "i").collect() == [
            (seq, i, day and day + timedelta(days=i*(i+1)//2))
            for seq, _, day, _ in rows for i in (1, 2, 3)]
        assert dict(work["bounds"].dtypes)["cursor"] == "date"
        assert work["bounds"].filter("cursor is not null").count() == 0
        assert work["calendar_index"].select("idx", "yr").orderBy("idx").collect() == [
            (date(2024, 2, 28), 2024.), (date(2024, 2, 29), 2024.)]
        assert dict(work["stamp_index"].dtypes)["idx"] == stamp_type
        assert work["stamp_index"].selectExpr("cast(idx as string) as idx", "observed").orderBy("idx").collect() == [
            ("1959-12-31 23:59:59", date(1959, 12, 31)), ("1960-01-01 00:00:00", date(1960, 1, 1)),
            ("1960-01-01 00:00:01", date(1960, 1, 1))]

        def ordered(name, *keys):
            frame = work[name]
            for field, dtype in frame.dtypes:
                if field in ("seq", "store", "gap", "elapsed", "i"):
                    expected_type = "double"
                elif field in ("ts", "earliest", "prev_ts", "latest", "last_seen", "time_cursor",
                               "stamp1", "stamp2", "stamp_due", "alarm"):
                    expected_type = stamp_type
                else:
                    expected_type = "date"
                assert dtype == expected_type, (name, field, dtype, expected_type)
            ordered = frame.orderBy("seq", *keys).collect()
            assert len(ordered) == len(rows) * (2 if name == "expanded" else 1)
            return ordered

        grouped, carried, chained = (ordered(name) for name in ("grouped", "carried", "chained"))
        expanded, conditional = ordered("expanded", "i"), ordered("conditional")
        for i, (_, _, day, stamp) in enumerate(rows):
            first = i - i % 3
            prior = dates[i-1] if i else None
            previous = stamps[i-1] if i else None
            g, c, h = grouped[i], carried[i], chained[i]
            assert (g.first_day, g.peak, g.earliest) == (
                dates[first], max(filter(None, dates[first:i+1]), default=None),
                min(filter(None, stamps[first:i+1]), default=None)), g
            assert (g.prev_day, g.prev_ts) == ((prior, previous) if i != first else (None, None)), g
            assert g.gap == ((day - prior).days if prior and day else None), g
            assert g.elapsed == ((stamp - previous).total_seconds() if previous and stamp else None), g
            assert c.latest == max(filter(None, stamps[:i+1])), c
            assert c.last_seen == next(filter(None, reversed(stamps[:i+1]))), c
            assert c.day_cursor == (dates[first] and dates[first] + timedelta(days=i-first+1)), c
            assert c.time_cursor == (stamps[first] and stamps[first] + timedelta(seconds=(i-first+1)/2)), c
            assert (h.day1, h.day2, h.stamp1, h.stamp2) == (day, prior, stamp, previous), h
            if prior:
                year, month = divmod(prior.year * 12 + prior.month, 12)
                due = date(year, month+1, min(prior.day, monthrange(year, month+1)[1]))
                assert (h.day_due, h.stamp_due) == (due, datetime.combine(due, previous.time())), h
            else:
                assert h.day_due is None and h.stamp_due is None, h
            for j in (1, 2):
                r = expanded[2*i + j-1]
                assert (r.i, r.next_day, r.alarm) == (j, day and day + timedelta(days=j),
                                                      stamp and stamp + timedelta(seconds=j)), r
                if day:
                    year, month = divmod(day.year * 12 + day.month - 1 + j, 12)
                    assert r.next_month == date(year, month+1, min(day.day, monthrange(year, month+1)[1])), r
                else:
                    assert r.next_month is None, r
            assert conditional[i].next_day == (day and day + timedelta(days=2)), conditional[i]
        print("PASS standalone calendar windows, LAG/DIF, retained state and typed DO,", stamp_type, "ANSI", ansi)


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
            session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                       .config("spark.sql.shuffle.partitions", 2)
                       .config("spark.sql.warehouse.dir", tmp).getOrCreate())
            try:
                verify(session, args.jobs or tmp)
            finally:
                session.stop()
