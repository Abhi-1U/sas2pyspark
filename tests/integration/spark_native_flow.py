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


"""Execute a generated native DATA/SQL/DATA pipeline over Parquet and managed Delta."""
import argparse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,id,numeric,8,1
WORK,SRC,event,date,8,2
WORK,SRC,stamp,datetime,8,3
"""
SOURCE = """data stage;
  set src;
  where event >= '31DEC1959'd;
  due = intnx('month',event,1,'same');
  alarm = intnx('dtmonth',stamp,1,'same');
  bimonth = intnx('month2',event,1,'same');
  reminder = intnx('dtmonth2',stamp,1,'same');
run;
proc sql;
  create table copied as
  select id, event as opened, stamp as posted, due as expires,
         alarm as renewal, bimonth as followup, reminder as later
  from stage where stamp >= '31DEC1959:00:00:00'dt;
  create table limits as
  select min(opened) as low, min(posted) as earliest, max(posted) as latest from copied;
quit;
data reports.timeline;
  set copied;
  recorded = datepart(posted);
  days = expires - opened;
  seconds = renewal - posted;
  epoch_seconds = posted - '01JAN1960:00:00:00'dt;
run;
data reread;
  set reports.timeline;
  tomorrow = recorded + 1;
run;
data changes;
  set copied(keep=id opened posted);
run;
proc sql;
  update changes set opened=opened+1 where posted >= '01JAN1960:00:00:00'dt;
  insert into changes (id,opened) values (3,'01JAN1960'd);
  delete from changes where opened < '01JAN1960'd;
quit;
data no_date;
  set src(keep=id stamp);
  where id=5;
run;
data combined;
  set src(where=(id<=2)) no_date;
  following=event+id;
  previous=stamp-id;
  anchor=max(event,'01JAN1960'd);
  first=min(stamp,'01JAN1960:00:00:00'dt);
  fallback=coalesce(event,anchor);
  flag=ifn(id>1,stamp,first);
  seconds=stamp-previous;
  label=put(event,yymmddn8.);
run;
proc rank data=combined out=ranked;
  var event stamp;
  ranks erank srank;
run;
proc means data=combined noprint;
  var event stamp;
  output out=summary min=lo first_stamp max=hi last_stamp range=days seconds n=nx ny;
run;
proc sql;
  create table picked as
    select id, case when id=1 then event else following end as chosen,
           case when id=2 then stamp else previous end as chosen_ts
    from combined;
  create table stacked as
    select id, event, stamp from src where id<=2
    union all select id, following, previous from combined;
quit;
"""


def generate(folder):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    sas, schema = folder / "flow.sas", folder / "flow.csv"
    sas.write_text(SOURCE)
    schema.write_text(SCHEMA)
    for mode in ("ltz", "ntz"):
        compile_job(sas, schema, folder / f"flow_{mode}.py", mode)


def compile_job(sas, schema, job, mode):
    subprocess.run(["lua", ROOT / "cli/sas2pyspark", "-i", sas, "-s", schema, "-o", job,
                    "-t", "pyspark", "--spark-temporal-mode", "native", "--spark-native-inputs",
                    "--spark-profile", "minio-delta", "--spark-schema", f"temporal_flow_{mode}",
                    "--spark-timestamp-mode", mode,
                    "--spark-fidelity", "idiomatic", "--spark-lazy-work", "--standalone",
                    "--fail-on-incomplete"], cwd=ROOT, check=True)
    code = job.read_text()
    compile(code, str(job), "exec")
    assert all(token not in code for token in ("sas_runtime", "addPyFile", "mpmath", "openpyxl"))
    assert all(token in code for token in ("F.add_months(", "F.make_interval(", "F.to_date(", "F.datediff("))
    shift = 'SAS.native_intnx_ntz(' if mode == 'ntz' else 'SAS.native_intnx('
    assert shift in code and 'SAS.month_periods(2, 0)' in code
    assert not any(token in code for token in ("SAS.sas_days(", "SAS.sas_seconds(", "SAS.intnx(", "numeric=True"))


def verify(spark, folder):
    for mode in ("ltz", "ntz"):
        verify_mode(spark, folder, mode)


def verify_mode(spark, folder, mode):
    run = runpy.run_path(str(Path(folder) / f"flow_{mode}.py"))["run"]
    dtype = "timestamp_ntz" if mode == "ntz" else "timestamp"
    spark = spark.newSession()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert not spark.catalog.databaseExists(f"temporal_flow_{mode}"), "Use an isolated warehouse"
    early = datetime(1959, 12, 31, 23, 59, 59, 125000, tzinfo=timezone.utc)
    leap = datetime(2024, 2, 29, 1, 2, 3, 456789, tzinfo=timezone.utc)
    jan = date(2024, 1, 31)
    source = [(1., early.date(), early), (2., jan, leap),
              (3., date(1959, 12, 30), leap), (4., jan, early - timedelta(days=1)),
              (5., None, early), (6., jan, None)]
    # PySpark returns timestamp values as driver-local, timezone-naive datetimes.
    def local(value):
        if mode == "ntz":
            return value.replace(tzinfo=None)
        return datetime.fromtimestamp(value.timestamp())

    epoch = datetime(1960, 1, 1, tzinfo=timezone.utc)
    expected = [
        (1., early.date(), local(early), date(1960, 1, 31), local(early.replace(year=1960, month=1)),
         date(1960, 2, 29), local(early.replace(year=1960, month=2, day=29)),
         early.date(), 31., 31 * 86400., -.875),
        (2., jan, local(leap), leap.date(), local(leap.replace(month=3)),
         date(2024, 3, 31), local(leap.replace(month=4)),
         leap.date(), 29., 29 * 86400., (leap - epoch).total_seconds()),
    ]
    dtypes = [("id", "double"), ("opened", "date"), ("posted", dtype),
              ("expires", "date"), ("renewal", dtype), ("followup", "date"),
              ("later", dtype), ("recorded", "date"), ("days", "double"),
              ("seconds", "double"), ("epoch_seconds", "double")]

    with TemporaryDirectory() as tmp:
        path = Path(tmp, "src").as_uri()
        spark.createDataFrame(source, "id double, event date, stamp timestamp").write.parquet(path)
        for version, ansi in enumerate(("false", "true")):
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            work, queries = run(spark, inputs={"src": spark.read.parquet(path)})
            assert not queries and set(work) == {"stage", "copied", "limits", "reread", "changes",
                                                 "no_date", "combined", "ranked", "summary", "picked", "stacked"}
            stage = work["stage"].orderBy("id").collect()
            assert [row.id for row in stage] == [1., 2., 4., 6.]
            assert stage[-1].stamp is None and stage[-1].alarm is None and stage[-1].reminder is None
            assert work["copied"].dtypes == dtypes[:7]
            assert work["copied"].orderBy("id").collect() == [row[:7] for row in expected]
            assert work["limits"].dtypes == [("low", "date"), ("earliest", dtype), ("latest", dtype)]
            assert work["limits"].collect() == [(early.date(), local(early), local(leap))]
            assert work["reread"].dtypes == dtypes + [("tomorrow", "date")]
            assert work["reread"].orderBy("id").collect() == [row + (row[7] + timedelta(days=1),) for row in expected]
            assert work["changes"].dtypes == dtypes[:3]
            assert work["changes"].orderBy("id").collect() == [
                (2., jan + timedelta(days=1), local(leap)), (3., epoch.date(), None)
            ]
            assert dict(work["ranked"].dtypes)["flag"] == dtype
            assert dict(work["summary"].dtypes)["first_stamp"] == dtype
            assert dict(work["picked"].dtypes)["chosen_ts"] == dtype
            ranked = work["ranked"].orderBy("id").collect()
            assert [(r.id, r.erank, r.srank, r.seconds) for r in ranked] == [
                (1., 1., 1.5, 1.), (2., 2., 3., 2.), (5., None, 1.5, 5.)]
            assert [r.label for r in ranked] == ["19591231", "20240131", "       ."]
            assert ranked[2].event is None and ranked[2].fallback == epoch.date()
            assert [r.flag for r in ranked] == [local(early), local(leap), local(early)]
            bounds = work["summary"].first()
            assert (bounds.lo, bounds.first_stamp, bounds.hi, bounds.last_stamp) == (
                early.date(), local(early), jan, local(leap))
            assert (bounds.days, bounds.seconds, bounds.nx, bounds.ny) == (
                (jan - early.date()).days, (leap - early).total_seconds(), 2., 3.)
            assert work["picked"].orderBy("id").collect() == [
                (1., early.date(), local(early - timedelta(seconds=1))),
                (2., jan + timedelta(days=2), local(leap)),
                (5., None, local(early - timedelta(seconds=5)))]
            assert work["stacked"].dtypes == [("id", "double"), ("event", "date"), ("stamp", dtype)]
            assert work["stacked"].filter("id=5").collect() == [(5., None, local(early - timedelta(seconds=5)))]
            # Reopen from the transaction log independently of the generated DataFrame bindings.
            target = f"temporal_flow_{mode}.timeline"
            detail = spark.sql("DESCRIBE DETAIL " + target).first()
            assert detail.format == "delta"
            assert spark.sql("DESCRIBE HISTORY " + target + " LIMIT 1").first().version == version
            stored = spark.read.format("delta").load(detail.location)
            assert stored.dtypes == dtypes == spark.table(target).dtypes, stored.dtypes
            rows = stored.orderBy("id").collect()
            assert rows == expected, (ansi, rows, expected)
            print("PASS standalone", mode, "Parquet, DATA, SQL, compound intervals and Delta reload, ANSI", ansi)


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
            session = (SparkSession.builder.master("local[2]")
                       .config("spark.sql.catalogImplementation", "in-memory")
                       .config("spark.sql.warehouse.dir", Path(tmp, "warehouse").as_uri())
                       .config("spark.sql.shuffle.partitions", 2)
                       .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                       .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                       .config("spark.databricks.delta.snapshotPartitions", 2)
                       .getOrCreate())
            try:
                verify(session, folder)
            finally:
                session.stop()
