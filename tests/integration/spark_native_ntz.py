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

"""Check standalone TIMESTAMP_NTZ across Parquet, SAS transformations and Delta."""
import argparse
from calendar import monthrange
from datetime import datetime, timedelta
from pathlib import Path
from runpy import run_path
import subprocess
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,id,numeric,8,1
WORK,SRC,stamp,datetime,8,2
WORK,SRC,text_ts,datetime,8,3
WORK,SRC,sas_ts,datetime,8,4
"""
SOURCE = """data stage;
  set src;
  local_date = datepart(stamp);
  local_time = timepart(stamp);
  rebuilt = dhms(local_date,hour(stamp),minute(stamp),second(stamp));
  next_hour = intnx('dthour',stamp,1,'same');
  hour_start = intnx('dthour',stamp,0,'beginning');
  next_pair = intnx('dtmonth2.2',stamp,1,'same');
  anchor = '10MAR2024:02:30:00.125'dt;
run;
proc sql;
  create table copied as
  select id, stamp as posted, text_ts, sas_ts, local_date, local_time,
         rebuilt, next_hour, hour_start, next_pair, anchor,
         intck('dtmonth2.2',stamp,next_pair,'continuous') as periods
  from stage;
quit;
data reports.timeline;
  set copied;
  seconds = next_hour-posted;
run;
data reread;
  set reports.timeline;
  shifted = posted+0.5;
run;
"""
EPOCH = datetime(1960, 1, 1)
GAP = datetime(2024, 3, 10, 2, 30, 0, 125000)
# New York has no 02:30 on March 10 and two 01:30s on November 3. An NTZ
# column must preserve both labels exactly without choosing a UTC instant.
TIMES = (GAP, GAP - timedelta(hours=1), GAP.replace(month=1),
         datetime(2024, 11, 3, 1, 30, 0, 123456),
         datetime(2024, 2, 29, 23, 59, 59, 875000),
         EPOCH - timedelta(microseconds=125000), None)
NTZ = "timestamp_ntz"
EXPECTED_TYPES = {
    "id": "double", "posted": NTZ, "text_ts": NTZ, "sas_ts": NTZ,
    "local_date": "date", "local_time": "double", "rebuilt": NTZ, "next_hour": NTZ,
    "hour_start": NTZ, "next_pair": NTZ, "anchor": NTZ, "periods": "double", "seconds": "double",
}


def generate(folder):
    folder = Path(folder).resolve()
    folder.mkdir(parents=True, exist_ok=True)
    sas, schema, job = (folder / name for name in ("ntz.sas", "ntz.csv", "ntz.py"))
    sas.write_text(SOURCE)
    schema.write_text(SCHEMA)
    subprocess.run(["lua", ROOT / "cli/sas2pyspark", "-i", sas, "-s", schema, "-o", job,
                    "-t", "pyspark", "--spark-temporal-mode", "native", "--spark-timestamp-mode", "ntz",
                    "--spark-native-inputs", "--spark-profile", "minio-delta", "--spark-schema", "ntz_flow",
                    "--spark-fidelity", "idiomatic", "--spark-lazy-work", "--standalone",
                    "--fail-on-incomplete"], cwd=ROOT, check=True)
    code = job.read_text()
    compile(code, str(job), "exec")
    assert "timestamp_ntz" in code
    assert all(token not in code for token in ("sas_runtime", "addPyFile", "mpmath", "openpyxl"))


def expected(i, stamp):
    if stamp is None:
        return dict.fromkeys(EXPECTED_TYPES) | {"id": float(i), "anchor": GAP}
    year, month = divmod(stamp.year * 12 + stamp.month - 1 + 2, 12)
    shifted = stamp.replace(year=year, month=month + 1,
                            day=min(stamp.day, monthrange(year, month + 1)[1]))
    midnight = stamp.replace(hour=0, minute=0, second=0, microsecond=0)
    return dict(id=float(i), posted=stamp, text_ts=stamp, sas_ts=stamp,
                local_date=stamp.date(), local_time=(stamp - midnight).total_seconds(),
                rebuilt=stamp, next_hour=stamp + timedelta(hours=1),
                hour_start=stamp.replace(minute=0, second=0, microsecond=0),
                next_pair=shifted, anchor=GAP, periods=1., seconds=3600.)


def verify(spark, folder):
    run = run_path(str(Path(folder) / "ntz.py"))["run"]
    spark = spark.newSession()
    spark.conf.set("spark.sql.timestampType", "TIMESTAMP_LTZ")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert not spark.catalog.databaseExists("ntz_flow"), "Use an isolated warehouse"
    rows = [(float(i), t, t and t.isoformat(" "), t and (t - EPOCH).total_seconds())
            for i, t in enumerate(TIMES)]
    want = [expected(i, t) for i, t in enumerate(TIMES)]
    target = "ntz_flow.timeline"
    with TemporaryDirectory() as tmp:
        path = Path(tmp, "src").as_uri()
        spark.createDataFrame(rows, "id double, stamp timestamp_ntz, text_ts string, sas_ts double").write.parquet(path)
        for version, (zone, ansi) in enumerate((("America/New_York", "true"), ("UTC", "false"))):
            spark.conf.set("spark.sql.session.timeZone", zone)
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            source = spark.read.parquet(path)
            assert dict(source.dtypes)["stamp"] == NTZ
            work, queries = run(spark, inputs={"src": source})
            assert not queries and set(work) == {"stage", "copied", "reread"}
            assert spark.conf.get("spark.sql.timestampType") == "TIMESTAMP_LTZ"
            assert spark.conf.get("spark.sql.session.timeZone") == zone
            assert dict(work["stage"].dtypes)["stamp"] == NTZ
            assert dict(work["copied"].dtypes) == {k: t for k, t in EXPECTED_TYPES.items() if k != "seconds"}
            assert dict(work["reread"].dtypes) == EXPECTED_TYPES | {"shifted": NTZ}
            shifted = work["reread"].orderBy("id").select("shifted").collect()
            assert shifted == [(t and t + timedelta(seconds=0.5),) for t in TIMES], shifted

            # Resolve the Delta log in another session to catch accidental
            # instant conversion at the write boundary or during the reload.
            reader = spark.newSession()
            reader.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
            detail = reader.sql("DESCRIBE DETAIL " + target).first()
            assert detail.format == "delta" and "timestampNtz" in detail.tableFeatures, detail
            assert reader.sql("DESCRIBE HISTORY " + target + " LIMIT 1").first().version == version
            stored = reader.read.format("delta").load(detail.location)
            assert dict(stored.dtypes) == dict(reader.table(target).dtypes) == EXPECTED_TYPES, stored.dtypes
            actual = [row.asDict() for row in stored.orderBy("id").collect()]
            assert actual == want, (zone, actual, want)
            shown = stored.filter("id in (0,3)").orderBy("id").selectExpr("cast(posted as string)").collect()
            assert shown == [("2024-03-10 02:30:00.125",), ("2024-11-03 01:30:00.123456",)], shown
            print("PASS standalone NTZ Parquet to Delta, write", zone, "read Asia/Kolkata, ANSI", ansi, flush=True)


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
