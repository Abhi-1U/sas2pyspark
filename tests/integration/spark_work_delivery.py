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

"""Exercise an actual generated CLI and Delta writes in a disposable local warehouse."""
import argparse
from datetime import date
import json
from pathlib import Path
import runpy
from subprocess import check_output
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

SOURCE = """
data events;
  infile datalines dsd dlm='|';
  input id event :date9.;
  format event date9.;
datalines;
1|31DEC1959
2|29FEB2024
3|.
;
run;
data events;
  set events;
  length region $8;
  if id = 1 then region = ' East ';
  else if id = 2 then region = 'West';
  else region = ' ';
  version = 2;
run;
data followup;
  set events;
  format due date9.;
  due = event + 1;
  elapsed = due - event;
run;
"""
OUTPUTS = """
libname reports "/data/reports";
data reports.events;
  set events;
run;
proc sql;
  create table reports.followup as
    select * from followup;
quit;
"""


def generate(folder):
    folder.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as tmp:
        source = Path(tmp) / "work.sas"
        for mode in ("native", "sas", "local"):
            source.write_text(SOURCE if mode == "local" else SOURCE + OUTPUTS)
            options = ["--spark-schema", "sample_out"]
            if mode == "sas":
                options += ["--spark-work-format", "sas"]
            code = check_output([
                "lua", "cli/sas2pyspark", "-i", source, "-t", "pyspark",
                "--spark-code-style", "clean", "--spark-profile", "minio-delta",
                "--spark-fidelity", "idiomatic", "--spark-lazy-work", "--standalone",
                "--fail-on-incomplete", "--collapse-special-missing", *options, "-o", "-",
            ], text=True, cwd=Path(__file__).resolve().parents[2])
            compile(code, mode, "exec")
            assert all(word not in code for word in ("sas_runtime", "addPyFile", "def build_", "def update_"))
            (folder / f"delivery_{mode}.py").write_text(code)


def verify(spark, folder):
    from pyspark.sql import SparkSession

    def cli(*args, mode="native"):
        path = str(folder / f"delivery_{mode}.py")
        with patch.object(sys, "argv", [path, *args]), patch.object(SparkSession, "stop") as stop:
            runpy.run_path(path, run_name="__main__")
            stop.assert_called_once()

    def rows(frame):
        return frame.select("event", "region", "version").orderBy("event").collect()

    def version(name):
        return spark.sql(f"DESCRIBE HISTORY sample_out.{name} LIMIT 1").first().version

    assert not spark.catalog.databaseExists("sample_out"), "Use a fresh temporary warehouse"
    expected = [(None, None, 2.), (date(1959, 12, 31), " East", 2.), (date(2024, 2, 29), "West", 2.)]
    numeric = [(None, None, 2.), (-1., " East", 2.), (23435., "West", 2.)]
    cli(mode="local")
    run = runpy.run_path(str(folder / "delivery_native.py"))["run"]
    for key in ("events", "WORK.events", "temp.events"):
        try:
            run(spark, outputs={key: "sample_out.should_not_exist"})
        except ValueError as exc:
            assert "WORK is temporary" in str(exc), exc
        else:
            raise AssertionError(key)
    assert not spark.catalog.databaseExists("sample_out")
    work, queries = run(spark)
    assert not queries and set(work) == {"events", "followup"}
    assert rows(work["events"]) == numeric
    assert work["followup"].orderBy("id").select("due", "elapsed").collect() == [
        (0., 1.), (23436., 1.), (None, None)]
    assert {t.name for t in spark.catalog.listTables("sample_out") if not t.isTemporary} == {"events", "followup"}
    assert rows(spark.table("sample_out.events")) == expected
    assert spark.table("sample_out.followup").orderBy("id").select("due", "elapsed").collect() == [
        (date(1960, 1, 1), 1.), (date(2024, 3, 1), 1.), (None, None)]
    assert version("events") == version("followup") == 0
    cli()
    assert version("events") == version("followup") == 1
    assert rows(spark.table("sample_out.events")) == expected
    cli("--outputs", json.dumps({"reports.EVENTS": "sample_out.selected"}))
    assert version("events") == 1 and version("followup") == 2 and version("selected") == 0
    assert rows(spark.table("sample_out.selected")) == expected
    raw, _ = runpy.run_path(str(folder / "delivery_sas.py"))["run"](spark)
    assert raw["events"].orderBy("id").select("event", "region").first() == (-1., " East   ")
    assert rows(spark.table("sample_out.events")) == expected
    print("Standalone WORK isolation, permanent overrides, reruns, DATE columns and padding passed")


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
            directory = args.jobs or Path(tmp)
            if not args.jobs:
                generate(directory)
            session = (SparkSession.builder.master("local[2]")
                       .config("spark.sql.catalogImplementation", "in-memory")
                       .config("spark.sql.warehouse.dir", Path(tmp).as_uri())
                       .config("spark.sql.shuffle.partitions", "2")
                       .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                       .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                       .getOrCreate())
            try:
                verify(session, directory)
            finally:
                session.stop()
