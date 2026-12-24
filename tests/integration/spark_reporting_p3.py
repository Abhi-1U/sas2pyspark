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

"""Check the Spark rows and SVG payloads of standalone SAS reports."""
import json
from pathlib import Path
from runpy import run_path
from subprocess import run
from tempfile import TemporaryDirectory
from unittest.mock import patch
from xml.etree import ElementTree

PROGRAM = """
proc print data=events;
  var seq amount;
run;
proc report data=events nowd;
  column category amount;
run;
proc report data=events out=grouped nowd;
  column category amount;
  define category / group;
  define amount / analysis mean;
  rbreak after / summarize;
run;
proc tabulate data=events;
  class category;
  var amount;
  table category,amount*sum;
run;
proc tabulate data=events out=totals;
  class category;
  var amount;
  table category all,amount*(sum mean n);
run;
proc print data=events noobs;
  id seq;
  by region;
  var amount;
  sum amount;
run;
proc sgplot data=events; vbar category; run;
proc sgpanel data=events; panelby region; histogram amount / binwidth=2 scale=count; run;
proc gchart data=events; hbar category / sumvar=amount type=sum; run;
proc sgplot data=events; series x=seq y=amount; run;
proc sgplot data=events; scatter x=seq y=amount; run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,EVENTS,seq,numeric,8,1
WORK,EVENTS,category,character,10,2
WORK,EVENTS,amount,numeric,8,3
WORK,EVENTS,region,character,3,4
"""


def generate(directory):
    directory.mkdir(exist_ok=True, parents=True)
    (directory/"program.sas").write_text(PROGRAM)
    (directory/"schema.csv").write_text(SCHEMA)
    (directory/"order.csv").write_text("dataset,sequence\nwork.events,seq\n")
    for mode in ("strict", "idiomatic"):
        flags = ["--spark-lazy-work", "--spark-native-inputs", "--spark-schema", "analytics",
                 "--spark-row-number", "unique", "--spark-rounding", "idiomatic"] if mode == "idiomatic" else []
        path = directory/(mode+".py")
        run(["lua", "cli/sas2pyspark", "-i", directory/"program.sas", "-s", directory/"schema.csv",
             "--observation-order", directory/"order.csv", "--target", "pyspark",
             "--standalone", "--fail-on-incomplete", "--spark-code-style", "clean", *flags,
             "--spark-fidelity", mode, "--retain-macros", "--spark-profile", "minio-delta",
             "--collapse-special-missing", "-o", path], cwd=Path(__file__).resolve().parents[2], check=True)
        code = path.read_text()
        compile(code, str(path), "exec")
        assert not any(dep in code for dep in ("sas_runtime", "addPyFile", "openpyxl", "mpmath", "matplotlib"))


def verify(spark, directory):
    events = spark.createDataFrame([(2., "B", 1., "E"), (1., "A&<", 3., "E"),
                                    (3., "B ", 5., "W"), (4., "", -1., "W"),
                                    (5., "A&<", None, "W")],
                                   "seq double, category string, amount double, region string")
    events.createOrReplaceTempView("events")
    for mode in ("strict", "idiomatic"):
        scope = run_path(str(directory/(mode+".py")))
        work = {}

        def capture(_session, frame, name, **_options):
            work[name] = frame

        if mode == "strict":
            with patch.object(scope["SasSession"], "write", capture):
                reports = scope["run"](spark)
        else:
            work, reports = scope["run"](spark, inputs={"events":events})
        check(work, reports)
        print("PASS", mode, "standalone PRINT, REPORT, TABULATE, SGPLOT, SGPANEL and GCHART")


def check(work, reports):
    assert len(reports) == 9
    assert [(r.Obs, r.seq) for r in reports[0].collect()] == [(i, i) for i in range(1, 6)]
    assert reports[1].count() == 5
    assert {(r.category, r.amount, r._BREAK_) for r in work["grouped"].collect()} == {
        ("A&<", 3., ""), ("B", 3., ""), (None, 3., "_RBREAK_")}
    assert [(r.category, r.amount_Sum) for r in reports[2].collect()] == [("A&<", 3.), ("B", 6.)]
    totals = work["totals"].where("_TYPE_='0'").first()
    assert (totals.amount_Sum, totals.amount_Mean, totals.amount_N) == (9., 3., 3.)
    sums = reports[3].where("_BREAK_ <> ''")
    assert {(r.region, r.amount) for r in sums.collect()} == {("E", 4.), ("W", 4.), (None, 8.)}
    for i in range(4, 9):
        for row in reports[i].collect():
            assert ElementTree.fromstring(row.svg).tag == "{http://www.w3.org/2000/svg}svg"
    assert json.loads(reports[4].first().data) == [["A&<", 2], ["B", 2]]
    assert "A&amp;&lt;" in reports[4].first().svg
    panels = {json.loads(row.panel)["region"]: json.loads(row.data) for row in reports[5].collect()}
    assert panels == {"E": [[0, 0], [2, 1], [4, 1], [6, 0]], "W": [[0, 1], [2, 0], [4, 0], [6, 1]]}, panels
    assert json.loads(reports[6].first().data) == [["A&<", 3], ["B", 6]]
    assert "<polyline" in reports[7].first().svg
    assert "<polyline" not in reports[8].first().svg


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    with TemporaryDirectory() as scratch:
        folder = Path(scratch)
        generate(folder)
        session = SparkSession.builder.master("local[2]").getOrCreate()
        try:
            verify(session, folder)
        finally:
            session.stop()
