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

"""Run MEANS and SUMMARY in standalone PySpark with both fidelity settings."""
import argparse
from pathlib import Path
from subprocess import check_output
from tempfile import TemporaryDirectory
from unittest.mock import patch


SOURCE = """
proc means data=src noprint;
  var amount; weight wt; freq reps;
  output out=weighted n=n nmiss=miss sumwgt=mass sum=total mean=average
    var=variance std=sd min=lo max=hi range=spread median=med p90=top;
run;
proc summary data=src vardef=wgt exclnpwgt qmethod=os;
  class grp; var amount; freq reps; weight wt;
  output out=positive(drop=_freq_ rename=(amount_Mean=weighted_mean)) mean= var= p50= / autoname;
run;
proc summary data=src;
  class grp; var amount; freq reps; weight wt;
  output out=empty_mass n=valid nmiss=missing_n sumwgt=w mean=avg p95=tail;
run;
proc means data=src qntldef=5;
  var amount;
  output out=quantiles p1=a p10=b p25=c p50=d p75=e p90=f p95=g p99=h qrange=width;
run;
proc means data=src;
  var amount; freq reps;
  output out=replicated mean=avg median=med;
run;
proc summary data=src;
  class grp area; ways 1; var amount;
  output out=margins sum=total;
run;
proc summary data=src;
  class grp area; types () area grp*area; var amount;
  output out=interactions n=valid;
run;
proc means data=src;
  var amount;
run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,grp,character,3,1
WORK,SRC,area,numeric,8,2
WORK,SRC,amount,numeric,8,3
WORK,SRC,wt,numeric,8,4
WORK,SRC,reps,numeric,8,5
"""


def generate(directory):
    directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as folder:
        sas = Path(folder) / "summary.sas"
        schema = Path(folder) / "schema.csv"
        sas.write_text(SOURCE)
        schema.write_text(SCHEMA)
        for mode in ("strict", "idiomatic"):
            flags = ["--spark-lazy-work", "--spark-native-inputs"] if mode == "idiomatic" else []
            code = check_output([
                "lua", "cli/sas2pyspark", "--input", sas, "--schema", schema,
                "--target", "pyspark", "--spark-profile", "minio-delta", "--spark-code-style", "clean",
                "--spark-fidelity", mode, "--standalone", "--fail-on-incomplete",
                "--collapse-special-missing", *flags, "--output", "-",
            ], text=True, cwd=Path(__file__).resolve().parents[2])
            compile(code, mode, "exec")
            assert not any(t in code for t in ("sas_runtime", "addPyFile", "openpyxl", "mpmath"))
            (directory / (mode + ".py")).write_text(code)


def verify(spark, directory):
    src = spark.createDataFrame([
        ("A", 1., 10., 2., 1.), ("A", 2., 20., 1., 2.7), ("A", 2., None, 4., 1.),
        ("B", 2., 30., 0., 1.), ("B", 2., 40., -3., 1.),
        ("C", 3., 50., None, 0.), ("C", 3., 60., 1., None), ("C", 3., 70., .5, -1.),
        ("C", 3., 80., .5, 0.), ("C", 3., 90., .5, 0.), ("C", 3., 110., .5, 0.),
    ], "grp string, area double, amount double, wt double, reps double").repartition(2)
    src.createOrReplaceTempView("src")
    for mode in ("idiomatic", "strict"):
        scope = {}
        exec((directory / (mode + ".py")).read_text(), scope)
        if mode == "idiomatic":
            work, reports = scope["run"](spark, inputs={"src": src})
        else:
            work = {}

            def capture(_session, frame, name, **_options):
                work[name.split(".")[-1]] = frame

            with patch.object(spark, "table", return_value=src), patch.object(scope["SasSession"], "write", capture):
                reports = scope["run"](spark)
        got = work["weighted"].first()
        assert tuple(got) == (0, 6, 5, 1, 4, 60, 15, 25, 5, 10, 40, 30, 15, 20), got
        rows = work["positive"].orderBy("_TYPE_").collect()
        assert len(rows) == 2 and [r.grp.strip() for r in rows] == ["", "A"], rows
        assert all(r.weighted_mean == 15 and r.amount_Var == 25 and r.amount_P50 == 15 for r in rows)
        assert "_FREQ_" not in rows[0].asDict()
        empty = next(r for r in work["empty_mass"].collect() if r.grp.strip() == "B")
        assert tuple(empty)[2:] == (2, 2, 0, 0, None, None), empty
        got = work["quantiles"].first()
        assert tuple(got) == (0, 11, 10, 15, 30, 55, 80, 100, 110, 110, 50), got
        assert tuple(work["replicated"].first()) == (0, 6, 24, 20)
        margins = work["margins"].collect()
        assert len(margins) == 6
        assert {r.grp.strip(): r.total for r in margins if r._TYPE_ == 2} == {"A": 30, "B": 70, "C": 460}
        assert {r.area: r.total for r in margins if r._TYPE_ == 1} == {1: 10, 2: 90, 3: 460}
        mixed = work["interactions"].collect()
        assert len(mixed) == 8 and {r._TYPE_ for r in mixed} == {0, 1, 3}, mixed
        assert all(sum(r.valid for r in mixed if r._TYPE_ == t) == 10 for t in (0, 1, 3))
        assert len(reports) == 1
        report = reports[0].first()
        assert report.amount_N == 10 and report.amount_Mean == 56 and report.amount_Max == 110
        print(mode, "standalone summaries, quantiles, grouping masks and report passed", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--generate", type=Path)
    group.add_argument("--jobs", type=Path)
    args = parser.parse_args()
    if args.generate:
        generate(args.generate)
    else:
        from pyspark.sql import SparkSession
        with TemporaryDirectory() as scratch:
            directory = args.jobs or Path(scratch)
            if not args.jobs:
                generate(directory)
            session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                       .config("spark.sql.catalogImplementation", "in-memory")
                       .config("spark.sql.warehouse.dir", scratch).getOrCreate())
            try:
                verify(session, directory)
            finally:
                session.stop()
