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

"""Generate and execute standalone time-series jobs against partitioned inputs."""
import argparse
import math
from pathlib import Path
from subprocess import check_output
from tempfile import TemporaryDirectory
from unittest.mock import patch


SOURCE = """
proc timeseries data=src out=monthly;
  by grp;
  id month_date interval=month accumulate=total setmissing=0;
  var amount;
run;
proc expand data=src out=rolling method=none;
  by grp;
  id day;
  convert amount=avg3 / transformout=(movave 3);
  convert amount=difference / transformout=(dif);
  convert sparse=raw;
run;
proc expand data=src out=filled;
  by grp;
  id day;
  convert sparse=fit;
  convert sparse=avg2 / transformout=(movave 2);
run;
proc esm data=src out=pred lead=2;
  by grp;
  id day interval=day;
  forecast amount / model=simple;
run;
proc arima data=src;
  by grp;
  identify var=amount nlag=2;
run;
proc arima data=src;
  by grp;
  identify var=sparse nlag=2;
run;
proc arima data=src;
  by grp;
  identify var=amount;
  estimate p=1 method=cls;
  forecast id=day interval=day lead=2 out=proj;
run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,SRC,grp,character,3,1
WORK,SRC,seq,numeric,8,2
WORK,SRC,day,numeric,8,3
WORK,SRC,month_date,numeric,8,4
WORK,SRC,amount,numeric,8,5
WORK,SRC,sparse,numeric,8,6
"""


def generate(directory: Path):
    directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as folder:
        sas, schema, order = (Path(folder) / name for name in ("series.sas", "schema.csv", "order.csv"))
        sas.write_text(SOURCE)
        schema.write_text(SCHEMA)
        order.write_text("dataset,sequence\nwork.src,seq\n")
        for mode in ("strict", "idiomatic"):
            flags = ["--spark-lazy-work", "--spark-native-inputs"] if mode == "idiomatic" else []
            code = check_output([
                "lua", "cli/sas2pyspark", "--input", sas, "--schema", schema,
                "--target", "pyspark", "--spark-profile", "minio-delta", "--spark-code-style", "clean",
                "--spark-fidelity", mode, "--standalone", "--fail-on-incomplete", "--observation-order", order,
                "--collapse-special-missing", *flags, "--output", "-",
            ], text=True, cwd=Path(__file__).resolve().parents[2])
            compile(code, mode, "exec")
            assert not any(t in code for t in ("sas_runtime", "addPyFile", "openpyxl", "mpmath", "import numpy"))
            (directory / (mode + ".py")).write_text(code)


def verify(spark, directory: Path):
    days = [0., 1., 60., 61., 90., 92.]  # 1960-01 to 1960-04 with no observations in February
    sparse = [[0., 1., None, 27., 64., 125.], [None, 1., None, 9., 16., None]]
    src = spark.createDataFrame([
        (grp, float(6 * g + i), float(i), date, float(12 - 2 * i if g else i + 1), sparse[g][i])
        for g, grp in enumerate(("A", "B")) for i, date in enumerate(days)
    ], "grp string, seq double, day double, month_date double, amount double, sparse double").repartition(2)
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
        monthly = work["monthly"].orderBy("grp", "month_date").collect()
        assert [r.month_date for r in monthly] == [0, 31, 60, 91] * 2, monthly
        assert [r.amount for r in monthly] == [3, 0, 12, 6, 22, 0, 18, 2], monthly
        rolling = work["rolling"].orderBy("grp", "day").collect()
        assert [r.avg3 for r in rolling] == [1, 1.5, 2, 3, 4, 5, 12, 11, 10, 8, 6, 4], rolling
        assert [r.difference for r in rolling] == [None] + [1] * 5 + [None] + [-2] * 5, rolling
        assert [r.seq for r in rolling] == list(range(12))
        assert [r.raw for r in rolling] == sparse[0] + sparse[1]
        filled = work["filled"].orderBy("grp", "day").collect()
        assert [r.sparse for r in filled] == sparse[0] + sparse[1]
        assert math.isclose(filled[2].fit, 8.) and math.isclose(filled[2].avg2, 4.5), filled
        assert filled[6].fit is None and math.isclose(filled[8].fit, 4.) and filled[-1].fit is None, filled
        pred = work["pred"].orderBy("grp", "day").collect()
        assert [r.day for r in pred] == list(range(8)) * 2, pred
        assert [r.amount for r in pred] == [1, 2, 3, 4, 5, 6, 6, 6, 12, 10, 8, 6, 4, 2, 2, 2], pred
        assert len(reports) == 2
        acf = reports[0].orderBy("grp", "LAG").collect()
        assert len(acf) == 6 and math.isclose(acf[0].COV, 17.5 / 6), acf
        for row in (acf[1], acf[4]):
            assert math.isclose(row.CORR, .5) and math.isclose(row.PARTCORR, .5), row
        pairs = reports[1].orderBy("grp", "LAG").collect()
        variance = sum((v - 43.4) ** 2 for v in sparse[0] if v is not None) / 5
        lag1 = (43.4 * 42.4 - 16.4 * 20.6 + 20.6 * 81.6) / 3
        assert math.isclose(pairs[0].COV, variance) and math.isclose(pairs[1].CORR, lag1 / variance), pairs
        assert math.isclose(pairs[4].COV, (9 - 26 / 3) * (16 - 26 / 3)), pairs
        proj = work["proj"].orderBy("grp", "day").collect()
        assert len(proj) == 16 and proj[0].FORECAST is None and proj[8].FORECAST is None, proj
        for row, want in zip(proj[6:8] + proj[14:], [7, 8, 0, -2]):
            assert row.amount is None and row.RESIDUAL is None and math.isclose(row.FORECAST, want, abs_tol=1e-10), row
            assert row.L95 <= row.FORECAST <= row.U95
        print(mode, "standalone calendars, windows, smoothing, autocorrelation and AR forecasts passed", flush=True)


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
