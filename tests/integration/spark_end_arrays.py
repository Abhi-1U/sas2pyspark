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

"""Compile and execute P1 SET and ARRAY cases, also on separate hosts."""
from pathlib import Path
from subprocess import check_output
from tempfile import TemporaryDirectory
from unittest.mock import patch
import argparse

PROGRAM = """
data terminal;
  set detail(where=(amount>0)) end=eof nobs=n;
  full_count=n;
  last_flag=eof;
  if seq ne 1;
run;
data trailer;
  set detail(drop=seq where=(amount>0)) end=last;
  if last then output;
run;
data empty;
  set detail end=eof;
  where amount>100;
  if eof;
run;
data matrix;
  set detail;
  if seq<=2;
  base=sum(of _numeric_);
  array grid[0:1, -1:0] m1-m4;
  do i=lbound(grid) to hbound(grid);
    do j=lbound(grid,2) to hbound(grid,2);
      grid[i,j]=10*i+j+2;
    end;
  end;
  width=dim(grid,2);
  total=sum(of grid[*]);
  mean_cell=mean(of m1-m4);
  call missing(grid[0,0]);
  max_cell=max(of m:);
  selected=grid{1,seq-2};
  array fixed(2) r1-r2 (5 9);
  factor=fixed[seq];
  array scratch[2] _temporary_ (0 10);
  scratch[1]=amount;
  if seq=1 then scratch[1]=scratch[1]+1;
  adjusted=sum(of scratch[*]);
  keep seq base width total mean_cell max_cell selected factor adjusted m1-m4;
run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,DETAIL,seq,numeric,8,1
WORK,DETAIL,amount,numeric,8,2
"""


def generate(directory):
    directory.mkdir(exist_ok=True, parents=True)
    with TemporaryDirectory() as scratch:
        tmp = Path(scratch)
        (tmp / "program.sas").write_text(PROGRAM)
        (tmp / "schema.csv").write_text(SCHEMA)
        (tmp / "order.csv").write_text("dataset,sequence\nwork.detail,seq\n")
        for mode in ("strict", "idiomatic"):
            flags = ["--spark-lazy-work", "--spark-native-inputs",
                     "--spark-row-number", "unique"] if mode == "idiomatic" else []
            code = check_output([
                "lua", "cli/sas2pyspark", "-i", tmp / "program.sas", "-s", tmp / "schema.csv",
                "--observation-order", tmp / "order.csv", "-t", "pyspark",
                "--spark-profile", "minio-delta", "--spark-fidelity", mode, *flags,
                "--collapse-special-missing", "--standalone", "--fail-on-incomplete", "-o", "-",
            ], cwd=Path(__file__).resolve().parents[2], text=True)
            assert not any(t in code for t in ("sas_runtime", "addPyFile", "mpmath", "openpyxl"))
            compile(code, mode, "exec")
            (directory / (mode + ".py")).write_text(code)


def verify(spark, directory=None):
    directory = directory or Path(__file__).parent
    src = spark.createDataFrame([(2., 5.), (1., 8.), (3., -1.)], "seq double, amount double")
    src.createOrReplaceTempView("detail")
    for mode in ("idiomatic", "strict"):
        scope = {}
        exec((directory / (mode + ".py")).read_text(), scope)
        if mode == "idiomatic":
            work, _ = scope["run"](spark, inputs={"detail": src})
        else:
            work = {}

            def collect(_session, frame, name, **_options):
                work[name.split(".")[-1]] = frame

            with patch.object(spark, "table", return_value=src), patch.object(scope["SasSession"], "write", collect):
                scope["run"](spark)
        rows = work["terminal"].collect()
        assert [tuple(row) for row in rows] == [(2, 5, 3, 1)], rows
        assert [tuple(row) for row in work["trailer"].collect()] == [(5,)]
        assert work["empty"].collect() == []
        rows = work["matrix"].orderBy("seq").collect()
        assert len(rows) == 2, rows
        for row in rows:
            assert row.base == (9 if row.seq == 1 else 7)
            assert row.factor == (5 if row.seq == 1 else 9)
            assert row.adjusted == (19 if row.seq == 1 else 15), row
            assert (row.m1, row.m2, row.m3, row.m4) == (1, None, 11, 12), row
            assert (row.width, row.total, row.mean_cell, row.max_cell) == (2, 26, 6.5, 12), row
            assert row.selected == (11 if row.seq == 1 else 12), row
        print(mode, "standalone END= and ARRAY checks passed")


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
            if not args.jobs:
                generate(Path(scratch))
            session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                       .config("spark.sql.catalogImplementation", "in-memory")
                       .config("spark.sql.warehouse.dir", scratch).getOrCreate())
            try:
                verify(session, args.jobs or Path(scratch))
            finally:
                session.stop()
