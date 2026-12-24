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

"""Exercise ordered RETAIN transitions, queued IF conditions and conditional STOP."""
from pathlib import Path
from subprocess import check_output
from tempfile import TemporaryDirectory
from unittest.mock import patch
import argparse

PROGRAM = """
data history;
  set detail;
  by grp;
  length status $5;
  retain balance prior peak (10 . 0) age 0 status 'start';
  prior=balance;
  if first.grp then do;
    balance=10;
    peak=0;
    status='reset';
    age=0;
  end;
  if amount>0 then do;
    balance=balance+amount;
    status='plus';
  end;
  else if amount ne . then balance=balance*2+amount;
  age=age+1;
  peak=max(balance,peak);
  changed=balance-prior;
  if last.grp then final=balance;
run;
data queue;
  set detail;
  if lag(amount)>0 then flag=1; else flag=0;
  if amount>0 then do;
    if dif(amount)>0 then rising=1; else rising=0;
  end;
run;
data cutoff;
  set detail;
  if seq=4 then stop;
  before=seq;
run;
data lists;
  set detail;
  retain x1-x3 (2*1 -4) y z 7;
  x1=x1*2;
  x2=x1+x2;
  x3=x2+x3;
run;
data stacked;
  set detail(in=a where=(d>0) rename=(amount=d)) detail(in=b where=(d<0) rename=(amount=d)) end=done;
  original=a;
  reversed=b;
  finished=done;
  previous=lag(d);
  balance+d;
run;
data interleaved;
  set detail(where=(amount>0)) detail(where=(amount<0));
  by grp;
  previous=lag(amount);
  begin=first.grp;
  finish=last.grp;
run;
data tagged;
  set detail(in=a where=(d>0) rename=(amount=d)) detail(in=b where=(d<0) rename=(amount=d));
  original=a;
  reversed=b;
run;
"""
SCHEMA = """libname,memname,name,type,length,varnum
WORK,DETAIL,seq,numeric,8,1
WORK,DETAIL,grp,numeric,8,2
WORK,DETAIL,amount,numeric,8,3
"""


def generate(directory):
    directory.mkdir(exist_ok=True, parents=True)
    with TemporaryDirectory() as scratch:
        tmp = Path(scratch)
        (tmp / "program.sas").write_text(PROGRAM)
        (tmp / "schema.csv").write_text(SCHEMA)
        (tmp / "order.csv").write_text("dataset,sequence,sorted_by\nwork.detail,seq,grp\n")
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
    src = spark.createDataFrame(
        [(4., 2., -5.), (6., 2., 1.), (2., 1., -3.), (1., 1., 2.), (5., 2., 8.), (3., 1., None)],
        "seq double, grp double, amount double")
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

        def values(table, cols):
            return [tuple(s.rstrip() if isinstance(s, str) else s for s in row)
                    for row in work[table].orderBy("seq").select(*cols.split()).collect()]

        history = values("history", "seq balance prior peak age status changed final")
        assert history == [
            (1, 12, 10, 12, 1, "plus", 2, None), (2, 21, 12, 21, 2, "plus", 9, None),
            (3, 21, 21, 21, 3, "plus", 0, 21), (4, 15, 21, 15, 1, "reset", -6, None),
            (5, 23, 15, 23, 2, "plus", 8, None), (6, 24, 23, 24, 3, "plus", 1, 24),
        ], history
        queues = values("queue", "flag rising")
        assert queues == [(0, 0), (1, None), (0, None), (0, None), (0, 1), (1, 0)], queues
        assert values("cutoff", "before") == [(1,), (2,), (3,)]
        series = values("lists", "x1 x2 x3 y z")
        assert series == [(2, 3, -1, 7, 7), (4, 7, 6, 7, 7), (8, 15, 21, 7, 7),
                          (16, 31, 52, 7, 7), (32, 63, 115, 7, 7), (64, 127, 242, 7, 7)], series
        stacked = values("stacked", "seq d original reversed finished previous balance")
        assert stacked == [
            (1, 2, 1, 0, 0, None, 2), (2, -3, 0, 1, 0, 1, 8),
            (3, None, 0, 1, 0, -3, 8), (4, -5, 0, 1, 1, None, 3),
            (5, 8, 1, 0, 0, 2, 10), (6, 1, 1, 0, 0, 8, 11),
        ], stacked
        assert work["tagged"].columns == ["seq", "grp", "d", "original", "reversed"]
        assert values("tagged", "seq d original reversed") == [row[:4] for row in stacked]
        interleaved = values("interleaved", "seq previous begin finish")
        assert interleaved == [(1, None, 1, 0), (2, 2, 0, 0), (3, -3, 0, 1),
                               (4, 1, 0, 1), (5, None, 1, 0), (6, 8, 0, 0)], interleaved
        print(mode, "standalone sequential RETAIN, LAG/DIF, STOP and multi-input SET passed", flush=True)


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
