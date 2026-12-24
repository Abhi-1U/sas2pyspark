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

"""Exercise distributed DATA step hash lookups without an installed runtime."""
from pathlib import Path
from runpy import run_path
from subprocess import run
from tempfile import TemporaryDirectory
from unittest.mock import patch

PROGRAM = """
data enriched;
  length label $8;
  if _n_=1 then do;
    declare hash h(dataset:"rates");
    h.defineKey("code","bucket");
    h.defineData("label","rate");
    h.defineDone();
    call missing(label,rate);
  end;
  set events;
  label='unknown';
  rc=h.find();
  if h.check()=0 then hit=1; else hit=0;
  amount=rate*qty;
run;
data found;
  if 0 then set rates(keep=label);
  if _n_ eq 1 then do;
    dcl hash latest(dataset:'rates', duplicate:'replace');
    latest.defineKey('code','bucket');
    latest.defineData('label');
    latest.defineDone();
  end;
  set events;
  call missing(label);
  if latest.find(key:code,key:bucket)=0;
  keep seq label;
run;
data tested;
  if _n_=1 then do;
    declare hash h(dataset:'rates');
    h.defineKey('code','bucket');
    h.defineData('label');
    h.defineDone();
  end;
  set events;
  label='unchange';
  check_rc=h.check();
run;
"""
PIPELINE = """
data balances;
  set enriched;
  retain balance opening (0 0);
  opening=balance;
  balance=sum(opening, amount);
run;
proc means data=balances nway;
  class hit;
  var balance;
  weight qty;
  output out=metrics mean=weighted p90=tail;
run;
proc freq data=balances order=freq; tables hit / out=counts outcum; run;
proc contents data=metrics out=descriptor(keep=name varnum nobs); run;
proc compare base=metrics compare=expected out=errors outbase outcomp outdif
    outnoequal method=absolute criterion=1e-8;
  id hit;
  var weighted tail;
run;
"""

GUARDS = """
data lookup;
  if _n_=1 then do;
    declare hash h(dataset:"rates");
    h.definekey('code');
    h.definedata('rate');
    h.definedone();
  end;
  set events;
  rc=h.find();
run;
proc compare base=events compare=events out=dups outnoequal; id code; run;
"""

SCHEMA = """libname,memname,name,type,length,varnum
WORK,EVENTS,seq,numeric,8,1
WORK,EVENTS,code,character,3,2
WORK,EVENTS,bucket,numeric,8,3
WORK,EVENTS,qty,numeric,8,4
WORK,RATES,id,numeric,8,1
WORK,RATES,code,character,3,2
WORK,RATES,bucket,numeric,8,3
WORK,RATES,label,character,8,4
WORK,RATES,rate,numeric,8,5
WORK,EXPECTED,hit,numeric,8,1
WORK,EXPECTED,weighted,numeric,8,2
WORK,EXPECTED,tail,numeric,8,3
"""


def generate(directory):
    directory.mkdir(exist_ok=True, parents=True)
    (directory/"schema.csv").write_text(SCHEMA)
    (directory/"order.csv").write_text("dataset,sequence\nwork.rates,id\nwork.events,seq\n")
    for mode, name, source in (("strict","strict",PROGRAM), ("idiomatic","idiomatic",PROGRAM+PIPELINE),
                               ("idiomatic","guards",GUARDS)):
        (directory/(name+".sas")).write_text(source)
        flags = ["--spark-lazy-work", "--spark-native-inputs", "--spark-row-number", "unique",
                 "--spark-rounding", "idiomatic"] if mode == "idiomatic" else []
        if name != "guards":
            flags += ["--observation-order", directory/"order.csv"]
        path = directory/(name+".py")
        run(["lua", "cli/sas2pyspark", "-i", directory/(name+".sas"), "-s", directory/"schema.csv",
             "--target", "pyspark",
             "--standalone", "--fail-on-incomplete", "--spark-code-style", "clean", *flags,
             "--spark-fidelity", mode, "--retain-macros", "--spark-profile", "minio-delta",
             "--collapse-special-missing", "-o", path], cwd=Path(__file__).resolve().parents[2], check=True)
        code = path.read_text()
        compile(code, str(path), "exec")
        assert not any(dep in code for dep in ("sas_runtime", "addPyFile", "openpyxl", "mpmath", ".collect("))


def verify(spark, directory):
    events = spark.createDataFrame([(1., "Z", 2., 12.), (2., "B", 1., 5.), (3., "X", 2., 4.),
                                    (4., "Z  ", 2., 7.)], "seq double, code string, bucket double, qty double")
    rates = spark.createDataFrame([(9., "Z", 2., "late", 20.), (2., "Z  ", 2., "early", 1.5),
                                   (1., "B", 1., "other", 2.), (5., "Z", 1., "unused", 8.)],
                                  "id double, code string, bucket double, label string, rate double")
    events.createOrReplaceTempView("events")
    rates.createOrReplaceTempView("rates")
    for mode in ("strict", "idiomatic"):
        scope = run_path(str(directory/(mode+".py")))
        if mode == "idiomatic":
            expected = spark.createDataFrame([(0., 28., 28.), (1., (18*12 + 28*5 + 38.5*7)/24, 38.5)],
                                             "hit double, weighted double, tail double")
            work, _ = scope["run"](spark, inputs={"events":events, "rates":rates, "expected":expected})
            assert [r.opening for r in work["balances"].orderBy("seq").collect()] == [0, 18, 28, 28]
            assert [(r.hit, r.COUNT, r.CUM_FREQ) for r in work["counts"].collect()] == [(1, 3, 3), (0, 1, 4)]
            assert {r.NAME for r in work["descriptor"].collect() if r.NOBS == 2} == {
                "hit", "_TYPE_", "_FREQ_", "weighted", "tail"}
            assert work["errors"].collect() == []
            print("PASS combined hash, RETAIN, weighted means, percentiles, FREQ and validation")
        else:
            work = {}

            def collect(_session, frame, name, **_options):
                work[name.split(".")[-1]] = frame

            with patch.object(scope["SasSession"], "write", collect):
                scope["run"](spark)
        rows = work["enriched"].orderBy("seq").collect()
        assert [(r.label.rstrip(), r.rc, r.hit, r.amount) for r in rows] == [
            ("early", 0, 1, 18), ("other", 0, 1, 10), ("unknown", 1, 0, None), ("early", 0, 1, 10.5)], rows
        assert not any(c.startswith("__sas_") for c in work["enriched"].columns)
        assert [(r.seq, r.label.rstrip()) for r in work["found"].orderBy("seq").collect()] == [
            (1, "late"), (2, "other"), (4, "late")]
        assert [(r.label.rstrip(), r.check_rc) for r in work["tested"].orderBy("seq").collect()] == [
            ("unchange", n) for n in (0, 0, 1, 0)]
        print("PASS", mode, "standalone composite hash keys, FIND, CHECK, misses and duplicate policy")
    work, _ = run_path(str(directory/"guards.py"))["run"](spark, inputs={"events":events, "rates":rates})
    for name, message in (("lookup", "Duplicate hash key"), ("dups", "PROC COMPARE requires unique ID")):
        try:
            work[name].collect()
        except Exception as err:
            assert message in str(err), str(err)[:300]
        else:
            raise AssertionError("Silent duplicate in " + name)
    print("PASS runtime rejection of ambiguous hash keys and comparison IDs")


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
