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

"""Collect the results of a standalone contents and comparison pipeline."""
from pathlib import Path
from runpy import run_path
from subprocess import run
from tempfile import TemporaryDirectory
from unittest.mock import patch

PROGRAM = """
proc contents data=ledger out=details varnum noprint; run;
proc contents data=ledger short; run;
proc compare base=ledger compare=copy; id seq; run;
proc compare base=ledger compare=copy out=diffs outall outnoequal
  method=absolute criterion=.01 noprint; id seq; var amount code; run;
proc compare base=ledger compare=copy out=positional; var amount; run;
proc compare base=ledger compare=copy out=grouped outbase outcomp outdif;
  by grp; id seq; var amount; with checked; run;
data checked; set diffs; if _type_='DIF'; run;
"""
SCHEMA = "libname,memname,name,type,length,varnum,label,format\n" + "".join(
    f"WORK,{table},{name},{kind},{width},{i},{label},{fmt}\n"
    for table in ("ledger", "copy")
    for i, (name, kind, width, label, fmt) in enumerate([
        ("seq", "numeric", 8, "", ""), ("grp", "numeric", 8, "", ""),
        ("amount", "numeric", 8, "Bill's total", "COMMA12.2"),
        ("code", "character", 3, "", ""), ("checked", "numeric", 8, "", "")], 1))


def generate(directory):
    directory.mkdir(exist_ok=True, parents=True)
    (directory/"check.sas").write_text(PROGRAM)
    (directory/"schema.csv").write_text(SCHEMA)
    (directory/"order.csv").write_text("dataset,sequence\nwork.ledger,seq\nwork.copy,seq\n")
    for mode in ("strict", "idiomatic"):
        flags = ["--spark-lazy-work", "--spark-native-inputs", "--spark-schema", "analytics",
                 "--spark-row-number", "unique", "--spark-rounding", "idiomatic"] if mode == "idiomatic" else []
        path = directory/(mode+".py")
        run(["lua", "cli/sas2pyspark", "-i", directory/"check.sas", "-s", directory/"schema.csv",
             "--observation-order", directory/"order.csv", "--target", "pyspark",
             "--standalone", "--fail-on-incomplete", "--spark-code-style", "clean", *flags,
             "--spark-fidelity", mode, "--retain-macros", "--spark-profile", "minio-delta",
             "--collapse-special-missing", "-o", path], cwd=Path(__file__).resolve().parents[2], check=True)
        code = path.read_text()
        compile(code, str(path), "exec")
        assert not any(dep in code for dep in ("sas_runtime", "addPyFile", "openpyxl", "mpmath"))


def verify(spark, directory):
    schema = "seq double, grp double, amount double, code string, checked double"
    base = spark.createDataFrame([(3., 1., 15., "DEF", 0.), (1., 1., 10., "A  ", 0.),
                                  (5., 2., None, None, 0.), (2., 1., 8., "ABC", 0.)], schema)
    comp = spark.createDataFrame([(2., 1., 9., "AXC", 4.), (1., 1., 10.001, "A", 10.),
                                  (4., 1., 16., "DEF", 0.), (5., 2., None, "", 1.)], schema)
    work, queries = run_path(str(directory/"idiomatic.py"))["run"](spark, inputs={"ledger":base, "copy":comp})
    check(work, queries, base)
    base.createOrReplaceTempView("ledger")
    comp.createOrReplaceTempView("copy")
    scope = run_path(str(directory/"strict.py"))
    work = {}

    def capture(_session, frame, name, **_options):
        work[name] = frame
        frame.createOrReplaceTempView(name)

    with patch.object(scope["SasSession"], "write", capture):
        queries = scope["run"](spark)
    check(work, queries, base)


def check(work, queries, base):
    meta = work["details"].orderBy("VARNUM").collect()
    assert [r.NAME for r in meta] == base.columns, meta
    assert all(r.NOBS == 4 and r.NVAR == 5 and r.MEMNAME == "LEDGER" for r in meta)
    assert (meta[3].TYPE, meta[3].LENGTH) == (2, 3)
    assert (meta[2].LABEL, meta[2].FORMAT, meta[2].FORMATL, meta[2].FORMATD) == ("Bill's total", "COMMA", 12, 2)
    assert [r.NAME for r in queries[0].collect()] == sorted(base.columns)
    assert len(queries) == 2 and {r.seq for r in queries[1].collect()} == {1,2,3,4,5}
    values = {(r.seq, r._TYPE_): r for r in work["diffs"].collect()}
    assert set(values) == {(2, "DIF"), (2, "BASE"), (2, "COMPARE"), (2, "PERCENT"),
                           (3, "BASE"), (4, "COMPARE")}, values
    assert values[2, "PERCENT"].amount == 12.5 and values[2, "DIF"].code == ".X."
    assert values[2, "DIF"]._OBS_ == 2 and work["checked"].first().amount == 1
    pos = work["positional"].orderBy("_OBS_").collect()
    assert len(pos) == 4 and pos[2].amount == 1 and pos[-1].amount is None, pos
    rows = work["grouped"].collect()
    assert {r._TYPE_: r._OBS_ for r in rows if r.grp == 2} == {"BASE": 4, "COMPARE": 4, "DIF": 1}
    grouped = {(r.grp, r.seq): (r._OBS_, r.amount) for r in rows if r._TYPE_ == "DIF"}
    assert grouped == {(1,1): (1,0), (1,2): (2,-4), (2,5): (1,None)}, grouped
    print("PASS CONTENTS and COMPARE reports, tolerances, character masks, ID, BY, VAR/WITH and positional rows")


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
