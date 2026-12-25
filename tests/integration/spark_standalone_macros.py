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

"""Exercise standalone macro expansion and runtime bindings on Spark 3.5."""
import ast
from pathlib import Path
from runpy import run_path
from subprocess import run
from tempfile import TemporaryDirectory

COMPILER = Path(__file__).resolve().parents[2] / "cli/sas2pyspark"
PRELUDE = """%global cap;
%let cap=%sysevalf(2.5 * 2);
%let period=%sysfunc(intnx(month,'31jan2024'd,1,end),date9.);
%let region=%upcase(north);
%let split=%str(, );
%include 'nested.sas';
"""
PROGRAM = """
%include "rules/defaults.sas";
data _null_;
  set txn_raw;
  call symputx('last_id',txn_id);
  call symputx('last_type',type,'G');
run;
data _null_;
  set txn_raw end=done;
  if done then call symputx('final_amt',amount);
run;
data want;
  length last $15 description $40;
  val=&last_id;
  last="T-&last_type.";
  tail=&final_amt.;
  description="&region.&split.&period.&suffix.";
run;
proc sql noprint;
  select distinct type into :codes separated by ',' from txn_raw order by type;
  select txn_id into :var1-:var3 from txn_raw order by txn_id;
  select txn_id into :ids separated by ',' from txn_raw where amount>&cap. order by txn_id;
  select max(amount) into :m from txn_raw;
  create table sqlmatch as select txn_id from txn_raw where txn_id in (&ids.) and amount<=&m.;
  select type into :name trimmed from txn_raw where txn_id=2 order by txn_id;
quit;
data picked;
  set txn_raw;
  length code $20 labels $40 first_code $9;
  code="&codes";
  labels="&var1 &var2 &var3";
  first_code="&name.";
  if txn_id in (&ids);
run;
"""
EDGE_CASES = {
    "short_range": ("""proc sql noprint;
      select txn_id into :key1-:key9 from txn_raw order by txn_id;
      quit; data got; x=&key4.; run;""", "did not assign &KEY4"),
    "no_capture": ("""data _null_; set txn_raw; if amount>1000 then call symputx('v',txn_id); run;
      data got; x=&v.; run;""", "No observation reached CALL SYMPUTX"),
    "no_scalar": ("""proc sql noprint;
      select txn_id into :single from txn_raw where amount>1000 order by txn_id;
      quit; data got; x=&single.; run;""", "returned no rows"),
    "empty_list": ("""
      proc sql noprint;
      select txn_id into :ids separated by ',' from txn_raw where amount>1000 order by txn_id;
      select txn_id into :key1-:key99 from txn_raw order by txn_id;
      quit;
      data chosen; set txn_raw; if txn_id in (&ids.); run;
      data got; x=&key3; text="&ids."; run;
      """, None),
}
SCHEMA = """libname,memname,name,type,length,varnum
WORK,TXN_RAW,txn_id,numeric,8,1
WORK,TXN_RAW,type,character,3,2
WORK,TXN_RAW,amount,numeric,8,3
"""


def prepare(directory):
    rules = directory / "rules"
    rules.mkdir(exist_ok=True)
    (rules / "defaults.sas").write_text(PRELUDE)
    (rules / "nested.sas").write_text("%let suffix=!;")
    (directory / "order.csv").write_text("dataset,sequence\nwork.txn_raw,txn_id\n")
    (directory / "schema.csv").write_text(SCHEMA)
    for name, (sas, _) in {"job": (PROGRAM, None), **EDGE_CASES}.items():
        target = directory / f"{name}.py"
        program = directory / f"{name}.sas"
        program.write_text(sas)
        run(["lua", COMPILER, "--input", program, "--schema", directory / "schema.csv",
             "--target", "pyspark", "--standalone", "--retain-macros", "--spark-lazy-work",
             "--spark-profile", "minio-delta", "--spark-code-style", "clean",
             "--spark-fidelity", "idiomatic", "--spark-native-inputs", "--spark-rounding", "idiomatic",
             "--spark-row-number", "unique", "--spark-schema", "analytics", "--collapse-special-missing",
             "--observation-order", directory / "order.csv", "--output", target], check=True)
        source = target.read_text()
        tree = ast.parse(source)
        assert "sas_runtime" not in source
        assert not any(isinstance(node, ast.Raise) and "NotImplementedError" in ast.unparse(node)
                       for node in ast.walk(tree))
    return directory / "job.py"


def verify(spark, job=None):
    if job is None:
        job = Path(__file__).with_name("job.py")
    source = spark.createDataFrame([(3., "BBB", 8.), (1., "AAA", 1.), (2., "O'X", 6.)],
                                   "txn_id double, type string, amount double")
    work, queries = run_path(str(job))["run"](spark, inputs={"txn_raw": source})
    assert not queries
    want = work["want"].first()
    assert (want.val, want.last.rstrip(), want.tail, want.description.rstrip()) == (
        3., "T-BBB", 8., "NORTH, 29FEB2024!"), want
    assert sorted(r.txn_id for r in work["sqlmatch"].collect()) == [2., 3.]
    picked = work["picked"].orderBy("txn_id").collect()
    assert [r.txn_id for r in picked] == [2., 3.], picked
    for row in picked:
        assert (row.code.rstrip(), row.labels.rstrip(), row.first_code.rstrip()) == (
            "AAA,BBB,O'X", "1 2 3", "O'X"), row
    for name, (_, expected) in EDGE_CASES.items():
        try:
            work, _ = run_path(str(job.with_name(name + ".py")))["run"](spark, inputs={"txn_raw": source})
        except ValueError as issue:
            assert expected and expected in str(issue), (name, issue)
        else:
            assert not expected, name
            assert work["chosen"].count() == 0
            first = work["got"].first()
            # Returned WORK frames map all-blank SAS strings to Spark null.
            assert first.x == 3 and first.text is None, first
    print("PASS standalone macro functions, nested includes, SYMPUTX, lists, ranges and empty inputs")


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[2]").appName("Standalone macro checks").getOrCreate()
    try:
        with TemporaryDirectory() as folder:
            verify(spark, prepare(Path(folder)))
    finally:
        spark.stop()
