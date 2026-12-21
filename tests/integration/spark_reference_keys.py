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


"""Run with PYTHONPATH=. python tests/integration/spark_reference_keys.py."""
import runpy
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import LongType

from sas_runtime.dataframe import align_column_schema

SOURCE = """
data work.check;
  set work.test;
  format rn 11.;
  rn = _N_;
run;
data work.ref;
  set work.check;
  keep rn amount;
run;
proc sql;
  create table work.joined as
  select a.rn, a.id, b.amount as matched
  from work.check a left join work.ref b on a.rn=b.rn;
quit;
data work.merged;
  merge work.check(in=x) work.ref(rename=(amount=price));
  by rn;
  if x;
run;
"""


def check(spark, folder, explicit):
    source, schema, job = folder / "test.sas", folder / "schema.csv", folder / "job.py"
    source.write_text(SOURCE)
    schema.write_text("libname,memname,name,type,length,varnum\n"
                      "WORK,TEST,id,numeric,8,1\nWORK,TEST,amount,numeric,8,2\n")
    args = ["lua", "cli/sas2pyspark", "-i", source, "-s", schema, "-t", "pyspark",
            "--spark-profile", "generic", "--spark-fidelity", "idiomatic",
            "--spark-row-number", "unique", "-o", job]
    if explicit:
        args.append("--no-spark-native-inputs")
    subprocess.run(args, check=True)
    code = job.read_text()
    assert code.count("monotonically_increasing_id()") == 1 and "Window.orderBy" not in code
    run = runpy.run_path(str(job))["run"]
    if explicit:
        # Exercise adjacent large keys without creating a million Spark partitions.
        original = F.monotonically_increasing_id
        with patch.object(F, "monotonically_increasing_id", lambda: original() + F.lit(2**53)):
            run(spark)
    else:
        run(spark)

    def read(name):
        frame = spark.table("work." + name)
        assert isinstance(frame.schema["rn"].dataType, LongType), frame.schema
        return frame

    base = read("check")
    expected = sorted(tuple(r) for r in base.select("rn", "id", "amount").collect())
    assert len(set(r[0] for r in expected)) == len(expected) == 32
    if explicit:
        assert min(r[0] for r in expected) > 2**53
    for name, value in [("joined", "matched"), ("merged", "price")]:
        actual = read(name).select("rn", "id", value).collect()
        assert sorted(tuple(r) for r in actual) == expected
    aligned = align_column_schema([read("ref"), read("ref")], longs=["rn"], numeric=["amount"])
    assert isinstance(aligned.schema["rn"].dataType, LongType)
    for name in ("check", "ref", "merged", "joined"):
        spark.sql("DROP TABLE work." + name)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.sql.warehouse.dir", tmp + "/warehouse").getOrCreate())
        try:
            session.sql("CREATE DATABASE work")
            session.range(32).selectExpr("double(id) id", "double(id * 10) amount").repartition(
                4).write.saveAsTable("work.test")
            for cast_inputs in (False, True):
                check(session, Path(tmp), cast_inputs)
        finally:
            session.stop()
