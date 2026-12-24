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


"""Run with PYTHONPATH=. python tests/integration/spark_merge_state.py."""
import runpy
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


def check(spark, folder):
    schema = folder / "schema.csv"
    order = folder / "order.csv"
    source = folder / "job.sas"
    output = folder / "job.py"
    schema.write_text("""libname,memname,name,type,length,varnum
WORK,A,id,numeric,8,1
WORK,A,seq,numeric,8,2
WORK,A,amount,numeric,8,3
WORK,B,id,numeric,8,1
WORK,B,seq,numeric,8,2
WORK,B,charge,numeric,8,3
WORK,B,note,character,4,4
""")

    def run(program, rows, unique=False):
        source.write_text(program)
        order.write_text("dataset,sequence,sorted_by,unique_by\nwork.a,seq,id,\n"
                         f"work.b,seq,id,{'id' if unique else ''}\n")
        subprocess.run(["lua", "cli/sas2pyspark", "-t", "pyspark", "-i", source, "-s", schema,
                        "--observation-order", order, "--spark-fidelity", "idiomatic",
                        "--spark-lazy-work", "--fail-on-incomplete", "-o", output], check=True)
        inputs = {"a": a, "b": spark.createDataFrame(rows, "id double, seq double, charge double, note string")}
        work, _ = runpy.run_path(str(output))["run"](spark, inputs=inputs)
        return work["out"].orderBy("id", "seq")

    a = spark.createDataFrame([
        (1., 1., 20.), (1., 2., 30.), (2., 5., 12.), (2., 4., 12.), (2., 3., 11.),
        (3., 6., 1.), (3., 7., 2.), (3., 8., 3.), (4., 9., 4.),
    ], ["id", "seq", "amount"])
    b = [(1., 1., 10., "init"), (2., 2., 20., "init"), (3., 5., None, "init"), (5., 6., 50., "init")]

    survivors = run("""
        proc sort data=a; by id descending amount; run;
        data a; set a; if amount>0; run;
        proc sort data=a out=out nodupkey equals; by id; run;
    """, b).select("id", "seq").collect()
    assert survivors == [(1., 2.), (2., 4.), (3., 8.), (4., 9.)], survivors

    merge = """
        data out; merge a(in=x) b(in=y drop=seq); by id;
          charge=charge+1;
          if amount=20 or amount=11 then note='seen';
        run;
    """
    # An unmatched input contributes missing. A fresh read of missing also
    # cancels the previous update. A right-only group still executes once.
    for unique, rows, expected in [
        (True, b, [11., 12., 21., 22., 23., None, None, None, None, 51.]),
        (False, b + [(2., 3., 40., "    "), (3., 4., 80., "init")],
         [11., 12., 21., 41., 42., 81., None, None, None, 51.]),
    ]:
        result = run(merge, rows, unique).select("charge", "note").collect()
        assert [row.charge for row in result] == expected, result
        notes = ["seen"] * 3 + (["seen"] if unique else ["    "]) * 2 + ["init"] * 3 + ["    ", "init"]
        assert [row.note for row in result] == notes, result


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.sql.warehouse.dir", tmp + "/warehouse").getOrCreate())
        try:
            check(session, Path(tmp))
        finally:
            session.stop()
