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


"""Run with PYTHONPATH=. python tests/integration/spark_sequential_merge.py."""
import runpy
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


def generate(folder, name, clause="", ordered=True, third=False):
    source = folder / "merge.sas"
    schema = folder / "schema.csv"
    order = folder / "order.csv"
    output = folder / (name + ".py")
    source.write_text(f"""data {name};
    merge a(in=x drop=seq) b(in=y drop=seq) {"c(in=z drop=seq)" if third else ""};
    by id;
    {clause}
    has_a=x; has_b=y;
    run;""")
    schema.write_text("""libname,memname,name,type,length,varnum
WORK,A,id,numeric,8,1
WORK,A,seq,numeric,8,2
WORK,A,status,character,4,3
WORK,A,amount,numeric,8,4
WORK,A,a_only,numeric,8,5
WORK,B,id,numeric,8,1
WORK,B,seq,numeric,8,2
WORK,B,status,character,6,3
WORK,B,amount,numeric,8,4
WORK,B,b_only,numeric,8,5
WORK,C,id,numeric,8,1
WORK,C,seq,numeric,8,2
WORK,C,amount,numeric,8,3
""")
    order.write_text("dataset,sequence,sorted_by\nwork.a,seq,id\nwork.b,seq,id\nwork.c,seq,id\n")
    args = ["lua", "cli/sas2pyspark", "-i", source, "-s", schema, "-t", "pyspark",
            "--spark-profile", "generic", "--spark-fidelity", "idiomatic", "-o", output]
    if ordered:
        args.extend(["--observation-order", order])
    subprocess.run(args, check=True)
    job = output.read_text()
    assert "spark.sql(" not in job and ".rdd" not in job and "udf(" not in job
    return runpy.run_path(str(output))["run"]


def check(spark, folder):
    a = [(1., 3., "A3", 3., 13.), (1., 1., "A1", 1., 11.), (1., 2., "A2", 2., 12.),
         (2., 4., "A4", 4., 14.), (3., 5., "A5", 5., 15.), (None, 6., "A6", 6., 16.)]
    b = [(1., 2., "B2", 20., 22.), (1., 1., "LONGER", None, 21.),
         (2., 3., "B3", 30., 23.), (2., 4., "", 40., 24.), (4., 5., "B5", 50., 25.),
         (None, 6., "B6", 60., 26.)]

    def inputs(left, right):
        for name, data in [("a", left), ("b", right)]:
            spark.createDataFrame(data, ["id", "seq", "status", "amount", name + "_only"]
                                  ).createOrReplaceTempView(name)

    inputs(a, b)
    expected = [
        (None, "B6  ", 60., 16., 26., 1., 1.),
        (1., "LONG", None, 11., 21., 1., 1.),
        (1., "B2  ", 20., 12., 22., 1., 1.),
        (1., "A3", 3., 13., 22., 1., 1.),
        (2., "B3  ", 30., 14., 23., 1., 1.),
        (2., "    ", 40., 14., 24., 1., 1.),
        (3., "A5", 5., 15., None, 1., 0.),
        (4., "B5  ", 50., None, 25., 0., 1.),
    ]
    for name, clause, wanted in [("all_rows", "", expected), ("left_rows", "if x;", expected[:-1])]:
        generate(folder, name, clause)(spark)
        actual = spark.table(name).orderBy("id", "a_only", "b_only").collect()
        assert actual == wanted, actual

    generate(folder, "boundaries", "start=first.id; finish=last.id;")(spark)
    limits = spark.table("boundaries").filter("id = 1").orderBy("a_only").select("start", "finish")
    assert limits.collect() == [(1., 0.), (0., 0.), (0., 1.)]

    spark.createDataFrame([(1., 1., 100.), (2., 2., None), (2., 3., 200.), (2., 4., 300.)],
                          ["id", "seq", "amount"]).createOrReplaceTempView("c")
    generate(folder, "triple", "has_c=z;", third=True)(spark)
    result = spark.table("triple").filter("id = 2").select("amount", "status", "b_only", "has_c")
    assert set(result.collect()) == {(None, "B3  ", 23., 1.), (200., "    ", 24., 1.),
                                     (300., "    ", 24., 1.)}

    inputs(a[-2:], b[-2:])
    generate(folder, "single_rows", ordered=False)(spark)
    actual = spark.table("single_rows").orderBy("id").collect()
    assert actual == [expected[0], *expected[-2:]], actual

    inputs(a, b)
    try:
        generate(folder, "unordered", ordered=False)(spark)
    except Exception as exc:
        assert "Repeated MERGE BY keys" in str(exc), exc
        assert "--observation-order order.csv" in str(exc) and "Recompile the SAS source" in str(exc), exc
    else:
        raise AssertionError("Unordered repeats must not silently multiply rows")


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
