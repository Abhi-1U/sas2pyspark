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

"""Exercise the public runtime and the generated Delta job on Spark 3.5.1."""

import os
import runpy
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pyspark.sql import functions as F

from sas_runtime import SasSession, create_delta_session
from sas_runtime import functions as S


ROOT = Path(__file__).resolve().parents[2]


def verify_functions(spark):
    data = spark.createDataFrame([(None, 2.0), (3.0, 4.0)], "a double, b double")
    a, b = F.col("a"), F.col("b")
    assert [tuple(row) for row in data.select(S.sum(a, b), S.mean(a, b), S.nmiss(a, b)).collect()] == [
        (2.0, 2.0, 1), (7.0, 3.5, 0),
    ]

    actual = spark.range(1).select(
        S.sum(None, None), S.round(-1.005, 0.01), S.roundz(2.5),
        S.int(-2.9999999999999), S.intz(-2.9999999999999), S.floorz(1e25),
        S.ifn(None, 1, 2), S.ifn(None, 1, 2, None), S.sqrt(-1), S.exp(1000),
        S.index("éclair", "l"), S.compress("Order 527", "", "kd"),
        S.trim("  "), S.length("  "), S.lengthn("é "),
        S.catx("|", " A ", " ", "B "), S.mdy(1, 1, 60),
        S.mdy(2, 29, 1900), S.datepart(-0.5), S.timepart(-0.5), S.rounde(2.5000000000001),
        S.scan("alpha||beta|gamma", -2, "|"), S.countw("|beta||", "|", "m"),
        S.intnx("month", 12784, 5, "middle"), S.intnx("year.4", S.mdy(2, 21, 2026), 0),
        S.intck("month", S.mdy(1, 31, 2020), S.mdy(2, 28, 2020), "continuous"),
        S.intnx("dtmonth", S.dhms(S.mdy(1, 31, 2020), 12, 30, 5), 1, "same"),
    ).first()
    assert tuple(actual) == (
        None, -1.01, 2.0, -3.0, -2.0, 1e25, 2.0, None, None, None, 4,
        "527", " ", 1, 2, "A|B", 0.0, None, -1.0, 86399.5, 2.0, "beta", 4,
        12949.0, 23832.0, 0.0, 1898598605.0,
    ), actual

    def advance(state, item):
        return {"index": item, "balance": state["balance"] - item}

    initial = {"index": F.lit(0.0), "balance": F.lit(10.0)}
    rows = spark.range(1).select(
        S.do_rows(3, 1, -2, initial, advance, "index").alias("descending"),
        S.do_rows(3, 1, 1, initial, advance, "index").alias("empty"),
    ).first()
    assert [tuple(row) for row in rows.descending] == [(3.0, 7.0), (1.0, 6.0)]
    assert rows.empty == []


def compile_job(work):
    source = work / "program.sas"
    source.write_text("""data orders;
input id amount;
datalines;
1 10
2 20
;
run;
data rated;
set orders;
total=sum(amount, 2);
rounded=round(total, 5);
root=sqrt(amount);
run;
proc sql;
create table totals as select id, sum(total) as total, sign(sum(rounded)) as positive from rated group by id;
select id, total from totals order by id;
quit;
""")
    job = work / "generated.py"
    subprocess.run([
        "lua", str(ROOT / "cli/sas2pyspark"), "-t", "pyspark", "--spark-profile", "minio-delta",
        "-i", str(source), "-o", str(job),
    ], check=True)
    output = job.read_text()
    assert "SAS.sum(" in output and "SAS.round(" in output and "SAS.sqrt(" in output and "sas.write(" in output, output
    return runpy.run_path(str(job))["run"]


def verify_job(spark, run):
    layouts = {"default.orders": ["id"]}
    for _ in range(2):
        queries = run(spark, layouts)
        assert [tuple(row) for row in queries[0].collect()] == [(1.0, 12.0), (2.0, 22.0)]
    session = SasSession(spark, layouts)
    session.libname("staging", "default")
    orders = session.read("staging.orders")
    assert spark.sql("DESCRIBE DETAIL orders").first()["format"] == "delta"
    session.write(orders.filter(F.col("id") == 1), "staging.orders", mode="replace")
    assert [tuple(row) for row in session.read("orders").collect()] == [(1.0, 10.0)]
    session.write(orders.limit(0), "orders", mode="replace")
    assert session.read("orders").count() == 0


def main():
    with TemporaryDirectory() as directory:
        work = Path(directory)
        run = compile_job(work)
        minio = os.environ.get("SAS_RUNTIME_TEST_MINIO_ROOT")
        warehouse = f"{minio.rstrip('/')}/sas-runtime-test-{uuid4().hex}" if minio else (work / "warehouse").as_uri()
        os.environ["SAS_RUNTIME_WAREHOUSE"] = warehouse
        os.environ.pop("SAS_RUNTIME_METASTORE_URI", None)
        spark = create_delta_session()
        spark.sparkContext.setLogLevel("WARN")
        try:
            verify_functions(spark)
            verify_job(spark, run)
        finally:
            try:
                if minio:
                    jvm = spark.sparkContext._jvm
                    path = jvm.org.apache.hadoop.fs.Path(warehouse)
                    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
                    filesystem.delete(path, True)
            finally:
                spark.stop()


if __name__ == "__main__":
    main()
