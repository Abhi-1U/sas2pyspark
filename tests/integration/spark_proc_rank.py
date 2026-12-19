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

"""Run native PROC RANK windows and an end-to-end Delta write in a private warehouse."""
import math
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local result=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_profile='minio-delta',spark_fidelity='idiomatic',
  schema_provider={src={{name='id',type='numeric'},{name='team',type='character',length=8},
    {name='score',type='numeric'},{name='cost',type='numeric'},{name='__sas_dense_1',type='numeric'}}}})
for _,d in ipairs(result.diagnostics) do io.stderr:write(d.code,' ',d.message,'\\n') end
assert(result.ok)
io.write(result.sql.statements[1].sql)
"""
ROWS = [(1, "A", 10, 2), (2, "B", 20, None), (3, "A ", 10, 3), (4, "A", 25, None),
        (5, "A", 40, 2), (6, "A", None, 4), (7, "B", 20, None), (8, "B", 5, None),
        (9, "B", 5, None), (10, None, 7, 3), (11, " ", 8, 3), (12, "C", None, 1)]


def compile_step(source, python=False, lazy=False):
    lua = LUA.replace("result.sql.statements[1].sql", "result.sql.python") if python else LUA
    if lazy:
        lua = lua.replace("dialect='pyspark',", "dialect='pyspark',spark_lazy_work=true,")
    code = subprocess.check_output(["lua", "-e", lua], input=source, cwd=ROOT, text=True)
    assert "sasrt_" not in code and "register_sql" not in code and "NTILE(" not in code
    if python:
        assert all(token not in code for token in ("spark.sql(", "F.expr(", ".selectExpr(")), code
    return code


def native_rank(spark, source, src):
    scope = {}
    exec(compile_step(source, python=True, lazy=True), scope)
    frames, _ = scope["run"](spark, inputs={"src": src})
    return frames["ranked"]


def reference(row, idx, method, ties, descending, by):
    def key(item):
        return (item[1] or "").rstrip(" ") if by else None

    x = row[idx]
    if x is None:
        return None
    values = [item[idx] for item in ROWS if key(item) == key(row) and item[idx] is not None]
    if ties == "DENSE":
        values = list(set(values))
    ordered = sorted(values, reverse=descending)
    points = [i for i, val in enumerate(ordered, 1) if val == x]
    pos = {"HIGH": max(points), "MEAN": sum(points)/len(points)}.get(ties, min(points))
    n = len(ordered)
    return {"": pos, "GROUPS=4": math.floor(4*pos/(n+1)), "FRACTION": pos/n,
            "PERCENT": 100*pos/n, "NPLUS1": pos/(n+1)}[method]


def verify(spark):
    src = spark.createDataFrame([(*row, 777) for row in ROWS], "id long,team string,score long,cost long,__sas_dense_1 long")
    src.createOrReplaceTempView("src")
    src_with_extra_column = src.select("*", src.id.alias("__sas_dense_1_"))
    cases = 0
    for method in ("", "GROUPS=4", "FRACTION", "PERCENT", "NPLUS1"):
        for option in ("", "LOW", "HIGH", "MEAN", "DENSE"):
            ties = option or ("MEAN" if method in ("", "GROUPS=4") else "HIGH")
            descending = option in ("DENSE", "MEAN")
            by = option != "LOW"
            source = f"""proc rank data=src out=ranked {method}
                {'ties='+option if option else ''} {'descending' if descending else ''};
                {'by team;' if by else ''} var score cost; ranks rs rc; run;"""
            df = native_rank(spark, source, src_with_extra_column if ties == "DENSE" else src)
            plan = df._jdf.queryExecution().executedPlan().toString()
            assert "Window" in plan and "Python" not in plan, plan
            results = sorted(df.collect(), key=lambda r: r.id)
            assert len(results) == len(ROWS)
            for row, actual in zip(ROWS, results):
                assert actual[:5] == (*row, 777), actual
                for idx, val in [(2, actual.rs), (3, actual.rc)]:
                    expected = reference(row, idx, method, ties, descending, by)
                    assert val == expected or (val is not None and expected is not None and
                                               math.isclose(val, expected)), (source,row,actual,expected)
            cases += 1

    original = native_rank(spark, "proc rank data=src out=ranked; var score; run;", src)
    assert original.columns == src.columns
    assert sorted(original.collect(), key=lambda r: r.id)[0].score == reference(ROWS[0],2,"","MEAN",False,False)
    all_vars = native_rank(spark, "proc rank data=src out=ranked descending; run;", src)
    assert all_vars.columns == src.columns and max(r.id for r in all_vars.collect()) == len(ROWS)
    percent = "proc rank data=src out=ranked percent; var score; run;"
    assert not native_rank(spark, percent, src.limit(0)).collect()
    with_nan = spark.createDataFrame([(1, "A", float("nan"), 1, 777), (2, "A", 10.0, 1, 777)],
                                     "id long,team string,score double,cost long,__sas_dense_1 long")
    with_nan.createOrReplaceTempView("src")
    expected = spark.sql(compile_step(percent)).orderBy("id").collect()
    assert native_rank(spark, percent, with_nan).orderBy("id").collect() == expected
    assert [r.score for r in expected] == [None, 100.0]
    src.createOrReplaceTempView("src")

    # Run the actual generated Python writer and read back through a downstream PROC SQL.
    program = """proc rank data=src out=ranked groups=4 ties=dense descending;
      by team; var score cost; ranks rs rc; run;
      proc sql; select id,rs,rc from ranked order by id; quit;"""
    scope = {}
    exec(compile_step(program, python=True), scope)
    result, = scope["run"](spark, partitions={})
    assert spark.sql("DESCRIBE DETAIL ranked").first().format == "delta"
    assert [tuple(r) for r in result.collect()] == [
        (row[0], *(reference(row, i, "GROUPS=4", "DENSE", True, True) for i in (2,3))) for row in ROWS]
    print("PROC RANK passed", cases, "method/tie combinations, schema, empty input and Delta readback")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", tmp)
                   .config("spark.sql.ansi.enabled", "true")
                   .config("spark.sql.shuffle.partitions", 2)
                   .config("spark.databricks.delta.snapshotPartitions", 2).getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session)
        finally:
            session.stop()
