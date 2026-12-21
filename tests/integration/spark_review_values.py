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


"""Check actual values, independent evaluations and input boundaries on Spark/Delta.

Default to a temporary warehouse. With --lakehouse, use an isolated, randomly
named database on the configured Docker Hive metastore and MinIO warehouse.
"""
import argparse
from collections import Counter
from subprocess import check_output
from tempfile import TemporaryDirectory
from uuid import uuid4

from pyspark.sql import SparkSession
from sas_runtime import create_delta_session


LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local cols={{name='id',type='numeric'},{name='x',type='numeric'},{name='y',type='numeric'}}
local opt={dialect='pyspark',spark_lazy_work=true,retain_macros=true,
  schema_provider={src=cols,src2=cols,["DB.rows_in"]=cols,
    keys={{name='id',type='numeric',semantic_kind='reference_id'}},
    short={{name='s',type='character',length=1}},wide={{name='s',type='character',length=12}}},
  observation_order={src={key='id',stable=true,unique=true,source='metadata',sorted_by={'id'}},
    src2={key='id',stable=true,unique=true,source='metadata',sorted_by={'id'}}}}
OPTIONS
local r=require('sas2pyspark').transpile(io.read('*a'),opt)
for _,d in ipairs(r.diagnostics) do if d.severity=='error' then error(d.code..' '..d.message) end end
assert(r.ok and r.sql.authoritative)
io.write(RESULT)
"""


def compile_job(source, native=True, *, db="default", sql_only=False):
    opts = "" if native else "opt.spark_native_inputs=false;opt.spark_arithmetic='strict';opt.spark_rounding='strict'"
    if sql_only:
        opts = "opt.spark_lazy_work=false;opt.spark_fidelity='strict'"
    lua = LUA.replace("DB", db).replace("OPTIONS", opts).replace(
        "RESULT", "r.sql.statements[1].sql" if sql_only else "r.sql.python")
    code = check_output(["lua", "-e", lua], input=source, text=True)
    if sql_only:
        return code
    scope = {}
    exec(compile(code, "review_values_job.py", "exec"), scope)
    return scope["run"]


MERGE = """
%let eligible=1;
data matched;
  merge src(keep=x id in=aa) src2(keep=y id in=bb);
  by id;
  if aa=&eligible.;
  val=&eligible.;
run;
"""
ARITHMETIC = """
data checked;
  set src;
  t=sum(x,y); m=missing(t);
  r=range(x,y); mr=missing(r);
  chain=sum(x,y,7); mean_xy=mean(x,y);
run;
"""
SUMMARY = """
proc sql;
  create table totals as select x,sum(y) as total,mean(y) as average from src group by x;
quit;
"""


def verify(spark):
    src = spark.createDataFrame([(1., 1., 10.), (2., 2., 20.), (3., 1., 30.)], "id double,x double,y double")
    src2 = spark.createDataFrame([(2., 4., 40.), (4., 5., 50.)], src.schema)
    overflow = spark.createDataFrame([(1., 1e308, 1e308), (2., 1e308, -1e308), (3., None, None),
                                      (4., None, 5.)], src.schema)
    totals = spark.createDataFrame([(1., 1., 1e308), (2., 1., 1e308), (3., 2., 8.)], src.schema)
    samples = spark.range(100).selectExpr("double(id) id", "double(id % 2) x", "0D y")
    drift = src.selectExpr("y", "id AS ID", "99 AS extra_private", "x")

    def check_values(frame):
        actual = frame.orderBy("id").select("t", "m", "r", "mr", "chain", "mean_xy").collect()
        assert actual == [(None, 1, 0, 0, None, None), (0, 0, None, 1, 7, 0),
                          (None, 1, None, 1, 7, None), (5, 0, 0, 0, 12, 5)], actual

    for native in (True, False):
        for predicate, expected in [("aa=&eligible.", ([4], [1, 2, 3])),
                                    ("&eligible.=aa and bb=1", ([4], [2]))]:
            # Exercise both the left-only and right-only join shortcuts.
            source = MERGE.replace("if aa=&eligible.", "if " + predicate)
            if "bb=1" in predicate:
                source = source.replace("eligible=1", "eligible=0")
            run = compile_job(source, native)
            for flag in (0, 1):
                work, _ = run(spark, inputs={"src": src, "src2": src2}, sas_eligible=flag)
                actual = work["matched"].orderBy("id").select("id", "val").collect()
                assert actual == [(key, flag) for key in expected[flag]], (predicate, flag, actual)
        print("MERGE parameter overrides passed", native)

        run = compile_job(ARITHMETIC, native)
        check_values(run(spark, inputs={"src": overflow})[0]["checked"])
        run = compile_job(SUMMARY, native)
        result = run(spark, inputs={"src": totals})[0]["totals"].orderBy("x").collect()
        assert result == [(1., None, None), (2., 8., 8.)], result
        print("SUM, RANGE, MEAN and grouped overflow passed", native)

        run = compile_job("""
          data samples; set src;
            u=rand('uniform'); v=rand('uniform'); saved=u;
            token=uuidgen(); other=uuidgen(); copy=token;
            if x then do; alt=uuidgen(); alt_copy=alt; end;
          run;""", native)
        result = run(spark, inputs={"src": samples})[0]["samples"].collect()
        assert len(result) == 100 and len({row.token for row in result}) == 100
        assert all(row.u == row.saved and row.token == row.copy and row.alt == row.alt_copy for row in result)
        assert all(row.token != row.other for row in result)
        assert any(row.u != row.v for row in result)
        print("Independent calls and assignment reuse passed", native)

        run = compile_job("""
          data copied; set src; run;
          data derived; set src; v=x+1;run;
          proc sql;
            create table star as select * from src;
            create table joined as select a.*, b.y as other from src a left join src2 b on a.id=b.id;
          quit;""", native)
        frames, _ = run(spark, inputs={"src": drift, "src2": src2})
        for name, extra in [("copied", []), ("derived", ["v"]), ("star", []), ("joined", ["other"])]:
            frame = frames[name]
            assert frame.columns == ["id", "x", "y"] + extra, (name, frame.columns)
            assert frame.orderBy("id").select("id", "x", "y").collect() == src.orderBy("id").collect()
        print("Declared schemas and SQL wildcards passed", native)

    run = compile_job("%let measure=x;data selected;set src;value=&measure.;run;")
    selected = run(spark, inputs={"src": drift}, sas_measure="y")[0]["selected"]
    assert selected.columns == ["id", "x", "y", "value"]
    assert selected.orderBy("id").collect() == [tuple(row) + (row.y,) for row in src.orderBy("id").collect()]

    overflow.createOrReplaceTempView("src")
    spark.sql(compile_job(ARITHMETIC, sql_only=True))
    check_values(spark.table("checked"))
    totals.createOrReplaceTempView("src")
    spark.sql(compile_job(SUMMARY, sql_only=True))
    assert spark.table("totals").orderBy("x").collect() == [(1., None, None), (2., 8., 8.)]
    print("Strict Spark SQL overflow passed")


def verify_lakehouse(spark):
    """Combine the failing operations against real Delta-managed test tables."""
    assert spark.conf.get("spark.sql.catalogImplementation") == "hive"
    assert spark.conf.get("spark.sql.warehouse.dir").startswith("s3a://")
    db = "sas_review_" + uuid4().hex[:12]
    spark.sql(f"CREATE DATABASE {db}")
    try:
        src = spark.createDataFrame([(1., 1., 10.), (2., 2., 20.), (3., 1., 30.)],
                                    "id double,x double,y double")
        src.selectExpr("*", "1 AS extra_private").write.format("delta").saveAsTable(db + ".rows_in")
        src2 = spark.createDataFrame([(2., 4., 40.), (4., 5., 50.)], src.schema)
        wide = spark.createDataFrame([("AB",), ("AC",), (" ",), (None,)], "s string")
        inputs = {"src": db+".rows_in", "src2": src2, "wide": wide,
                  "short": spark.createDataFrame([("A",)], "s string"),
                  "keys": spark.createDataFrame([(2**53+1,)], "id long")}
        run = compile_job(f"""
          data {db}.mixed; set src; run;
          proc sql;insert into {db}.mixed select * from src;quit;
        """, db=db)
        for _ in range(2):
            run(spark, inputs=inputs, append_run_id="test-replay")
            mixed = spark.table(db + ".mixed")
            assert mixed.columns == src.columns
            assert Counter(map(tuple, mixed.collect())) == Counter(map(tuple, src.collect()*2))
        info = spark.sql(f"DESCRIBE DETAIL {db}.mixed").first()
        assert info.format == "delta" and info.location.startswith("s3a://")
        print("Hive/MinIO Delta replay preserved all six rows", info.location)
        run = compile_job(MERGE + f"""
          data visits(keep=x total);set src;by x notsorted;
            if first.x then total=0;total+y;if last.x then output;run;
          data {db}.id_copy;set keys;do i=1 to 2;n=id;output;end;run;
          proc sql;
            create table united as select s from short union select s from wide;
            create table summary as select a.id as first,b.id as second,nmiss(b.x) as absent
              from src a full join src2 b on a.id=b.id group by a.id,b.id;
          quit;
          proc freq data=wide;tables s/out=freq;run;
          data before;set {db}.rows_in;run;
          proc sql;drop table {db}.rows_in;quit;
          data after;set before;run;
        """, db=db)
        inputs[db+".rows_in"] = db+".rows_in"
        work, _ = run(spark, inputs=inputs, sas_eligible=0)
        assert [row.id for row in work["matched"].collect()] == [4.]
        assert sorted(r.total for r in work["visits"].collect()) == [10., 20., 30.]
        assert [row.n for row in spark.table(db+".id_copy").collect()] == [2**53+1]*2
        assert sorted(r.s.rstrip() for r in work["united"].collect()) == ["", "A", "AB", "AC"]
        assert dict(work["summary"].dtypes)["absent"] == "double"
        assert sorted(r.absent for r in work["summary"].collect()) == [0., 0., 1., 1.]
        assert sorted(r.COUNT for r in work["freq"].collect()) == [1., 1., 2.]
        assert sorted(work["after"].collect()) == sorted(src.collect())
        assert not spark.catalog.tableExists(db+".rows_in")
        print("Hive/MinIO Delta combined regression passed")
    finally:
        spark.sql(f"DROP DATABASE {db} CASCADE")
        assert not spark.catalog.databaseExists(db)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse", action="store_true")
    mode = parser.parse_args()
    with TemporaryDirectory() as directory:
        if mode.lakehouse:
            session = create_delta_session()
        else:
            session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                       .config("spark.sql.catalogImplementation", "in-memory")
                       .config("spark.sql.warehouse.dir", directory)
                       .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        session.conf.set("spark.sql.ansi.enabled", "true")
        try:
            if mode.lakehouse:
                verify_lakehouse(session)
            else:
                verify(session)
        finally:
            session.stop()
