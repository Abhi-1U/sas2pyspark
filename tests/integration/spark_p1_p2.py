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

"""Run the idiomatic roadmap regressions in the Spark/Delta integration environment."""
import math
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = r"""
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local columns={{name='id',type='numeric'},{name='seq',type='numeric'},
  {name='amount',type='numeric'},{name='code',type='character',length=8}}
local r=require('sas2pyspark').transpile(io.read('*a'), {
  dialect='pyspark',spark_lazy_work=os.getenv("SAS_TEST_PROFILE")=='lazy',spark_fidelity='idiomatic',
  spark_profile=os.getenv("SAS_TEST_PROFILE")=='generic' and 'generic' or 'minio-delta',
  schema_provider={src=columns,base=columns,['default.base']=columns,generic_base=columns,
    lookup={{name='id',type='numeric'},{name='tag',type='character',length=8}},
    extra={{name='id',type='numeric'}}},
  observation_order={src={key='seq',stable=true,unique=true,source='metadata',sorted_by={'id'}},
    lookup={unique_by={'id'},sorted_by={'id'}}}
})
for _,d in ipairs(r.diagnostics) do io.stderr:write(d.code,' ',d.message,'\n') end
assert(r.ok)
io.write(r.sql.python)
"""


def compile_job(source, mode="lazy"):
    code = subprocess.check_output(["lua", "-e", LUA], input=source, text=True, cwd=ROOT,
                                   env=dict(os.environ, SAS_TEST_PROFILE=mode))
    assert all(token not in code for token in ("spark.sql(", "F.expr(", ".selectExpr(")), code
    scope = {}
    exec(compile(code, "generated.py", "exec"), scope)
    return scope["run"]


def verify_data_steps(spark, src, lookup):
    source = """
    data retained; set src; retain last_amount 9; retain last_code 'seed';
      if id in (2,3) then last_amount=amount;
      if id in (2,3) then last_code=code;
    run;
    data merged; merge src(where=(amount>=10)) lookup(in=found); by id;
      boundary=first.id; previous=lag(amount); matched=found;
    run;
    data arrays; set src;
      array numbers[-1:0] id amount;
      previous=numbers[-0.9-mod(seq,2)];
      do i=-1 to 0; numbers[i]=i; end;
    run;
    data loops; set src;
      do i=1 to 2;
        output;
        do j=1 to i;
          snapshot_code=code;
          if j=1 then output;
        end;
      end;
    run;
    data odd even; set src;
      do i=1 to 2;
        if i=1 then output odd;
        else output even;
      end;
    run;
    """
    frames, _ = compile_job(source)(spark, inputs={"src": src, "lookup": lookup})
    carried = frames["retained"].orderBy("seq").collect()
    assert [r.last_amount for r in carried] == [9, None, 10, 10]
    assert [(r.last_code or "").strip() for r in carried] == ["seed", "", "", ""]
    merged = frames["merged"].orderBy("id").collect()
    assert [(r.id, r.boundary, r.previous, r.matched) for r in merged] == [
        (1, 1, None, 1), (3, 1, 10, 0), (4, 1, 10, 1)
    ]
    arrays = frames["arrays"].orderBy("seq").collect()
    assert [(r.id, r.amount, r.previous) for r in arrays] == [
        (-1, 0, 1), (-1, 0, None), (-1, 0, 3), (-1, 0, 30)
    ]
    assert frames["loops"].count() == 16
    assert sorted(r.i for r in frames["odd"].collect()) == [1] * 4
    assert sorted(r.i for r in frames["even"].collect()) == [2] * 4

    check = compile_job("data dst;set src;array a[2] id amount;x=a[seq];run;")
    try:
        check(spark, inputs={"src": src})[0]["dst"].collect()
    except Exception as error:
        assert "SAS array subscript out of range" in str(error), error
    else:
        raise AssertionError("Out-of-range subscript accepted")


def verify_expressions(spark, src):
    source = """
    proc format;
      value $label 'A'='first' 'B'-'C'='second' other='other';
      value band low-<10='low' 10-<30='mid' 30-high='high' .='missing';
    run;
    proc sql;
      create table stats as select nmiss(amount) as n, nmiss(code) as nc,
        nmiss(distinct code) as nd, std(distinct amount) as sd,
        var(distinct amount) as v, median(distinct amount) as m from src;
      create table remerged as select id, std(distinct amount) as sd,
        var(distinct amount) as v, median(distinct amount) as m from src;
      create table labels as select id,put(code,$label.) as word,put(amount,band.) as band from src;
      create table functions as select id,
        npv(10,1,-100,110) as pv, compound(100,.,.1,2) as fv,
        divide(6,3) as quotient, compfuzz(1,1+1e-15) as comparison,
        fuzz(1+1e-13) as almost_one, kindex('é😀a','a') as word_index,
        kindexc('é😀a','😀') as member_index, kverify('é😀a','é😀') as other_index,
        ksubstr('é😀a',2,1) as middle, kscan('é😀a',2,'😀') as word,
        kcompress('é😀a','😀') as compressed, constant('pi') as pi,
        mort(.,100,0,2) as mortgage, saving(.,100,.1,2) as savings from src;
    quit;
    """
    frames, _ = compile_job(source)(spark, inputs={"src": src})
    summary = frames["stats"].first()
    assert (summary.n, summary.nc, summary.nd, summary.v, summary.m) == (1, 2, 1, 200, 20)
    assert math.isclose(summary.sd, math.sqrt(200))
    assert {(r.sd, r.v, r.m) for r in frames["remerged"].collect()} == {(summary.sd, 200, 20)}
    assert [(r.word, r.band) for r in frames["labels"].orderBy("id").collect()] == [
        ("first", "mid"), ("other", "missing"), ("other", "mid"), ("second", "high")
    ]
    row = frames["functions"].first()
    assert math.isclose(row.pv, 0, abs_tol=1e-12) and math.isclose(row.fv, 121)
    assert tuple(row)[3:12] == (2, 0, 1, 3, 2, 3, "😀", "a", "éa"), row
    assert row.pi == math.pi and row.mortgage == 200 and math.isclose(row.savings, 231), row
    for name in ("functions", "stats", "remerged"):
        assert "EvalPython" not in frames[name]._jdf.queryExecution().executedPlan().toString()


def verify_append(spark, src):
    extra = spark.createDataFrame([(5.,), (6.,)], "id double")
    local_run = compile_job("proc append base=base data=extra; run;")
    frames, _ = local_run(spark, inputs={"base": src, "extra": extra})
    assert [(row.id, row.seq, row.amount, row.code) for row in frames["base"].filter("id >= 5").orderBy("id").collect()] == [
        (5., None, None, " " * 8), (6., None, None, " " * 8)
    ]

    src.write.format("delta").saveAsTable("base")
    extra.createOrReplaceTempView("extra")
    src.write.format("parquet").saveAsTable("generic_base")
    compile_job("proc append base=generic_base data=extra; run;", "generic")(spark)
    assert spark.table("generic_base").count() == 6
    run = compile_job("proc append base=base data=extra; run;", "delta")
    run(spark, append_run_id="fixture-run")
    run(spark, append_run_id="fixture-run")
    assert spark.table("base").count() == 6
    run(spark, append_run_id="another-fixture-run")
    assert spark.table("base").count() == 8

    plain = "proc append base=default.base data=extra;run; proc sql; select count(*) as n from default.base;quit;"
    lazy_run = compile_job(plain)
    for _ in range(2):
        _, queries = lazy_run(spark, inputs={"extra": extra}, append_run_id="lazy-append")
        assert queries[0].first().n == 10


if __name__ == "__main__":
    with TemporaryDirectory() as warehouse:
        spark = (SparkSession.builder.master("local[2]")
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", warehouse)
                 .config("spark.sql.shuffle.partitions", 2)
                 .config("spark.databricks.delta.snapshotPartitions", 2)
                 .config("spark.ui.showConsoleProgress", "false")
                 .config("spark.sql.ansi.enabled", "true").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            src = spark.createDataFrame([(1., 1., 10., "A "), (2., 2., None, "  "),
                                         (3., 3., 10., None), (4., 4., 30., "B")],
                                        "id double, seq double, amount double, code string")
            lookup = spark.createDataFrame([(1., "one"), (4., "four")], "id double, tag string")
            verify_data_steps(spark, src, lookup)
            verify_expressions(spark, src)
            verify_append(spark, src)
            print("Idiomatic P1/P2 regressions passed", spark.version)
        finally:
            spark.stop()
