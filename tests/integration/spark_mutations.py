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

"""Run with Spark 3.5 and Delta 3.2 in a disposable in-memory catalog."""
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local cols={{name='id',type='numeric'},{name='code',type='character',length=4}}
local refs={{name='id',type='numeric',semantic_kind='reference_id'}}
local r=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_lazy_work=LAZY,spark_fidelity='idiomatic',spark_profile='minio-delta',
  schema_provider={src=cols,src2=cols,base=cols,['default.base']=cols,['default.mixed']=cols,
    refs=refs,['default.ref_ids']=refs,
    extra={{name='id',type='numeric'},{name='code',type='character',length=8},{name='new',type='numeric'}},
    wrong={{name='id',type='character',length=8},{name='code',type='numeric'}}}})
assert(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
io.write(r.sql.python)
"""


def compile_job(source, *, persistent=False):
    lua = LUA.replace("LAZY", "false" if persistent else "true")
    job = subprocess.check_output(["lua", "-e", lua], input=source, cwd=ROOT, text=True)
    scope = {}
    exec(compile(job, "mutations_job.py", "exec"), scope)
    return scope["run"]


def verify_mixed_writes(spark):
    src = spark.createDataFrame([(1., "A   "), (2., "B   "), (3., "C   ")], "id double, code string")
    job = compile_job("""
      data default.mixed; set src; run;
      proc sql; insert into default.mixed select * from src; quit;
    """)
    args = dict(inputs={"src": src}, append_run_id="mixed-1")
    # Interrupt between the two independent commits, resume, then repeat the
    # successful batch. Both retry points must produce exactly two copies.
    with patch("sas_runtime.mutations.insert", side_effect=RuntimeError("interrupted")):
        try:
            job(spark, **args)
        except RuntimeError as error:
            assert str(error) == "interrupted"
        else:
            raise AssertionError("Expected the simulated INSERT failure")
    assert spark.table("default.mixed").count() == 3
    for _ in range(2):
        job(spark, **args)
        assert sorted(spark.table("default.mixed").collect()) == sorted(src.collect() * 2)
    # The replacement and insert can name the same table via output mappings.
    alias = compile_job("""
      data mirror.mixed; set src; run;
      proc sql; insert into default.mixed select * from src; quit;
    """)
    first = src.filter("id = 1")
    for _ in range(2):
        alias(spark, inputs={"src": first}, outputs={"mirror.mixed": "default.mixed"},
              append_run_id="mixed-2")
        assert spark.table("default.mixed").collect() == first.collect() * 2
    print("Replacement and INSERT replay passed", flush=True)

    # A drifted input must retain its SQL qualifier after projection.
    src.selectExpr("code", "id AS ID", "1 AS extra").createOrReplaceTempView("src")
    src.filter("id = 2").createOrReplaceTempView("src2")
    joined = compile_job("""
      proc sql;
        insert into default.mixed (id, code)
          select l.id, r.code from src l inner join src2 r on l.id = r.id;
      quit;
    """, persistent=True)
    joined(spark, append_run_id="joined")
    expected = [(1., "A   "), (1., "A   "), (2., "B   ")]
    assert sorted(map(tuple, spark.table("default.mixed").collect())) == expected
    print("Persistent joined INSERT passed", flush=True)

    work, queries = compile_job("""
      data before; set default.mixed; run;
      proc sql;
        update default.mixed set id=id+10;
        select * from default.mixed;
        drop table default.mixed;
      quit;
      data copy; set before; run;
    """)(spark, inputs={"default.mixed": "default.mixed"})
    assert not spark.catalog.tableExists("default.mixed")
    assert sorted(map(tuple, work["copy"].collect())) == expected
    assert sorted(map(tuple, queries[0].collect())) == [(i + 10, code) for i, code in expected]
    print("Lazy WORK and query snapshots passed", flush=True)


def verify_reference_keys(spark):
    key = 2**53 + 1
    refs = spark.createDataFrame([(key,)], "id bigint")
    refs.limit(0).write.format("delta").saveAsTable("default.ref_ids")
    job = compile_job("""
      proc sql;
        insert into default.ref_ids select * from refs;
        insert into default.ref_ids(id) values(-9007199254740993);
        update default.ref_ids set id=id;
      quit;
    """)
    job(spark, inputs={"refs": refs}, append_run_id="keys")
    actual = spark.table("default.ref_ids")
    assert actual.dtypes == [("id", "bigint")]
    assert sorted(r.id for r in actual.collect()) == [-key, key]
    print("Exact reference IDs in INSERT and UPDATE passed", flush=True)


def verify(spark):
    src = spark.createDataFrame([(1., "A"), (3., "B")], "id double, code string")
    extra = spark.createDataFrame([(4., "Élong", 1.)], "id double, code string, new double")
    wrong = spark.createDataFrame([("bad", 3.)], "id string, code double")
    work, queries = compile_job("""
      proc append base=work.a data=src;run;
      proc append base=work.a data=extra force;run;
      proc append base=work.a data=wrong force;run;
      proc datasets lib=work nolist;change a=b;run;quit;
      proc sql;
        insert into b (code,id) values ('ABC',5) values('XYZ',6);
        insert into b select * from src;
        update b set id=id+1, code='NEW' where id between 3 and 1;
        delete from b where id=6;
        alter table b add val num, msg char(5);
        alter table b rename val=amount;
        alter table b drop msg;
        select * from b;
      quit;
      proc delete data=base;run;
    """)(spark, inputs={"src": src, "extra": extra, "wrong": wrong})
    assert list(work) == ["b"]
    rows = queries[0].orderBy("id", "code").collect()
    assert [(r.id, r.code, r.amount) for r in rows] == [
        (None, "    ", None), (2., "NEW ", None), (2., "NEW ", None),
        (4., "NEW ", None), (4., "NEW ", None), (4., "Élo", None), (5., "ABC ", None)], rows
    work, _ = compile_job("""
      data a b c;set src;run;
      proc datasets lib=work; delete a;run; change b=d;quit;
      proc sql; drop table c, d;quit;
      data a;set src;run;
      proc datasets lib=work kill nolist;quit;
    """)(spark, inputs={"src": src})
    assert not work
    append = compile_job("proc append base=base data=src;run;")
    work, _ = append(spark, inputs={"src": src})
    assert work["base"].count() == 2
    work, _ = append(spark, inputs={"base": src, "src": src})
    assert work["base"].count() == 4
    work, _ = compile_job("""
      proc delete data=base;run;
      proc append base=base data=src;run;
      proc sql;delete from base;quit;
    """)(spark, inputs={"base": src, "src": src})
    assert not work["base"].take(1)
    print("WORK passed", flush=True)

    create = compile_job("proc append base=default.created data=src;run;")
    for _ in range(2):
        create(spark, inputs={"src": src}, append_run_id="create")
    assert spark.table("default.created").count() == 2
    compile_job("proc delete data=default.created;run;")(spark)
    assert not spark.catalog.tableExists("default.created")
    print("Automatic BASE and replay passed", flush=True)

    (src.write.format("delta").option("delta.columnMapping.mode", "name")
        .saveAsTable("default.base"))
    insert = compile_job("proc sql;insert into default.base (id) values (9);quit;")
    for _ in range(2):
        insert(spark, append_run_id="insert")
    assert spark.table("default.base").count() == 3
    work, queries = compile_job("""
      proc sql;
        update default.base set code='EDIT', id=id+1 where id=1;
        delete from default.base where id=3;
        alter table default.base add dummy num;
        alter table default.base rename dummy=flag;
        alter table default.base drop flag;
        alter table default.base modify code char(3);
      quit;
      proc datasets lib=default; change base=renamed;quit;
      proc sql;select * from default.renamed;quit;
    """)(spark)
    assert [(r.id, r.code) for r in queries[0].orderBy("id", "code").collect()] == [(2., "EDI"), (9., "   ")]
    compile_job("proc sql;drop table default.renamed;quit;")(spark)
    assert not spark.catalog.tableExists("default.renamed")
    print("Delta mutations passed", flush=True)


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
            assert spark.conf.get("spark.sql.catalogImplementation") == "in-memory"
            verify(spark)
            spark.sparkContext.setCheckpointDir(str(Path(warehouse) / "checkpoints"))
            verify_mixed_writes(spark)
            verify_reference_keys(spark)
        finally:
            spark.stop()
