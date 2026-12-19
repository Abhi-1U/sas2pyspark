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

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local cols={{name='id',type='numeric'},{name='code',type='character',length=4}}
local r=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_lazy_work=true,
  schema_provider={src=cols,base=cols,['default.base']=cols,
    extra={{name='id',type='numeric'},{name='code',type='character',length=8},{name='new',type='numeric'}},
    wrong={{name='id',type='character',length=8},{name='code',type='numeric'}}}})
assert(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
io.write(r.sql.python)
"""


def compile_job(source):
    job = subprocess.check_output(["lua", "-e", LUA], input=source, cwd=ROOT, text=True)
    scope = {}
    exec(compile(job, "mutations_job.py", "exec"), scope)
    return scope["run"]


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
            verify(spark)
        finally:
            spark.stop()
