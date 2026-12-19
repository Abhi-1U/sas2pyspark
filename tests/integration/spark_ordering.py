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

"""Run with PYTHONPATH=. python tests/integration/spark_ordering.py in Spark/Delta."""
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = r"""
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local r=require('sas2pyspark').transpile(io.read('*a'), {
  dialect='pyspark',spark_lazy_work=true,spark_write_order='preserve',
  spark_native_inputs=NATIVE,
  schema_provider={src={{name='id',type='numeric'},{name='amount',type='numeric'},
    {name='code',type='character',length=8},{name='seq',type='numeric'}},
    lookup={{name='other',type='numeric'}}},
  observation_order={src={key='seq',stable=true,unique=true,source='metadata'}}
})
for _,d in ipairs(r.diagnostics) do io.stderr:write(d.code,' ',d.message,'\n') end
assert(r.ok)
io.write(r.sql.python)
"""


def run(spark, source, inputs, native=True):
    code = subprocess.check_output(["lua", "-e", LUA.replace("NATIVE", str(native).lower())],
                                   cwd=ROOT, input=source, text=True)
    assert all(token not in code for token in ("spark.sql(", "F.expr(", ".selectExpr(")), code
    scope = {}
    exec(compile(code, "generated.py", "exec"), scope)
    return scope["run"](spark, inputs=inputs)


def verify_missing_conditions(spark, root):
    src = spark.createDataFrame([
        (None, 4., "3", 1.), (1., 3., ".", 2.), (1., 1., " ", 3.),
        (1., 0., "2", 4.), (1., 2., "bad", 5.), (1., None, None, 6.),
    ], "id double, amount double, code string, seq double")
    src.write.format("delta").save(root + "/conditions")
    inputs = {"src": spark.read.format("delta").load(root + "/conditions")}
    for native in (True, False):
        frames, _ = run(spark, """
          data dst; set src;
            length tat_range $10;
            if id in ("",".") then amount="";
            if amount > 2 then tat_range="DELAYED";
            else if amount >= 1 and amount <= 2 then tat_range="ACCEPTABLE";
            else if amount >= 0 and amount <= 1 then tat_range="EARLY";
            if code in ("",".") then flag=1; else flag=0;
            if code > 1 then high=1; else high=0;
            if amount not in ("", ".", 1, 2) then other=1; else other=0;
          run;
        """, inputs, native)
        df = frames["dst"]
        assert "Python" not in df._jdf.queryExecution().executedPlan().toString()
        rows = df.orderBy("seq").collect()
        assert [r.amount for r in rows] == [None, 3, 1, 0, 2, None]
        assert [r.tat_range.rstrip() for r in rows] == ["", "DELAYED", "ACCEPTABLE", "EARLY", "ACCEPTABLE", ""]
        assert [r.flag for r in rows] == [0, 1, 1, 0, 0, 1]
        assert [r.high for r in rows] == [1, 0, 0, 1, 0, 0]
        assert [r.other for r in rows] == [0, 1, 0, 1, 0, 0]


def verify(spark, root):
    verify_missing_conditions(spark, root)
    src = spark.createDataFrame([(4., 1., "za", 1.), (3., 3., "éb", 2.), (3., 2., "b ", 3.)],
                                "id double, amount double, code string, seq double")
    src.write.format("delta").save(root + "/src")
    inputs = {"src": spark.read.format("delta").load(root + "/src"),
              "lookup": spark.createDataFrame([(2.,), (1.,)], "other double")}
    for native in (True, False):
        _, queries = run(spark, """
          proc sql;
            select id from src union all select other from lookup order by id;
            select id from src union all select other from lookup order by id+0;
            select id as k from src union all select other from lookup order by abs(k);
            select id from src union select other from lookup order by id desc;
            select id from src union select other from lookup
              union all select other from lookup order by id;
          quit;
        """, inputs, native)
        assert len(queries) == 5
        for i, frame in enumerate(queries):
            values = [row[0] for row in frame.collect()]
            expected = {3: [4, 3, 2, 1], 4: [1, 1, 2, 2, 3, 4]}
            assert values == expected.get(i, [1, 2, 3, 3, 4]), values

    frames, queries = run(spark, """
      proc sql;
        select id from src order by amount desc;
        select distinct id from src order by amount desc;
        select id,sum(amount) as total from src group by id order by sum(amount);
        select id from src group by id order by max(amount) desc;
        create table dst as select id,code,sum(amount) as total from src
          group by id order by seq desc;
      quit;
      data chars;set src;a=code;b=upcase(code);call sortc(a,b);run;
      data _null_;set src;put code $varying8. seq;run;
    """, inputs)
    assert [r.id for r in queries[0].collect()] == [3, 3, 4]
    assert [r.id for r in queries[1].collect()] == [3, 4]
    assert queries[1].columns == ["id"]
    assert [tuple(r) for r in queries[2].collect()] == [(4, 1), (3, 5)]
    assert [r.id for r in queries[3].collect()] == [3, 4]
    assert sorted(r.line for r in queries[4].collect()) == sorted(["z", "é", "b  "])
    chars = frames["chars"]
    assert [(r.a.rstrip(), r.b.rstrip()) for r in chars.filter(chars.id == 4).collect()] == [("ZA", "za")]
    assert frames["dst"].columns == ["id", "code", "total"]
    assert [r.code.rstrip() for r in frames["dst"].collect()] == ["b", "éb", "za"]

    inputs["src"] = spark.createDataFrame([(2, 10, "b ", 2, 1), (2, 20, "b", 1, 1), (1, 30, "a", 3, 1)],
                                         "id long, amount long, code string, seq long, extra long")
    frames, _ = run(spark, """
      proc sort data=src out=kept(rename=(amount=amt)) nodupkey dupout=dups;
        by descending code id;run;
      proc sql;create table combined as select * from src union all select * from src order by id;quit;
    """, inputs, False)
    assert [r.amt for r in frames["kept"].collect()] == [20, 30]
    assert [r.amount for r in frames["dups"].collect()] == [10]
    assert frames["combined"].columns == ["id", "amount", "code", "seq"]
    assert dict(frames["kept"].dtypes)["id"] == "double"
    frames["combined"].write.format("delta").save(root + "/combined")
    saved = spark.read.format("delta").load(root + "/combined")
    assert saved.count() == 6 and dict(saved.dtypes)["amount"] == "double"


if __name__ == "__main__":
    with TemporaryDirectory() as root:
        spark = (SparkSession.builder.master("local[2]")
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", root + "/warehouse")
                 .config("spark.sql.shuffle.partitions", 2)
                 .config("spark.databricks.delta.snapshotPartitions", 2)
                 .config("spark.ui.showConsoleProgress", "false")
                 .config("spark.sql.ansi.enabled", "true").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            verify(spark, root)
            print("Ordering and native expression regressions passed", spark.version)
        finally:
            spark.stop()
