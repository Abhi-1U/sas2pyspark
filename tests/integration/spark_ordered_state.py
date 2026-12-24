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


"""Run from the repository root with Lua, Spark 3.5 and the Delta jars."""
from collections import Counter
import json
import runpy
from subprocess import check_output
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

verify_schema = runpy.run_path("cli/verify_spark_schema.py")["verify"]

LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local r=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_fidelity='MODE',spark_lazy_work=LAZY,spark_native_inputs=NATIVE,
  spark_loop_strategy='fold',
  schema_provider={
    keys={{name='id',type='numeric',semantic_kind='reference_id'}},
    src={{name='seq',type='numeric'},{name='x',type='numeric'},{name='y',type='numeric'}}
  },
  observation_order={src={key='seq',stable=true,unique=true,source='metadata',sorted_by={'seq'}}}
})
assert(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
io.write(require('sas2pyspark.output_manifest').encode(r.sql.output_manifest),string.char(0),r.sql.python)
"""

PROGRAM = """
data emitted; set keys; do i=1 to 2; n=id; output; end; run;
data exitval; set keys; do i=1 to 2; n=id; end; run;
data nested; set keys;
    do i=1 to 2;
        do j=1 to 2;
            if j=1 then n=id;
            if j=1 then first_id=id; else first_id=.;
            if j=1 then last_id=.; else last_id=id;
            output;
        end;
    end;
run;
data runs(keep=x total);
    set src;
    by x notsorted;
    if first.x then total=0;
    total+y;
    if last.x then output;
run;
data guarded;
    set src;
    by x notsorted;
    retain total high low;
    if first.x then do; total=0; high=.; low=.; end;
    if seq ne 2 then prior=lag(y);
    if x=1 then prior2=lag2(y);
    if not missing(y) then do;
        total+y;
        high=max(high,y);
        low=min(low,y);
    end;
run;
"""


def verify(spark):
    assert spark.conf.get("spark.sql.catalogImplementation") == "in-memory"
    ids = [2**53, 2**53+1, 2**63-1, None]
    keys = spark.createDataFrame([(v,) for v in ids], "id long")
    source = spark.createDataFrame([
        (3., 1., 30.), (1., 1., 10.), (2., 2., 20.), (4., 1., 5.),
        (5., None, None), (6., None, 6.), (7., 1., None), (8., None, 8.),
    ], "seq double,x double,y double").repartition(2)
    expected = Counter([(1., 10.), (2., 20.), (1., 35.), (None, 6.), (1., 0.), (None, 8.)])
    keys.createOrReplaceTempView("keys")
    source.createOrReplaceTempView("src")

    for mode, native in (("idiomatic", True), ("idiomatic", False), ("strict", False)):
        lazy = mode == "idiomatic"
        lua = LUA.replace("MODE", mode).replace("LAZY", str(lazy).lower()).replace("NATIVE", str(native).lower())
        manifest, code = check_output(["lua", "-e", lua], input=PROGRAM, text=True).split(chr(0), 1)
        manifest = json.loads(manifest)
        scope = {}
        exec(code, scope)
        if lazy:
            work, _ = scope["run"](spark, inputs={"keys": keys, "src": source})
            if native:
                # Use a real Delta table to test the generated descriptor and
                # persisted key precision. The strict run uses its own names.
                work["emitted"].write.format("delta").saveAsTable("delta_copy")
                table = next(t for t in manifest["tables"] if t["name_parts"] == ["emitted"])
                table["name_parts"] = ["delta_copy"]
                assert verify_schema(spark, {**manifest, "tables": [table]}) == []
                assert verify_schema(spark, {**manifest, "tables": []})
                work["emitted"] = spark.table("delta_copy")
        else:
            scope["run"](spark)
            work = {name: spark.table(name) for name in ("emitted", "exitval", "nested", "runs", "guarded")}
            assert verify_schema(spark, manifest) == []

        for name, count in (("emitted", 2), ("exitval", 1), ("nested", 4)):
            frame = work[name]
            assert dict(frame.dtypes)["n"] == "bigint", frame.dtypes
            rows = frame.collect()
            actual = Counter((row.id, row.n) for row in rows)
            assert actual == Counter({(v, v): count for v in ids}), (mode, native, name, actual)
            if name == "nested":
                for row in rows:
                    assert row.first_id == (row.id if row.j == 1 else None), row
                    assert row.last_id == (row.id if row.j == 2 else None), row
        runs = Counter(tuple(row) for row in work["runs"].select("x", "total").collect())
        assert runs == expected, (mode, native, runs)
        guarded = work["guarded"].orderBy("seq").select("prior", "prior2", "total", "high", "low").collect()
        assert [tuple(row) for row in guarded] == [
            (None, None, 10, 10, 10), (None, None, 20, 20, 20), (10, None, 30, 30, 30),
            (30, 10, 35, 30, 5), (5, None, 0, None, None), (None, None, 6, 6, 6),
            (6, 30, 0, None, None), (None, None, 8, 8, 8),
        ], (mode, native, guarded)
        print(mode, "native inputs", native, "BIGINT and NOTSORTED passed", flush=True)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.ansi.enabled", "true")
                   .config("spark.sql.shuffle.partitions", "2")
                   .config("spark.sql.warehouse.dir", tmp + "/warehouse")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.databricks.delta.snapshotPartitions", "1").getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session)
        finally:
            session.stop()
