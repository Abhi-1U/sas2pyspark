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

"""Execute the SQL and PROC FREQ migration review regressions in local Spark/Delta."""
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local cols={{name='id',type='numeric'},{name='s',type='character',length=12},
            {name='x',type='numeric'}}
local r=require('sas2pyspark').transpile(io.read('*a'), {
  dialect='pyspark',spark_lazy_work=LAZY,spark_native_inputs=NATIVE,
  schema_provider={src=cols,ref=cols,short={{name='s',type='character',length=1}}}
})
assert(r.ok, r.diagnostics[1] and r.diagnostics[1].message)
io.write(LAZY and r.sql.python or r.sql.statements[1].sql)
"""

SOURCE = """
proc sql;
 create table combined as select s from short union select s from src;
 create table wrapped as select * from
    (select s from short union select s as other from src) as d;
 select s from short union select s from src order by s;
 create table merged as
    select a.id as first_id,b.id as second_id,sum(b.x) as total
    from src a full join ref b on a.id=b.id group by a.id,b.id;
 create table labels as
    select a.s as first_s,b.s,count(*) as __sas_group_2
    from src a full join ref b on a.id=b.id group by a.s,b.s having b.s='OK';
 create table stats as
    select id, nmiss(x) as n, nmiss(distinct s) as nc, sum(x) as total
    from src group by id;
 create table nested_stats as
    select * from (select id, nmiss(x) as n from src group by id) as d;
 create table above as select t.* from src t where t.x >
    (select avg(i.x) from src i where i.id=t.id and i.x<5);
 create table absent as select * from src t where
    (select count(*) from ref i where t.id=i.id)=0;
quit;
proc freq data=src; tables s / out=counts; run;
proc freq data=src; tables id*s / out=matrix outpct; run;
proc freq data=src; tables s / out=inclusive missing; run;
"""


def generate(source, native, lazy=True):
    lua = LUA.replace("NATIVE", str(native).lower()).replace("LAZY", str(lazy).lower())
    return subprocess.check_output(["lua", "-e", lua], cwd=ROOT, input=source, text=True)


def frequencies(frame):
    return [(row.s.rstrip(" "), row.COUNT, row.PERCENT) for row in frame.orderBy("s").collect()]


def verify(spark, root):
    src = spark.createDataFrame([
        (1., "AB", None), (1., "AB  ", None), (1., "AC", 5.),
        (2., "Aé", 1.), (3., " ", 5.), (None, None, None),
    ], "id double,s string,x double")
    inputs = {"src": src, "short": spark.createDataFrame([("A",)], "s string"),
              "ref": spark.createDataFrame([(2., "OK", 8.), (4., "OK ", 2.)], src.schema)}
    expected = [("", 2, None), ("AB", 2, 50), ("AC", 1, 25), ("Aé", 1, 25)]
    for native in (True, False):
        code = generate(SOURCE, native)
        assert "spark.sql(" not in code, code
        scope = {}
        exec(compile(code, "generated.py", "exec"), scope)
        frames, queries = scope["run"](spark, inputs=inputs)
        for frame in (frames["combined"], frames["wrapped"], queries[0]):
            values = [r.s for r in frame.collect()]
            assert all(len(v.encode()) == 12 for v in values), values
            assert sorted(v.rstrip(" ") for v in values) == ["", "A", "AB", "AC", "Aé"], values

        merged = frames["merged"]
        assert merged.columns == ["first_id", "second_id", "total"]
        assert set(map(tuple, merged.collect())) == {
            (1, None, None), (2, 2, 8), (3, None, None), (None, 4, 2), (None, None, None)}
        labels = frames["labels"]
        assert labels.columns == ["first_s", "s", "__sas_group_2"]
        assert set(map(tuple, labels.collect())) == {("Aé", "OK", 1), ("", "OK", 1)}

        stats = frames["stats"]
        if native:
            stats.write.format("delta").save(root + "/stats")
            stats = spark.read.format("delta").load(root + "/stats")
        assert stats.dtypes == [(name, "double") for name in ("id", "n", "nc", "total")]
        assert {r.id: (r.n, r.nc) for r in stats.collect()} == {
            1: (2, 0), 2: (0, 0), 3: (0, 1), None: (1, 1)}
        assert dict(frames["nested_stats"].dtypes)["n"] == "double"

        # Groups with no matching rows have a missing mean and zero count.
        assert frames["above"].columns == src.columns
        assert sorted(row.id for row in frames["above"].collect()) == [1, 3]
        assert frames["absent"].columns == src.columns
        assert [row.id for row in frames["absent"].orderBy("id").collect()] == [None, 1, 1, 1, 3]

        assert frequencies(frames["counts"]) == expected
        inclusive = frequencies(frames["inclusive"])
        assert inclusive[0] == ("", 2, 200 / 6), inclusive
        matrix = frames["matrix"].orderBy("id", "s").collect()
        assert len(matrix) == 4 and tuple(matrix[0]) == (None, " " * 12, 2, None, None, None, None)
        assert tuple(matrix[1][2:]) == (2, 50, 50, 200 / 3, 100)
        assert tuple(matrix[3][2:]) == (1, 25, 25, 100, 100)
        print("SQL and FREQ passed, native inputs =", native, flush=True)

    # The strict fallback uses generated SQL. Check both the denominator
    # and the all-missing case against the same DataFrame behavior.
    src.createOrReplaceTempView("src")
    spark.sql(generate("proc freq data=src; tables s / out=strict_freq; run;", False, False))
    assert frequencies(spark.table("strict_freq")) == expected
    missing = src.filter("s is null or trim(s)=''")
    source = "proc freq data=src;tables s / out=all_missing;run;"
    scope = {}
    exec(generate(source, True), scope)
    assert frequencies(scope["run"](spark, inputs={"src": missing})[0]["all_missing"]) == [("", 2, None)]
    print("Strict FREQ and all-missing FREQ passed", flush=True)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.sql.shuffle.partitions", 2)
                   .config("spark.databricks.delta.snapshotPartitions", 2)
                   .config("spark.sql.ansi.enabled", "true")
                   .config("spark.sql.warehouse.dir", tmp + "/warehouse").getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session, tmp)
        finally:
            session.stop()
