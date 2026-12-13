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

"""Execute generated in-place sorts only against a private local Delta warehouse."""
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local result=require('sas2pyspark').transpile(io.read('*a'),{
  dialect='pyspark',spark_profile='minio-delta',spark_fidelity='idiomatic',
  schema_provider={src={{name='seq',type='numeric'},{name='id',type='numeric'},
    {name='label',type='character',length=12}}},
  observation_order={src={key='seq',stable=true,unique=true,source='metadata',synthetic=true}}
})
for _,d in ipairs(result.diagnostics) do io.stderr:write(d.code,' ',d.message,'\\n') end
assert(result.ok)
io.write(result.sql.python)
"""


def run(spark, source):
    job = subprocess.check_output(["lua", "-e", LUA], input=source, text=True, cwd=ROOT)
    scope = {}
    exec(compile(job, "generated_sort.py", "exec"), scope)
    return scope["run"](spark, partitions={})


def verify(spark):
    spark.createDataFrame(
        [(5., 1., "A "), (4., 1., ""), (3., 2., "A"), (2., 4., None), (1., 2., "A")],
        "seq double, id double, label string"
    ).write.format("delta").saveAsTable("src")

    def version():
        return spark.sql("DESCRIBE HISTORY src LIMIT 1").first().version

    before = version()
    numbered, = run(spark, """
        proc sort data=src; by descending id; run;
        data numbered; set src; position=_n_; run;
        proc sql; select seq from numbered order by position; quit;
    """)
    assert [r.seq for r in numbered.collect()] == [2, 1, 3, 4, 5]
    assert version() == before

    # A prior SET may rename the sequence. Subsequent projections can hide
    # it without changing which observation is first in each BY group.
    groups, positions = run(spark, """
        data stage(rename=(seq=ordinal)); set src; run;
        proc sort data=stage out=work.stage; by descending id; run;
        data heads; set stage(keep=id label); by descending id; if first.id; run;
        data copied; set stage; if id < 4; run;
        data positions; set copied; pos=_n_; run;
        proc sql;
          select * from heads order by id;
          select ordinal from positions order by pos;
        quit;
    """)
    assert groups.columns == ["id", "label"]
    assert [tuple(r) for r in groups.collect()] == [(1, ""), (2, "A"), (4, None)]
    assert [r.ordinal for r in positions.collect()] == [1, 3, 4, 5]
    assert version() == before

    # The second sort must break ties using the first sort's order.
    removed, kept = run(spark, """
        proc sort data=src out=src; by descending seq; run;
        proc sort data=src nodupkey dupout=duplicates; by label; run;
        proc sql;
          select seq from duplicates order by seq;
          select seq from src order by seq;
        quit;
    """)
    assert [r.seq for r in removed.collect()] == [1, 2, 3]
    assert [r.seq for r in kept.collect()] == [4, 5]
    assert version() == before + 1
    run(spark, "proc sort data=src out=src nodupkey; by id; run;")
    assert [r.seq for r in spark.table("src").collect()] == [4]


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", tmp)
                   .config("spark.sql.shuffle.partitions", 2)
                   .config("spark.databricks.delta.snapshotPartitions", 2).getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session)
        finally:
            session.stop()
