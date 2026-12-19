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

"""Run with PYTHONPATH=. python tests/integration/spark_binary_groups.py in Spark/Delta."""
from hashlib import md5, sha256
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from sas_runtime.functions import align_column_schema
from spark_ordering import run


def native(frame):
    plan = frame._jdf.queryExecution().executedPlan().toString()
    assert "Python" not in plan, plan
    return frame


def verify(spark, root):
    src = spark.createDataFrame([(1., 9., "a b", 1.), (2., 2., "é a", 2.), (1., 3., "a b", 3.)],
                                "id double, amount double, code string, seq double")
    for trust in (True, False):
        frames, queries = run(spark, """
          data keys; set src; k=md5(code); digest=sha256(code); run;
          proc freq data=keys; tables k / out=f;run;
          proc freq data=keys; tables digest / out=g;run;
          proc sort data=keys out=ordered;by descending k;run;
          proc sort data=keys out=unique_rows nodupkey dupout=dups;by digest;run;
          proc sql;
            create table combined as select md5(code) as k,id from src
              union all select md5(code) as other,id from src;
            select sha256(code) as k from src union select sha256(code) as other from src order by k;
            select sum(amount) as ID, count(*) as __sas_agg_1 from src group by id
              having sum(amount)>0 order by ID;
            select id+1 as id, count(*) as n from src group by id order by id desc;
          quit;
        """, {"src": src}, trust)
        codes = [s.encode().ljust(8) for s in ["a b", "é a"]]
        m, h = [md5(s).digest() for s in codes], [sha256(s).digest() for s in codes]
        for table, keys in (("f", m), ("g", h)):
            assert {bytes(r[0]): r.COUNT for r in native(frames[table]).collect()} == {keys[0]: 2, keys[1]: 1}
        assert [bytes(r.k) for r in native(frames["ordered"]).collect()] == sorted(m+[m[0]], reverse=True)
        assert sorted(r.seq for r in frames["unique_rows"].collect()) == [1, 2]
        assert [r.seq for r in frames["dups"].collect()] == [3]
        assert [bytes(r.k) for r in native(queries[0]).collect()] == sorted(h)
        assert queries[1].columns == ["ID", "__sas_agg_1"]
        assert [tuple(r) for r in native(queries[1]).collect()] == [(2, 1), (12, 2)]
        assert [tuple(r) for r in native(queries[2]).collect()] == [(3, 1), (2, 2)]
        combined = native(frames["combined"])
        assert combined.columns == ["k", "id"]
        if trust:
            combined.write.format("delta").save(root + "/combined")
            combined = spark.read.format("delta").load(root + "/combined")
        assert dict(combined.dtypes)["k"] == "binary"
        assert sorted(bytes(r.k) for r in combined.collect()) == sorted(m*2 + [m[0]]*2)

    left = spark.createDataFrame([(b"\x00\xff ", 1.), (None, 2.)], "k binary, id double")
    right = spark.createDataFrame([(3.,)], "id double")
    aligned = align_column_schema([left, right], binary=["k"], numeric=["id"])
    assert [r.k for r in aligned.orderBy("id").collect()] == [b"\x00\xff ", None, None]
    assert dict(aligned.dtypes)["k"] == "binary"

    frames, _ = run(spark, """
      data dst;set src;do i=1 to 2;
        title=propcase(code);hits=countc(code,"a");pos=findw(code,"a");
        wk=week(0);m=prxmatch("/a/i",code);output;
      end;run;
    """, {"src": src})
    rows = native(frames["dst"]).orderBy("seq", "i").collect()
    assert len(rows) == 6
    for r in rows:
        title, offset = ("É A", 4) if r.seq == 2 else ("A B", 1)
        assert (r.title.rstrip(), r.hits, r.pos, r.wk, r.m) == (title, 1, offset, 0, offset), r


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
            print("Binary keys, grouped aliases and native loops regressions passed", spark.version)
        finally:
            spark.stop()
