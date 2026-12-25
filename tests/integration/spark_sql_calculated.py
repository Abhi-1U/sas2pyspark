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


"""Check PROC SQL alias evaluation, character grouping and numeric flags in local Spark."""
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local cols={{name='id',type='numeric'},{name='s',type='character',length=12},{name='x',type='numeric'}}
local r=require('sas2pyspark').transpile(io.read('*a'), {
  dialect='pyspark',spark_lazy_work=true,spark_native_inputs=NATIVE,
  spark_write_order='preserve', fail_on_incomplete=true, schema_provider={src=cols,draws=cols}
})
assert(r.ok, r.diagnostics[1] and r.diagnostics[1].message)
io.write(r.sql.python)
"""
SOURCE = """
proc sql;
 create table flags as select id, x>0 as pos from src;
 create table totals as select sum(pos) as n from flags;
 create table summary as select upcase(s) as region, sum(x) as amt, sum(x>0) as n
   from src group by s;
 create table derived as select id, sum(x) as a, calculated a+calculated a as b,
    calculated b+calculated b as four from src group by id having calculated b>0 order by four;
 create table audit as select s, count(x) as n, sum(x) as net,
    sum(case when x<0 then 1 else 0 end) as debits, calculated net/calculated n as per_row
    from src group by s having calculated n>0 order by net desc;
 create table renamed as select id as account, sum(x) as id, calculated id as copy
    from src group by src.id order by count(*) desc, account;
 create table sample as select *, rand('uniform') as u, calculated u+1 as v
   from draws where calculated v<1.5;
 create table unique_draws as select distinct id, rand('uniform') as u, calculated u as copy from draws;
quit;
data positive; set flags; if pos=1; run;
"""


def verify(spark):
    source = spark.createDataFrame(
        [(1., "us", 1.), (1., "us ", 2.), (2., "US", 4.), (3., "uk", None), (4., " ", -1.)],
        "id double,s string,x double",
    )
    draws = spark.range(2048).selectExpr("double(id) as id", "'us' as s", "1D as x")
    for native in (True, False):
        lua = LUA.replace("NATIVE", str(native).lower())
        code = subprocess.check_output(["lua", "-e", lua], cwd=ROOT, input=SOURCE, text=True)
        assert "spark.sql(" not in code, code
        scope = {}
        exec(compile(code, "generated.py", "exec"), scope)
        work, _ = scope["run"](spark, inputs={"src": source, "draws": draws})
        assert dict(work["flags"].dtypes)["pos"] == "double"
        assert work["totals"].first().n == 3
        assert sorted(r.id for r in work["positive"].collect()) == [1, 1, 2]
        # The two US groups must remain separate even though display values coincide.
        assert {(r.region.rstrip(), r.amt, r.n) for r in work["summary"].collect()} == {
            ("US", 3, 2), ("US", 4, 1), ("UK", None, 0), ("", -1, 0)
        }
        assert list(map(tuple, work["derived"].collect())) == [(1, 3, 6, 12), (2, 4, 8, 16)]
        audit = work["audit"]
        assert audit.dtypes == [
            ("s", "string"), ("n", "double"), ("net", "double"), ("debits", "double"), ("per_row", "double")
        ]
        assert [(r.s.rstrip(), r.n, r.net, r.debits, r.per_row) for r in audit.collect()] == [
            ("US", 1, 4, 0, 4), ("us", 2, 3, 0, 1.5), ("", 1, -1, 1, -1)
        ]
        assert work["renamed"].columns == ["account", "id", "copy"]
        assert list(map(tuple, work["renamed"].collect())) == [
            (1, 3, 3), (2, 4, 4), (3, None, None), (4, -1, -1)
        ]
        assert work["sample"].columns == ["id", "s", "x", "u", "v"]
        rows = work["sample"].collect()
        assert rows and all(r.u < 0.5 and r.v == r.u + 1 for r in rows)
        assert all(r.u == r.copy for r in work["unique_draws"].collect())
        print("SQL flags, grouping and CALCULATED passed, native inputs =", native, flush=True)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.shuffle.partitions", 2).config("spark.sql.ansi.enabled", "true")
                   .config("spark.sql.warehouse.dir", tmp).getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session)
        finally:
            session.stop()
