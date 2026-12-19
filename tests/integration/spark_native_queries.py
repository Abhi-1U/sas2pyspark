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

"""Compile idiomatic jobs and exercise their native transformations locally."""
from math import isclose, sqrt
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local r=require('sas2pyspark').transpile(io.read('*a'), {
  dialect='pyspark',spark_lazy_work=true,spark_write_order='preserve',
  schema_provider={src={{name='seq',type='numeric'},{name='id',type='numeric'},
    {name='code',type='character',length=8},{name='amount',type='numeric'}},
    lookup={{name='id',type='numeric'}}},
  observation_order={src={key='seq',stable=true,unique=true,source='metadata',synthetic=true}}
})
for _,d in ipairs(r.diagnostics) do io.stderr:write(d.code,' ',d.message,'\\n') end
assert(r.ok)
io.write(r.sql.python)
"""

SOURCE = """
proc sort data=src out=sorted(rename=(code=label)); by descending id code; run;
proc sort data=src out=kept nodupkey dupout=removed; by code; run;
proc sort data=src out=adjacent noduprecs dupout=repeats; by id; run;
proc sort data=lookup out=unsequenced nodup dupout=rejected; by id; run;
proc sql;
  create table stats as select count(code) as cnt, count(distinct code) as nc,
    count(distinct id) as ni, avg(amount) as av, min(amount) as lo, max(amount) as hi,
    std(amount) as sd, var(amount) as variance, median(amount) as med from src;
  create table groups as select upcase(code) as category, sum(amount) as total
    from src where amount between 1 and 5 group by calculated category
    having count(*) > 1 and calculated category='A';
  create table nested as select d.id, d.total from
    (select id, sum(amount) as total from src group by id having sum(amount)>1) d
    where d.id in (select id from lookup) and d.total between 1 and 20;
  create table anti as select seq from src where id not in (select id from lookup);
  create table combined as select s.id from src s inner join lookup l on s.id=l.id
    union select id from lookup union all select id from lookup;
  create table detail as select seq, id, sum(amount) as total,
    count(distinct code) as nd from src group by id having sum(amount)>1;
  create table overall as select seq, avg(amount) as av from src;
  create table empty as select count(*) as n from src having count(*)>100;
  create table inclusive as select * from src
    where id in (select id from lookup) or amount>4;
  create table chars as select code from src union select code from src;
  create table median_rows as select seq, median(amount) as m from src;
  create table joined as select a.seq,b.total from src a
    left join (select id, sum(amount) as total from src group by id) b on a.id=b.id;
  create table above_avg as select * from src where amount > (select avg(amount) from src);
  create table outside as select seq from src where amount not between 1 and 3;
quit;
"""


def compile_job():
    code = subprocess.check_output(["lua", "-e", LUA], input=SOURCE, text=True, cwd=ROOT)
    assert "spark.sql(" not in code, code
    assert code.count("SAS-ORDER-002") == 1
    scope = {}
    exec(compile(code, "native_queries.py", "exec"), scope)
    return scope["run"]


def verify(spark, job):
    src = spark.createDataFrame([
        (1., 1., "a", 1.), (2., 1., "b", 3.), (3., 1., "a ", 1.),
        (4., 1., "a", 1.), (5., 2., " ", 5.), (6., None, None, None),
    ], "seq double, id double, code string, amount double").repartition(2)
    lookup = spark.createDataFrame([(1.,), (1.,), (None,)], "id double")
    frames, _ = job(spark, inputs={"src": src, "lookup": lookup})

    def values(table, col="seq"):
        return [r[col] for r in frames[table].collect()]

    assert values("unsequenced", "id") == [None, 1]
    assert values("rejected", "id") == [1]
    assert frames["sorted"].columns == ["seq", "id", "label", "amount"]
    assert values("sorted", "id") == [2, 1, 1, 1, 1, None]
    assert sorted(values("kept")) == [1, 2, 5]
    assert sorted(values("removed")) == [3, 4, 6]
    assert sorted(values("adjacent")) == [1, 2, 3, 5, 6]
    assert values("repeats") == [4]
    row = frames["stats"].first()
    assert tuple(row[:6]) == (4, 2, 2, 2.2, 1, 5)
    assert isclose(row.sd, sqrt(3.2)) and isclose(row.variance, 3.2) and row.med == 1
    assert [(r.category.strip(), r.total) for r in frames["groups"].collect()] == [("A", 3)]
    assert [tuple(r) for r in frames["nested"].collect()] == [(1, 6)]
    assert values("anti") == [5]
    ids = values("combined", "id")
    assert len(ids) == 5 and ids.count(1) == 3 and ids.count(None) == 2
    assert sorted(tuple(r) for r in frames["detail"].collect()) == [
        (1, 1, 6, 2), (2, 1, 6, 2), (3, 1, 6, 2), (4, 1, 6, 2), (5, 2, 5, 0)]
    assert values("overall", "av") == [2.2] * 6
    assert frames["empty"].count() == 0
    assert frames["inclusive"].columns == src.columns
    assert sorted(values("inclusive")) == [1, 2, 3, 4, 5, 6]
    assert sorted(s.strip() for s in values("chars", "code")) == ["", "a", "b"]
    assert values("median_rows", "m") == [1] * 6
    assert [r.total for r in frames["joined"].orderBy("seq").collect()] == [6, 6, 6, 6, 5, None]
    assert frames["above_avg"].columns == src.columns
    assert sorted(values("above_avg")) == [2, 5]
    assert sorted(values("outside")) == [5, 6]


if __name__ == "__main__":
    job = compile_job()
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", tmp)
                   .config("spark.ui.showConsoleProgress", "false")
                   .config("spark.sql.shuffle.partitions", 2).getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session, job)
            print("Native queries passed", session.version)
        finally:
            session.stop()
