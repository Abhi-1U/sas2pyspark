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
    items={{name='code',type='character',length=8},{name='seq',type='numeric'}},
    codes={{name='code',type='character',length=8},{name='rank',type='numeric'}},
    raw={{name='id',type='numeric'},{name='amount',type='numeric'}},
    lookup={{name='id',type='numeric'},{name='label',type='character',length=4}},
    extra={{name='id',type='numeric'},{name='rate',type='numeric'}}},
  observation_order={src={key='seq',stable=true,unique=true,source='metadata',sorted_by={'id'}}}
})
for _,d in ipairs(r.diagnostics) do io.stderr:write(d.code,' ',d.message,'\\n') end
assert(r.ok)
io.write(r.sql.python)
"""

SOURCE = """
proc sql;
 create table dates as select seq, coalesce(code,'x') as name,
  put(intnx('year',amount,1),date9.) as nextyear,
  intnx('day',amount,1,'same') as tomorrow, intck('day',amount,id) as days from src;
quit;
data literals; input id; datalines;
1
2
;
run;
data years; set src; nextyear=intnx("year",amount,1);run;
data simple; set src; if id>0; do i=1 to id; output; end;run;
data loops; set src; if id>0; bal=amount; do i=1 to id; bal=bal*2;output;end;run;
data finalbal; set src; bal=amount; do i=1 to coalesce(id,0); bal=bal*2;end;run;
data history; set src; prev=lag(amount); retain total 0; total+amount;run;
data unverified; set raw; prev=lag(amount);run;
data bounds; set src; by id; f=first.id; l=last.id;run;
data yes no; set src; if amount>0 then output yes; else output no;run;
data _null_; set src; put id; run;
data _null_; set src; put 'row' id code; run;
data merged;merge src lookup;by id;run;
data characters;merge items(in=x) codes(in=y);by code; if x and y;run;
data matched;merge src(in=x) lookup(in=y);by id;if x and y;run;
data many;merge src(in=x) lookup(in=y) extra(in=z);by id; a=x;b=y;c=z;run;
data kept;merge src(in=x) lookup(in=y) extra(in=z);by id; if x;run;
"""


def compile_job():
    code = subprocess.check_output(["lua", "-e", LUA], input=SOURCE, text=True, cwd=ROOT)
    for fallback in ("spark.sql(", "F.expr(", ".selectExpr("):
        assert fallback not in code, code
    assert "SAS-ORDER-003" in code and "SAS-MERGE-002" in code
    scope = {}
    exec(compile(code, "native_steps.py", "exec"), scope)
    return scope["run"]


def verify(spark, job):
    src = spark.createDataFrame([
        (1., None, " ", 0.), (2., 1., "b", 3.), (3., 1., "a", None),
        (4., 2., "c", 1.),
    ], "seq double, id double, code string, amount double").repartition(2)
    lookup = spark.createDataFrame([(1., "one"), (None, "miss"), (3., "more")], "id double, label string")
    extra = spark.createDataFrame([(3., 2.), (4., 5.)], "id double, rate double")
    raw = src.select("id", "amount")
    codes = spark.createDataFrame([("a ", 1.), (None, 2.)], "code string, rank double")
    inputs = dict(items=src.select('code', 'seq'), codes=codes, src=src, raw=raw, lookup=lookup, extra=extra)
    frames, queries = job(spark, inputs=inputs)

    def values(table, col, key="seq"):
        return [r[col] for r in frames[table].orderBy(key).collect()]

    dates = frames["dates"].orderBy("seq").collect()
    assert dates[0].name.strip() == "x" and dates[0].nextyear == "01JAN1961", dates
    assert dates[1].tomorrow == 4 and dates[1].days == -2
    assert values("years", "nextyear") == [366, 366, None, 366]
    assert values("literals", "id", "id") == [1, 2]
    assert sorted(values("simple", "i")) == [1, 1, 1, 2]
    assert sorted(r.bal for r in frames["loops"].filter("seq=4").collect()) == [2, 4]
    assert values("finalbal", "bal") == [0, 6, None, 4]
    assert values("finalbal", "i") == [1, 2, 2, 3]
    assert values("history", "prev") == [None, 0, 3, None]
    assert values("history", "total") == [0, 3, 3, 4]
    assert values("unverified", "prev", "amount") == [0, None, 3, None]
    assert values("bounds", "f") == [1, 1, 0, 1]
    assert values("bounds", "l") == [1, 0, 1, 1]
    assert values("yes", "seq") == [2, 4] and values("no", "seq") == [1, 3]
    assert sorted(r.line for r in queries[0].collect()) == [".", "1", "1", "2"]
    assert "row 1 b" in [r.line for r in queries[1].collect()]
    assert values("merged", "label") == ["more", "miss", "one", "one", "    "]
    assert values("characters", "rank") == [2, 1]
    assert values("matched", "seq") == [1, 2, 3]
    assert values("kept", "seq") == [1, 2, 3, 4]
    flags = [(r.id, r.a, r.b, r.c) for r in frames["many"].orderBy("id").collect()]
    assert flags == [(None, 1, 1, 0), (1, 1, 1, 0), (1, 1, 1, 0),
                     (2, 1, 0, 0), (3, 0, 1, 1), (4, 0, 0, 1)], flags
    try:
        job(spark, inputs=dict(inputs, extra=extra.union(extra)))
    except ValueError as exc:
        assert "Duplicate SAS MERGE BY key in extra" in str(exc)
    else:
        raise AssertionError("duplicate lookup key accepted")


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
            print("Native DATA steps passed", session.version)
        finally:
            session.stop()
