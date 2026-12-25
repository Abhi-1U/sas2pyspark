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


"""Exercise emitted SAS predicates, numeric state and recurring jobs on local Spark."""
from datetime import date
from pathlib import Path
from subprocess import check_output
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F
from sas_runtime import functions as SAS

ROOT = Path(__file__).resolve().parents[2]
LUA = """
package.path='./src/?.lua;./src/?/init.lua;'..package.path
local opt={dialect='pyspark',spark_fidelity='idiomatic',spark_lazy_work=true,fail_on_incomplete=true,
  schema_provider={
    keys={{name='id',type='numeric',semantic_kind='reference_id'}},
    src={{name='id',type='numeric'},{name='x',type='numeric'},{name='s',type='character',length=5}}},
  observation_order={src={key='id',stable=true,unique=true,source='metadata',sorted_by={'id'}}}}
OPTIONS
local r=require('sas2pyspark').transpile(io.read('*a'),opt)
for _,d in ipairs(r.diagnostics) do io.stderr:write(d.code,' ',d.message,'\\n') end
assert(r.ok)
io.write(r.sql.python)
"""


def job(source, options=""):
    scope = {}
    code = check_output(["lua", "-e", LUA.replace("OPTIONS", options)], text=True, input=source, cwd=ROOT)
    exec(compile(code, "generated.py", "exec"), scope)
    return scope["run"]


def dates(spark):
    source = '%let d=%sysfunc(today()); data dst; day=&d; stamp="&sysdate9."; run;'
    run = job(source, "opt.retain_macros=true;opt.standalone=true")

    class Clock(date):
        @classmethod
        def today(cls):
            return cls.current

    run.__globals__["date"] = Clock
    for current, expected in [(date(2024, 2, 29), "29FEB2024"), (date(2025, 1, 1), "01JAN2025")]:
        Clock.current = current
        row = run(spark)[0]["dst"].first()
        assert tuple(row) == ((current - date(1960, 1, 1)).days, expected), row
    row = run(spark, sas_d=0, sas_sysdate9="01JAN1960")[0]["dst"].first()
    assert tuple(row) == (0., "01JAN1960"), row
    pinned = job(source, "opt.batch_date='1960-01-01'")
    assert tuple(pinned(spark)[0]["dst"].first()) == (0., "01JAN1960")


def boundaries(spark, tmp):
    path = str(Path(tmp) / "src")
    spark.createDataFrame([(1., None, None), (2., 1., "AB"), (3., 2., "  AB"),
                           (4., 5., "A%"), (5., 6., "éX")], "id double, x double, s string").write.parquet(path)
    src = spark.read.parquet(path)
    key = 2**53+1
    keys = spark.createDataFrame([(key-1,), (key,), (key+1,), (-key,), (-key+1,), (-(2**63),)], "id bigint")
    source = f"""
        %let target={key};
        data fields; set src; pos=index(s,' '); match=index('ABC',s);
          a=input(s,$3.); b=input(s,$char3.); c=input('.', $5.); m=missing(c); run;
        data pattern; set src; where s like 'A%' and x between 5 and 1; run;
        data esc; set src(where=(s like 'A#%' escape '#')); run;
        data blanks; set src; where s is missing and x is null; run;
        data sub; set src; where s not contains 'B' and x is not missing; run;
        data reversed; set keys; if {key}=id; run;
        data signed; set keys; if id in (-{key},5); run;
        data bound; set keys; if id=&target; run;
        data lowest; set keys; if id=-9223372036854775808; run;
        proc sql;
          create table substrings as select id from src where s contains 'B';
          create table exact as select id from keys where id between {key} and {key};
        quit;
    """
    for native in ("true", "false"):
        run = job(source, "opt.spark_work_format='sas';opt.spark_native_inputs=" + native)
        try:
            run(spark, inputs={"src": src, "keys": keys}, sas_target=float(key))
        except ValueError as error:
            assert "64-bit" in str(error), error
        else:
            raise AssertionError("A rounded reference ID should not be accepted")
        tables, _ = run(spark, inputs={"src": src, "keys": keys})
        for name, ids in {"pattern": [2, 4], "esc": [4], "blanks": [1], "sub": [4, 5],
                          "substrings": [2, 3], "reversed": [key], "signed": [-key],
                          "bound": [key], "exact": [key], "lowest": [-(2**63)]}.items():
            actual = sorted(r.id for r in tables[name].collect())
            assert actual == ids, (name, actual)
        rows = tables["fields"].orderBy("id").collect()
        assert all(r.c == " "*5 and r.m == 1 for r in rows), rows
        assert (rows[1].pos, rows[1].match, rows[2].a, rows[2].b) == (3, 0, "A  ", "  A"), rows
        assert rows[-1].a == "éX", rows
    raw = spark.createDataFrame([("  AB", "$3."), (".", "$3."), (".", "$CHAR3."), (" é", "$2.")], "s string, fmt string")
    assert [r[0] for r in raw.select(SAS.inputc(F.col("s"), F.col("fmt"))).collect()] == ["A  ", "   ", ".  ", "  "]


def overflow(spark):
    src = spark.createDataFrame([(float(i), x, "A") for i, x in enumerate(
        (1e308, 1e308, 7., None, 1e308, 1e308, 9.), 1)], "id double, x double, s string")
    source = """data running; set src; total+x; bad=missing(total); run;
                data retained; set src; retain total 0; total=total+x; bad=missing(total); run;"""
    src.createOrReplaceTempView("src")
    for strict in (False, True):
        run = job(source, "opt.spark_lazy_work=false;opt.spark_fidelity='strict'" if strict else "")
        if strict:
            run(spark)
            tables = {key: spark.table(key) for key in ["running", "retained"]}
        else:
            tables, _ = run(spark, inputs={"src": src})
        for name, expected in (("running", [1e308, None, 7., 7., 1e308, None, 9.]),
                               ("retained", [1e308] + [None]*6)):
            rows = tables[name].orderBy("id").collect()
            assert [(r.total, r.bad) for r in rows] == [(x, float(x is None)) for x in expected], rows


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        spark = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.ansi.enabled", "true").config("spark.sql.shuffle.partitions", "2")
                 .config("spark.sql.warehouse.dir", tmp + "/wh").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            dates(spark)
            print("Recurring dates and backfill passed", flush=True)
            overflow(spark)
            print("Overflow recovery passed", flush=True)
            boundaries(spark, tmp)
            print("WHERE, fixed fields and reference IDs passed", flush=True)
        finally:
            spark.stop()
