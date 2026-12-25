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
  dialect='pyspark',spark_lazy_work=true,
  schema_provider={src={{name='seq',type='numeric'},{name='id',type='numeric'},
    {name='code',type='character',length=8},{name='amount',type='numeric'}}},
  transpose_domains={src={
    id={{value=2,column_name='two'},{value=1,column_name='one'},{value=3,column_name='three'}},
    code={{value='A',column_name='A.value'},{value='B',column_name='B_value'}},
  }},
  observation_order={src={key='seq',stable=true,unique=true,source='metadata',sorted_by={'id'}}}
})
for _,d in ipairs(r.diagnostics) do io.stderr:write(d.code,' ',d.message,'\\n') end
assert(r.ok)
io.write(r.sql.python)
"""

SOURCE = """
proc means data=src noprint; var amount; output out=totals
 n=n nmiss=missing_count sum=total mean=av var=variance median=med std=sd min=lo max=hi;run;
proc summary data=src missing; class id code;var amount;output out=subtotals sum=total;run;
proc summary data=src nway;class code;var amount;output out=detail sum=total;run;
proc means data=src noprint;by id;class code;var amount;output out=bygroup sum=total;run;
proc means data=src noprint;var id amount;output out=defaults;run;
proc freq data=src;tables code / out=counts;run;
proc freq data=src;tables id*code / out=matrix missing outpct;run;
data firsts(keep=id seq) others(keep=seq amount);set src;by id;
 if first.id then output firsts;else output others;run;
data tails;set src;by id; if first.id then total=0;total+amount; if last.id then output;run;
data earlier later;set src; prev=lag(amount); if prev>0 then output later;else output earlier;run;
data copies;set src;prev=lag(amount);if id=1 then output;amount=99;if id=1 then output;run;
data bytes;set src;
 pos=index("éa1","a"); found=find("éa1","A","i"); n=anydigit("éa1"); back=anyalpha("éa1",-4);
 digit=notdigit("12é"); ch=scan("a1b2",2,"","d"); cnt=countw("a1b2","","d");
 rev=reverse("abc"); l=left("  é"); r=right("é  ");
run;
data handles;set src;
 handle=prxparse("/(a)/");matched=prxmatch(handle,code);capture=prxposn(handle,1,code);
run;
data words;set src;
 word=scan(code,-1,",");wc=countw(code,",");pos=index(code,"b");found=find(code,"B","i");
 emptyword=scan(code,2,",","m");allwords=countw(code,",","m");
 dt=dhms(amount,2,3,4);d=datepart(dt);s=timepart(dt);m=month(amount);
 q=intnx("qtr",amount,1);w=intck("week",amount,amount+7);
run;
proc sql;
 create table dates as select seq, put(intnx("qtr",amount,1),date9.) as nextq,
 intnx("month2",amount,1) as nextpair, intnx("dtday",amount,1) as nextdt,
 intck("qtr",amount,amount+100) as qcount, month(amount) as m,
 scan(code,1,",") as firstword, countw(code,",") as wc, find(code,"b") as idx
 from src where index(code,"a")>0;
 create table dynamic as select seq,intnx(code,amount,1) as shifted from src where code="year";
quit;
"""


def compile_job(source=SOURCE, lazy=True, work_format="native"):
    options = (f"spark_lazy_work=true,spark_work_format='{work_format}'," if lazy
               else "spark_profile='minio-delta',spark_fidelity='idiomatic',")
    lua = LUA.replace("spark_lazy_work=true,", options)
    code = subprocess.check_output(["lua", "-e", lua], input=source, text=True, cwd=ROOT)
    for token in ("spark.sql(", "F.expr(", ".selectExpr("):
        assert token not in code, code
    scope = {}
    exec(compile(code, "native.py", "exec"), scope)
    return scope["run"]


def verify(spark, run, directory):
    src = spark.createDataFrame([
        (1., None, None, None), (2., 1., "a,,b", 0.), (3., 1., "a,,b ", 2.),
        (4., 1., "year", 4.), (5., 2., "   ", 6.), (6., 2., "c", None),
    ], "seq double, id double, code string, amount double").repartition(2)
    frames, _ = run(spark, inputs={"src": src})

    def seqs(name):
        return [r.seq for r in frames[name].orderBy("seq").collect()]

    t = frames["totals"].first()
    assert (t._TYPE_, t._FREQ_, t.n, t.missing_count, t.total, t.av, t.med, t.lo, t.hi) == (0, 6, 4, 2, 12, 3, 3, 0, 6), t
    assert abs(t.variance - 20/3) < 1e-10 and abs(t.sd**2 - t.variance) < 1e-10
    subtotals = frames["subtotals"].collect()
    assert [sum(r._FREQ_ for r in subtotals if r._TYPE_ == i) for i in range(4)] == [6]*4
    assert [(r.total, r._FREQ_) for r in subtotals if r._TYPE_ == 1 and r.code is None] == [(6, 2)]
    assert {r.code.strip(): r.total for r in frames["detail"].collect()} == {"a,,b": 2, "year": 4, "c": 0}
    by = frames["bygroup"].collect()
    assert sorted((r.id, r.total) for r in by if r._TYPE_ == 0) == [(1, 6), (2, 0)], by
    stats = {r._STAT_: r for r in frames["defaults"].collect()}
    assert set(stats) == {"N", "MIN", "MAX", "MEAN", "STD"}
    assert stats["N"].amount == 4 and stats["MEAN"].id == 1.4
    counts = {r.code: r for r in frames["counts"].collect()}
    assert len(counts) == 4 and counts["a,,b"].COUNT == 2 and counts["a,,b"].PERCENT == 50
    assert counts[None].COUNT == 2 and counts[None].PERCENT is None
    cells = frames["matrix"].collect()
    cell = next(r for r in cells if r.id == 2 and r.code is None)
    assert cell.PCT_ROW == cell.PCT_COL == 50 and abs(cell.PCT_TABL-100/6) < 1e-9
    assert seqs("firsts") == [1, 2, 5] and seqs("others") == [3, 4, 6]
    assert frames["others"].columns == ["seq", "amount"]
    assert [(r.seq, r.total) for r in frames["tails"].orderBy("seq").collect()] == [(1, 0), (4, 6), (6, 6)]
    assert seqs("later") == [4, 5, 6] and seqs("earlier") == [1, 2, 3]
    assert sorted(r.amount for r in frames["copies"].collect()) == [0, 2, 4, 99, 99, 99]
    b = frames["bytes"].first()
    assert (b.pos, b.found, b.n, b.back, b.digit, b.ch, b.cnt) == (3, 3, 4, 3, 3, "b", 2), b
    assert (b.rev, b.l, b.r) == ("cba", "é", "  é"), b
    assert frames["handles"].orderBy("seq").collect()[1].capture == "a"
    w = frames["words"].orderBy("seq").collect()[1]
    assert (w.word, w.wc, w.pos, w.found, w.emptyword, w.allwords) == ("b", 2, 4, 4, None, 3), w
    assert (w.d, w.s, w.m, w.q, w.w) == (0, 7384, 1, 91, 1), w
    dates = frames["dates"].orderBy("seq").collect()
    assert (dates[0].nextq, dates[0].nextpair, dates[0].nextdt, dates[0].qcount) == ("01APR1960", 60, 86400, 1)
    assert (dates[0].firstword, dates[0].wc, dates[0].idx) == ("a", 2, 4)
    assert frames["dynamic"].first().shifted == 366
    for name in ("dates", "words", "bytes", "matrix", "bygroup", "firsts"):
        plan = frames[name]._jdf.queryExecution().executedPlan().toString()
        assert "BatchEvalPython" not in plan and "ArrowEvalPython" not in plan, name
    path = directory + "/counts"
    frames["counts"].write.format("delta").save(path)
    restored = spark.read.format("delta").load(path).collect()
    assert len(restored) == 4
    missing = next(row for row in restored if row.code is None)
    assert missing.COUNT == 2 and missing.PERCENT is None


def verify_transpose(spark):
    schema = "seq double, id double, code string, amount double"
    src = spark.createDataFrame([
        (1., 1., "A", 10.), (2., 1., "A ", None), (3., 1., "B", 20.),
        (4., 2., "B ", 40.), (5., 2., " ", 99.), (6., 2., None, 98.),
    ], schema).repartition(2)
    source = """
    proc transpose data=src out=wide let name=metric; by id; id code; var amount seq; run;
    """
    run = compile_job(source)
    wide = run(spark, inputs={"src": src})[0]["wide"]
    assert wide.columns == ["id", "metric", "A.value", "B_value"], wide.columns
    assert [tuple(r) for r in wide.orderBy("id", "metric").collect()] == [
        (1., "amount", None, 20.), (1., "seq", 2., 3.),
        (2., "amount", None, 40.), (2., "seq", None, 4.),
    ]
    assert "Python" not in wide._jdf.queryExecution().executedPlan().toString()

    plain = "proc transpose data=src out=wide; id id; var code; run;"
    run = compile_job(plain, work_format="sas")  # compare exact padding with the SQL result
    unique = spark.createDataFrame([(1., 1., "A", 10.), (2., 2., None, None), (3., None, "C", 0.)], schema)
    result = run(spark, inputs={"src": unique})[0]["wide"]
    assert result.columns == ["_NAME_", "two", "one", "three"]
    assert tuple(result.first()) == ("code", " "*8, "A", " "*8)
    assert not run(spark, inputs={"src": unique.limit(0)})[0]["wide"].collect()
    assert not run(spark, inputs={"src": unique.filter("id is null")})[0]["wide"].collect()

    sql = LUA.replace("r.sql.python", "r.sql.statements[1].sql")
    reference_sql = subprocess.check_output(["lua", "-e", sql], input=plain, text=True, cwd=ROOT)
    unique.createOrReplaceTempView("src")
    expected = spark.sql(reference_sql).collect()
    assert result.collect() == expected
    compile_job(plain, lazy=False)(spark, partitions={})
    assert spark.sql("DESCRIBE DETAIL wide").first().format == "delta"
    assert spark.table("wide").collect() == expected

    bad_inputs = [
        (src.filter("id = 1"), "Duplicate PROC TRANSPOSE ID"),
        (spark.createDataFrame([(1., 4., "A", 10.)], schema), "Unexpected PROC TRANSPOSE ID"),
    ]
    for data, message in bad_inputs:
        try:
            run(spark, inputs={"src": data})[0]["wide"].count()
        except Exception as error:
            assert message in str(error), error
        else:
            raise AssertionError(f"Missing runtime error for {message}")


if __name__ == "__main__":
    run = compile_job()
    with TemporaryDirectory() as tmp:
        session = (SparkSession.builder.master("local[2]")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.sql.catalogImplementation", "in-memory")
                   .config("spark.sql.warehouse.dir", tmp)
                   .config("spark.ui.showConsoleProgress", "false")
                   .config("spark.sql.shuffle.partitions", 2)
                   .config("spark.databricks.delta.snapshotPartitions", 2).getOrCreate())
        session.sparkContext.setLogLevel("ERROR")
        try:
            verify(session, run, tmp)
            verify_transpose(session)
            print("Native procedures, windows and functions passed", session.version)
        finally:
            session.stop()
