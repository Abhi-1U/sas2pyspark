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
  create table grouped_codes as select code, count(*) as n from src group by code;
  create table unique_codes as select distinct code from src;
  create table reversed_range as select seq from src where amount between 3 and 1;
  create table reversed_out as select seq from src where amount not between 3 and 1;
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
    assert [r.code for r in frames["chars"].orderBy("code").collect()] == [None, "a", "b"]
    assert values("median_rows", "m") == [1] * 6
    assert [r.total for r in frames["joined"].orderBy("seq").collect()] == [6, 6, 6, 6, 5, None]
    assert frames["above_avg"].columns == src.columns
    assert sorted(values("above_avg")) == [2, 5]
    assert [(r.code, r.n) for r in frames["grouped_codes"].orderBy("code").collect()] == [
        (None, 2), ("a", 3), ("b", 1)]
    assert [r.code for r in frames["unique_codes"].orderBy("code").collect()] == [None, "a", "b"]
    assert sorted(values("reversed_range")) == [1, 2, 3, 4]
    assert sorted(values("reversed_out")) == [5, 6]
    assert sorted(values("outside")) == [5, 6]


def verify_sql_fallback(spark):
    source = """
    proc sql;
      create table grouped as select code, count(*) as n from src
        where amount between seq and id group by code;
      create table codes as select distinct code from src;
    quit;
    """
    lua = LUA.replace("io.write(r.sql.python)",
                      "for _,s in ipairs(r.sql.statements) do io.write(s.sql) end")
    sql = subprocess.check_output(["lua", "-e", lua], input=source, text=True, cwd=ROOT)
    rows = [(3., 1., "A", 1.), (1., 3., "A ", 3.), (2., 2., " A", 2.),
            (3., 1., None, 2.), (3., 1., "", 2.), (3., 1., "  ", 4.)]
    spark.createDataFrame(rows, "seq double, id double, code string, amount double").createOrReplaceTempView("src")
    grouped, codes = [spark.sql(q) for q in sql.split(";") if q.strip()]
    assert sorted(tuple(r) for r in grouped.collect()) == [("", 2), (" A", 1), ("A", 2)]
    assert sorted(r.code for r in codes.collect()) == ["", " A", "A"]


def verify_declarations(spark):
    source = """
    data template;
      format seq 8. id 8.;
      informat code $char8.;
      length amount 8;
      stop;
    run;
    data one; format opened date9. status $12.; informat closed yymmdd10. note $char5.; length extra 8; run;
    data populated; format code $8.; set src; informat id 8.; format opened date9.; length extra $5; run;
    data empty; set src(obs=0); informat added $char7.; run;
    data removed; set src; delete; run;
    data checked; format opened date9.; informat txt $char5.; flag=missing(opened); copied=txt; run;
    data before_append; set template; run;
    proc append base=template data=src; run;
    """
    src = spark.createDataFrame([(1., 2., "A", 5.), (2., 3., "B", None)],
                                "seq double, id double, code string, amount double")
    code = subprocess.check_output(["lua", "-e", LUA], input=source, text=True, cwd=ROOT)
    assert "# WARNING SAS-UNINITIALIZED" in code and ".unionByName(" in code
    scope = {}
    exec(code, scope)
    frames, _ = scope["run"](spark, inputs={"src": src})
    assert frames["one"].columns == ["opened", "status", "closed", "note", "extra"]
    assert [tuple(r) for r in frames["one"].collect()] == [(None, None, None, None, None)]
    assert frames["populated"].columns == ["code", "seq", "id", "amount", "opened", "extra"]
    assert [(r.code, r.id, r.opened, r.extra) for r in frames["populated"].orderBy("seq").collect()] == [
        ("A", 2, None, None), ("B", 3, None, None)]
    for name in ("empty", "removed", "before_append"):
        assert frames[name].count() == 0
    assert tuple(frames["checked"].first()) == (None, None, 1, None)
    assert frames["empty"].columns == src.columns + ["added"]
    assert frames["before_append"].dtypes == src.dtypes
    assert frames["template"].orderBy("seq").collect() == src.orderBy("seq").collect()

    strict = LUA.replace("spark_lazy_work=true", "spark_fidelity='strict'")
    program = """
    data strict_template; format opened date9.; informat txt $char5.; length id 8; stop; run;
    data strict_one; format opened date9.; informat txt $char5.; length id 8; run;
    """
    scope = {}
    exec(subprocess.check_output(["lua", "-e", strict], input=program, text=True, cwd=ROOT), scope)
    scope["run"](spark)
    assert spark.table("strict_template").count() == 0
    assert spark.table("strict_template").dtypes == spark.table("strict_one").dtypes
    assert tuple(spark.table("strict_one").first()) == (None, " " * 5, None)


def verify_set_bounds(spark):
    source = """
    data segment(drop=stale);
      set src(firstobs=2 obs=3 where=(amount>1) drop=old) nobs=full_count;
      total=full_count;
      twice=full_count+full_count;
    run;
    data tail; set src(firstobs=5 drop=seq) nobs=unused; run;
    data zero; set src(obs=0); run;
    data combined; set src(obs=1) src(firstobs=6) nobs=n; total=n; run;
    data sample; set lookup(obs=2); run;
    """
    src = spark.createDataFrame([(float(i), float(i), "A", float(i)) for i in (5, 1, 4, 2, 6, 3)],
                                "seq double, id double, code string, amount double").repartition(2)
    src.createOrReplaceTempView("src")
    code = subprocess.check_output(["lua", "-e", LUA], input=source, text=True, cwd=ROOT)
    assert code.count("SAS-ORDER-004") == 1 and "SEM-PROJECTION" in code, code
    assert code.count(".count()") == 2, code
    scope = {}
    exec(code, scope)
    frames, _ = scope["run"](spark, inputs={"src": src, "lookup": src.select("id")})
    def check_segment(frame):
        assert frame.columns == ["seq", "id", "code", "amount", "total", "twice"]
        assert [(r.seq, r.total, r.twice) for r in frame.collect()] == [(3, 6, 12), (4, 6, 12)]
    check_segment(frames["segment"])
    assert [r.id for r in frames["tail"].collect()] == [5, 6]
    assert "seq" not in frames["tail"].columns
    assert frames["zero"].count() == 0 and frames["sample"].count() == 2
    assert sorted((r.seq, r.total) for r in frames["combined"].collect()) == [(1, 12), (6, 12)]
    lua = LUA.replace("io.write(r.sql.python)", "io.write(r.sql.statements[1].sql)")
    check_segment(spark.sql(subprocess.check_output(["lua", "-e", lua], input=source, text=True, cwd=ROOT)))

    strict = LUA.replace("spark_lazy_work=true", "spark_fidelity='strict'")
    program = """
    data bounded;
      set src(firstobs=2 obs=3 drop=stale) nobs=n;
      where amount>1;
      total=n;
    run;
    """
    code = subprocess.check_output(["lua", "-e", strict], input=program, text=True, cwd=ROOT)
    assert "# WARNING SEM-PROJECTION" in code and ".count()" in code
    scope = {}
    exec(code, scope)
    scope["run"](spark)
    assert sorted((r.seq, r.total) for r in spark.table("bounded").collect()) == [(3, 6), (4, 6)]


def verify_text_dates(spark):
    spark.conf.set("spark.sql.ansi.enabled", "true")
    source = """
    options compress=yes obs=1;
    data dates;
      set src;
      d=mdy("02", '29', code);
    run;
    options symbolgen;
    proc sql;
      create table sql_dates as select seq, mdy('2', 29, code) as d from src;
    quit;
    """
    src = spark.createDataFrame([(float(i), 1., code, 2.) for i, code in
                                 enumerate([" 2024 ", "2023", "oops", "", None])],
                                "seq double, id double, code string, amount double")
    scope = {}
    exec(subprocess.check_output(["lua", "-e", LUA], input=source, text=True, cwd=ROOT), scope)
    frames, _ = scope["run"](spark, inputs={"src": src})
    expected = [23435, None, None, None, None]  # 29 Feb 2024, then invalid or missing
    for name in ("dates", "sql_dates"):
        assert [r.d for r in frames[name].orderBy("seq").collect()] == expected
    src.createOrReplaceTempView("src")
    lua = LUA.replace("io.write(r.sql.python)", "io.write(r.sql.statements[2].sql)")
    sql = subprocess.check_output(["lua", "-e", lua], input=source, text=True, cwd=ROOT)
    assert [r.d for r in spark.sql(sql).orderBy("seq").collect()] == expected


def verify_assignments(spark):
    source = """
    data checked;
      set src;
      code=input(code,8.);
      id=put(id,z4.);
      product=amount*2;
      quotient=amount/0.1;
      total=amount+amount;
      difference=amount-(-amount);
      if missing(product) then flag=1; else flag=0;
    run;
    """
    lua = LUA.replace("dialect='pyspark'", "dialect='pyspark',spark_fidelity='idiomatic'")
    scope = {}
    exec(subprocess.check_output(["lua", "-e", lua], input=source, text=True, cwd=ROOT), scope)
    src = spark.createDataFrame([(1., 42., "000123", 1e308), (2., 7., "bad", 2.)],
                                "seq double, id double, code string, amount double")
    frames, _ = scope["run"](spark, inputs={"src": src})
    checked = frames["checked"]
    assert dict(checked.dtypes)["id"] == "double" and dict(checked.dtypes)["code"] == "string"
    large, small = checked.orderBy("seq").collect()
    assert large.code == "     123" and large.id == 42, large
    assert small.code.strip() == "." and small.id == 7, small
    assert large.flag == 1 and small.flag == 0
    assert all(large[c] is None for c in ("product", "quotient", "total", "difference")), large
    assert (small.product, small.quotient, small.total, small.difference) == (4, 20, 4, 4)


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
            verify_declarations(session.newSession())
            verify_set_bounds(session.newSession())
            verify_text_dates(session.newSession())
            verify_sql_fallback(session)
            verify_assignments(session)
            verify(session, job)
            print("Native queries passed", session.version)
        finally:
            session.stop()
