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

"""Execute both Spark targets and compare rows across the shared feature pipeline."""
from datetime import date
from pathlib import Path
import os
import subprocess
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[2]
LUA = r"""
local compiler = require('sas2pyspark')
local source_columns = {
  {name='seq', type='numeric'}, {name='id', type='numeric'},
  {name='period', type='numeric'}, {name='amount', type='numeric'},
  {name='text', type='character', length=8},
}
local source = [[
  %let include=1;
  %macro seed(out);
    %if &include = 1 %then %do;
      data &out.;
        set source;
        token=scan(text,2,',');
        letters=compress(text,',123');
        suffix=substr(text,2,2);
        find=index(text,',');
        match=prxmatch('/[abc]/i',text);
        joined=catx('-',letters,suffix);
        d=input('01JAN1960',date9.);
        display=put(d,date9.);
        format d date9.; informat d date9.;
        keep seq id period amount token letters suffix find match joined d display;
      run;
    %end;
  %mend seed;
  %seed(clean)
  data stacked;
    set clean clean;
    keep id;
  run;
  data interest;
    balance=100;
    do year=1 to 3;
      balance=round(balance*1.05, 0.01);
      output;
    end;
  run;
  data final_balance;
    balance=100;
    do year=1 to 3;
      balance=round(balance*1.05, 0.01);
    end;
  run;
  data array_loop;
    array amounts{0:2} amount0-amount2 (5);
    array labels[*] $4 label1-label2;
    array rates(2) _temporary_ (1.25 -2);
    amount0=amount0*2;
    do i=lbound(amounts)+1 to hbound(amounts);
      amounts[i]=amounts{i-1}*2 + rates(i);
      rates[i]=rates[i]+10;
      if i=1 then labels{i}='X';
      else labels(i)='Y';
    end;
    final=amounts[dim(amounts,1)-1];
    first_label=labels{1};
    after_rate=rates[2];
    drop i;
  run;
  data array_rows;
    set source(keep=seq amount);
    array columns[*] _numeric_;
    array factors{-1:0} _temporary_ (-2 3);
    array cells[2];
    do i=1 to dim(cells);
      cells[i]=columns[i]*factors[i-2.5];
      if seq < 0 then cells[seq]=99;
      output;
    end;
    keep seq i cells1 cells2;
  run;
  data row_functions;
    set source;
    length short $2;
    lo=min(amount, 2);
    hi=max(amount, 2);
    pick=coalesce(amount, 0);
    total=sum(amount, .);
    average=mean(amount, 1, .);
    present=n(amount, ., 1);
    absent=nmiss(amount, .);
    mixed=cmiss(amount, '  ', text);
    spread=range(amount, 2);
    short=coalescec('  ', ' XZ');
    padded=coalescec('', 'OK');
    keep seq lo hi pick total average present absent mixed spread short padded;
  run;
  proc sql;
    create table row_queries as
      select seq, min(amount, 2) as lo, max(amount, 2) as hi,
             coalesce(amount, 0) as pick, sum(amount, .) as total,
             mean(amount, 1, .) as average, n(amount, ., 1) as present,
             nmiss(amount, .) as absent, cmiss(amount, ' ', text) as mixed,
             range(amount, 2) as spread, coalesce(null, ' ', ' XZ') as label,
             coalescec(null, 'OK') as other_label,
             coalesce(sum(amount), 0) as group_total
      from source
      where nmiss(amount, .) >= 1
      group by id;
    create table row_summary as
      select id, min(amount) as lo, max(min(amount, 2)) as capped_max,
             max(amount) as hi, n(amount) as present, nmiss(amount) as absent,
             range(amount) as spread
      from source group by id;
    create table missing_rows as
      select min(., .) as lo, max(., .) as hi, coalesce(., .) as pick,
             sum(., .) as total, mean(., .) as average, range(., .) as spread,
             n(., .) as present, nmiss(., .) as absent, coalesce(' ', '') as label;
    create table calculated_amounts as
      select s.seq, coalesce(s.amount, 0) as amount,
             round(calculated amount / 200, .01) as fee,
             round(calculated amount + calculated fee, .01) as total
      from source as s order by s.seq;
  quit;
  proc format;
    value status 1='yes' 2-9='more' other='none';
    invalue points 'yes'=1 other=.;
  run;
  data ordered;
    set source;
    by id;
    old=lag(amount);
    delta=dif2(amount);
    retain prior 7;
    if amount > 1 then prior=amount;
    retain balance 4;
    balance=balance+amount;
    retain rating 'N';
    if amount > 2 then rating='Y';
    if first.id then total=0;
    total + amount;
    length group_seq 8;
    retain rounded 0;
    if first.id then do;
      group_seq=0;
      rounded=0;
    end;
    group_seq+1;
    rounded=round(rounded+amount/200,0.01);
  run;
  proc sort data=source out=keyed nodupkey dupout=key_dups tagsort; by id period; run;
  proc sort data=source out=winners(keep=id seq) nodupkey
      dupout=removed(keep=id seq amount rename=(seq=original_seq)); by descending id; run;
  proc sort data=source out=all_rows nodupkey dupout=no_dups; by seq; run;
  proc sort data=source out=adjacent nodup dupout=record_dups; by id; run;
  data keyed_order;
    set keyed;
    by id;
    previous=lag(seq);
    boundary=first.id;
  run;
  proc summary data=keyed nway;
    class id;
    var amount;
    output out=summary n=n mean=avg;
  run;
  proc means data=keyed;
    class id;
    var amount;
    output out=rollups sum=total;
  run;
  proc means data=keyed;
    var amount;
    output out=default_statistics;
  run;
  proc freq data=keyed;
    tables id*period / out=freq outpct;
  run;
  proc transpose data=keyed out=pivot;
    by id;
    id period;
    var amount;
  run;
  data extra;
    input id seq period amount text $;
    datalines;
3 6 1 4 c
3 7 2 . .
;
  run;
  proc append base=keyed data=extra; run;
  data labels;
    %do i=1 %to 2;
      label&i=put(&i,status.);
    %end;
    restored=input(label1,points.);
  run;
  data intervals;
    biweek=intnx('week2','01jan1960'd,1);
    shifted_week=intnx('week2.8','01jan1960'd,1);
    fiscal=intnx('year2.7','01jan2024'd,1);
    semimonth=intnx('semimonth2.2','01apr1997'd,4);
    tenday=intnx('tenday','31jan2024'd,1,'end');
    weekday=intnx('weekday','07may2005'd,1,'same');
    alternate=intck('weekday67w','04jan2024'd,'07jan2024'd);
    iso=intnx('yearv','31dec2020'd,1);
    retail=intnx('r445mon','04jan2021'd,1);
    retail454=intnx('r454qtr.2','10feb2021'd,0);
    retail544=intnx('r544mon','04jan2021'd,1);
    elapsed=intck('semiyear','31jan2024'd,'30jul2024'd,'c');
    second=intnx('second',hms(9,15,9.25),2,'same');
    hour=intnx('hour8.7','09:15:09't,1);
    dt=intnx('dtmonth2','31jan2024:05:30:00'dt,1,'same');
    month_end=intnx('month','31jan2024'd,1,'same');
    fractional_day=intnx('month',23000.5,1,'same');
    out_of_range=intnx('month',1000000001,1,'same');
  run;
  data numbered;
    set source(keep=id amount where=(amount > 1));
    if _N_ > 1;
    iteration=_N_;
  run;
  data repeated;
    set source;
    if seq >= 4;
    do visit=1 to 2;
      iteration=_N_;
      output;
    end;
    keep seq visit iteration;
  run;
  data one_iteration;
    do visit=1 to 2;
      iteration=_N_;
      output;
    end;
  run;
  data merge_iterations;
    merge source(in=seen_left) iteration_right;
    by id;
    if seen_left;
    iteration=_N_;
    keep seq iteration;
  run;
  proc sql; select label1,label2,restored from labels; quit;
]]
if arg[1]=='pyspark' then
  source=source..[[
    %let cutoff=%sysfunc(mdy(6,30,2024));
    %let label=%sysfunc(putn(&cutoff,date9.));
    %let word_count=%sysfunc(countw(a b c));
    proc sql noprint; select max(seq) into :last_seq trimmed from source; quit;
    data runtime_macro;
      set source;
      age=&last_seq-seq;
      words=&word_count;
      cutoff_label="&label";
      keep seq age words cutoff_label;
    run;
  ]]
end
local r = compiler.transpile(source, {
  dialect=arg[1],
  spark_code_style=arg[2],
  schema_provider={source=source_columns,iteration_right={{name='id',type='numeric'}}},
  observation_order={source={
    key='seq',stable=true,unique=true,source='metadata',sorted_by={'id'},synthetic=true,
  },iteration_right={sorted_by={'id'},unique_by={'id'}}},
  transpose_domains={keyed={period={
    {value=1,column_name='jan'}, {value=2,column_name='feb'},
  }}},
})
for _,d in ipairs(r.diagnostics) do
  io.stderr:write(d.span and d.span.start_line or 0,': ',d.code,' ',d.message,'\n')
end
assert(r.ok)
assert(r.ast.source_map and #r.ast.source_map>1)
local manifest=r.sql.output_manifest
assert(manifest.tables[1].columns[11].sas.format=='date9.')
assert(manifest.tables[1].columns[11].sas.informat=='date9.')
if r.sql.python then
  io.write(r.sql.python)
else
  for _,s in ipairs(r.sql.statements) do io.write(s.sql, '\0') end
end
"""


def compile_target(target, path, style="raw"):
    env = {**os.environ, "LUA_PATH": "./src/?.lua;./src/?/init.lua;;"}
    result = subprocess.run(
        ["lua", str(path), target, style], cwd=ROOT, env=env, capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def rows(spark, table, columns, order):
    return [tuple(row) for row in spark.table(table).select(*columns).orderBy(*order).collect()]


def sas_day(year, month, day):
    return (date(year, month, day) - date(1960, 1, 1)).days


def main():
    with TemporaryDirectory(prefix="sas2pyspark-shared-") as work_dir:
        directory = Path(work_dir)
        lua = directory / "compile.lua"
        lua.write_text(LUA)
        spark = (
            SparkSession.builder.master("local[2]").appName("sas2pyspark shared targets")
            .config("spark.sql.warehouse.dir", str(directory / "warehouse"))
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        try:
            results = []
            for target, style in (("spark", "raw"), ("pyspark", "raw"),
                                  ("spark", "clean"), ("pyspark", "clean")):
                generated = compile_target(target, lua, style)
                db = f"{target}_{style}_validation"
                spark.sql(f"CREATE DATABASE {db}")
                spark.sql(f"USE {db}")
                spark.sql("CREATE TABLE iteration_right USING PARQUET AS SELECT 0D AS id UNION ALL SELECT 2D AS id")
                spark.sql("""
                    CREATE TABLE source USING PARQUET AS
                    SELECT * FROM VALUES
                    (1D,1D,1D,1D,'A,1'), (2D,1D,1D,1D,'A,1'),
                    (3D,1D,2D,3D,'b,2'), (4D,2D,1D,2D,'c,3'),
                    (5D,2D,2D,CAST(NULL AS DOUBLE),'c,3')
                    AS input(seq,id,period,amount,text)
                """)
                if target == "spark":
                    query = None
                    for statement in generated.split("\0")[:-1]:
                        query = spark.sql(statement)
                else:
                    assert "spark.table(" in generated and "spark.sql(" in generated
                    assert ".unionByName(" in generated and "F.explode(F.col(" in generated
                    assert "CREATE TABLE `interest`" not in generated and "CREATE TABLE `final_balance`" not in generated
                    namespace = {}
                    exec(compile(generated, "generated_sas.py", "exec"), namespace)
                    [query] = namespace["run"](spark)
                    assert rows(spark, "runtime_macro", ["age", "words", "cutoff_label"], ["seq"]) == [
                        (5-i, 3, "30JUN2024") for i in range(1, 6)
                    ]
                assert tuple(query.first()) == ("yes", "more", 1)
                assert rows(spark, "numbered", ["id", "amount", "iteration"], ["id"]) == [(2, 2, 2)]
                assert spark.table("numbered").columns == ["id", "amount", "iteration"]
                assert rows(spark, "repeated", ["seq", "visit", "iteration"], ["seq", "visit"]) == [
                    (4, 1, 4), (4, 2, 4), (5, 1, 5), (5, 2, 5),
                ]
                assert rows(spark, "one_iteration", ["visit", "iteration"], ["visit"]) == [(1, 1), (2, 1)]
                assert rows(spark, "merge_iterations", ["seq", "iteration"], ["seq"]) == [
                    (i, i + 1) for i in range(1, 6)
                ]
                assert spark.table("keyed").count() == 6
                assert spark.table("adjacent").count() == 4
                for table in ("key_dups", "record_dups"):
                    assert spark.table(table).columns == ["seq", "id", "period", "amount", "text"]
                    assert rows(spark, table, ["seq", "id"], ["seq"]) == [(2, 1)]
                assert rows(spark, "winners", ["id", "seq"], ["seq"]) == [(1, 1), (2, 4)]
                assert rows(spark, "removed", ["id", "original_seq", "amount"], ["original_seq"]) == [
                    (1, 2, 1), (1, 3, 3), (2, 5, None)]
                assert spark.table("no_dups").count() == 0
                assert spark.table("no_dups").schema == spark.table("all_rows").schema
                assert spark.table("stacked").count() == 10
                assert rows(spark, "interest", ["year", "balance"], ["year"]) == [
                    (1, 105), (2, 110.25), (3, 115.76),
                ]
                assert tuple(spark.table("final_balance").select("year", "balance").first()) == (4, 115.76)
                array_loop = spark.table("array_loop")
                assert array_loop.columns == [
                    "amount0", "amount1", "amount2", "label1", "label2", "final", "first_label",
                    "after_rate",
                ]
                assert tuple(array_loop.first()) == (10, 21.25, 40.5, "X   ", "Y   ", 40.5, "X   ", 8)
                assert rows(spark, "array_rows", ["seq", "i", "cells1", "cells2"], ["seq", "i"]) == [
                    (seq, index, seq * -2, value if index == 2 else None)
                    for seq, value in enumerate((3, 3, 9, 6, None), start=1)
                    for index in (1, 2)
                ]
                columns = ["lo", "hi", "pick", "total", "average", "present", "absent", "mixed", "spread"]
                expected = [
                    (1, 2, 1, 1, 1, 2, 1, 1, 1),
                    (1, 2, 1, 1, 1, 2, 1, 1, 1),
                    (2, 3, 3, 3, 2, 2, 1, 1, 1),
                    (2, 2, 2, 2, 1.5, 2, 1, 1, 0),
                    (2, 2, 0, None, 1, 1, 2, 2, 0),
                ]
                data_rows = rows(spark, "row_functions", columns + ["short", "padded"], ["seq"])
                assert data_rows == [
                    row + (" X", "OK" + " " * 198) for row in expected
                ], data_rows
                assert rows(spark, "row_queries", columns + ["label", "other_label", "group_total"], ["seq"]) == [
                    row + (" XZ", "OK", total) for row, total in zip(expected, [5, 5, 5, 2, 2])
                ]
                assert rows(spark, "row_summary", ["id", "lo", "capped_max", "hi", "present", "absent", "spread"], ["id"]) == [
                    (1, 1, 2, 3, 3, 0, 2), (2, 2, 2, 2, 1, 1, 0),
                ]
                assert tuple(spark.table("missing_rows").first()) == (None,) * 6 + (0, 2, "")
                assert rows(spark, "calculated_amounts", ["amount", "fee", "total"], ["seq"]) == [
                    (1, 0.01, 1.01), (1, 0.01, 1.01), (3, 0.02, 3.02), (2, 0.01, 2.01), (0, 0, 0),
                ]
                assert rows(spark, "keyed_order", ["previous", "boundary"], ["seq"]) == [
                    (None,1), (1,0), (3,1), (4,0),
                ]
                summary = rows(spark, "summary", ["id", "_TYPE_", "_FREQ_", "n", "avg"], ["id"])
                assert summary == [(1, 1, 2, 2, 2), (2, 1, 2, 1, 2)]
                rollups = rows(spark, "rollups", ["id", "_TYPE_", "_FREQ_", "total"], ["id"])
                assert rollups == [(None, 0, 4, 6), (1, 1, 2, 4), (2, 1, 2, 2)]
                statistics = dict(rows(spark, "default_statistics", ["_STAT_", "amount"], ["_STAT_"]))
                assert statistics == {"N": 3, "MIN": 1, "MAX": 3, "MEAN": 2, "STD": 1}
                freq = rows(spark, "freq", ["id", "period", "COUNT", "PERCENT", "PCT_TABL", "PCT_ROW", "PCT_COL"], ["id", "period"])
                assert freq == [(id_, period, 1, 25, 25, 50, 50) for id_ in (1, 2) for period in (1, 2)]
                pivot = rows(spark, "pivot", ["id", "_NAME_", "jan", "feb"], ["id"])
                assert pivot == [(1, "amount", 1, 3), (2, "amount", 2, None)]
                ordered = rows(spark, "ordered", ["seq", "old", "delta", "prior", "total", "balance", "rating"], ["seq"])
                assert ordered == [
                    (1, None, None, 7, 1, 5, "N"), (2, 1, None, 7, 2, 6, "N"),
                    (3, 1, 2, 3, 5, 9, "Y"), (4, 3, 1, 2, 2, 11, "Y"),
                    (5, 2, None, 2, 2, None, "Y"),
                ]
                assert rows(spark, "ordered", ["group_seq", "rounded"], ["seq"]) == [
                    (1, 0.01), (2, 0.02), (3, 0.04), (1, 0.01), (2, None),
                ]
                clean = rows(spark, "clean", ["token", "letters", "suffix", "find", "match", "joined", "d", "display"], ["seq"])
                assert clean[0] == ("1", "A", ",1", 2, 1, "A-,1", 0, "01JAN1960")
                intervals = tuple(spark.table("intervals").first())
                assert intervals == (
                    9, 2, sas_day(2024, 7, 1), sas_day(1997, 7, 16),
                    sas_day(2024, 2, 10), sas_day(2005, 5, 9), 1,
                    sas_day(2021, 1, 4), sas_day(2021, 2, 1), sas_day(2021, 2, 1),
                    sas_day(2021, 2, 8), 0, 33311.25, 50400,
                    sas_day(2024, 3, 31) * 86400 + 19800, sas_day(2024, 2, 29), None, None,
                ), intervals
                schemas = [spark.table(name).schema for name in ("clean", "interest", "stacked", "ordered")]
                results.append((summary, rollups, freq, pivot, ordered, clean, intervals, schemas))
            assert all(result == results[0] for result in results)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
