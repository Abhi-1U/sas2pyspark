-- MIT License
--
-- Copyright (c) 2026 Abhishek Ulayil
--
-- Permission is hereby granted, free of charge, to any person obtaining a copy
-- of this software and associated documentation files (the "Software"), to deal
-- in the Software without restriction, including without limitation the rights
-- to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
-- copies of the Software, and to permit persons to whom the Software is
-- furnished to do so, subject to the following conditions:
--
-- The above copyright notice and this permission notice shall be included in all
-- copies or substantial portions of the Software.
--
-- THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
-- IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
-- FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
-- AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
-- LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
-- OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
-- SOFTWARE.

local compiler=require('sas2pyspark')
local schema={['work.sales']={{name='zone',type='character',length=6},{name='amount',type='numeric'}}}

local function compile(source,profile,mode)
  local r=compiler.transpile(source,{dialect='pyspark',spark_profile=profile or 'minio-delta',
    spark_fidelity=mode or 'idiomatic',schema_provider=schema})
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  return r.sql.python,r.sql
end
local source=[[
%let zones=RED BLUE;
%macro totals(names=);
  %local i z;
  %let i=1;
  %do %while(%length(%scan(&names,&i)) > 0);
    %let z=%scan(&names,&i);
    proc sql;
    create table work.Summary_&z as
      select zone, count(*) as cnt, min(amount) as start_date format=date9.
      from work.sales where zone="&z" group by zone;
    quit;
    %let i=%eval(&i+1);
  %end;
%mend;
%totals(names=&zones)
]]
local stack=[[
%macro combine(names=);
  %local i n;
  %let n=%sysfunc(countw(&names));
  data work.combined;
  set
    %do i=1 %to &n;
      work.Summary_%scan(&names,&i)
    %end;
  ;
  run;
%mend;
%combine(names=&zones)
]]

describe('list-driven Python macros',function()
  it('binds one source list to the group filter and table template in both profiles',function()
    for _,profile in ipairs({'minio-hive','minio-delta'}) do
      local job,sql=compile(source,profile)
      assert.matches('def macro_totals(spark, items, *, write_table)',job,1,true)
      assert.matches('SAS_ZONES: Sequence[str] = ("RED", "BLUE",)',job,1,true)
      assert.matches('SAS.macro_tables(items, "work.Summary_", ""',job,1,true)
      assert.matches('parser.add_argument("--sas-zones", nargs="+"',job,1,true)
      assert.is_nil(job:find('"--sas-z"',1,true))
      assert.is_nil(job:find('Summary_RED',1,true))
      assert.matches('.groupBy(F.rtrim(',job,1,true)
      assert.matches('metadata={"sas_format": "date9."}',job,1,true)
      assert.equals(1,select(2,job:gsub('%.groupBy%(','')))
      assert.equals(2,#sql.statements)
      assert.equals(2,#sql.output_manifest.tables)
    end
  end)

  it('shares one parameter between the producer and a macro-generated SET',function()
    local job=compile(source..stack)
    assert.matches('def macro_combine(',job,1,true)
    assert.matches('SAS.align_column_schema(',job,1,true)
    assert.matches('macro_combine(spark, sas_zones, target="work.combined")',job,1,true)
    assert.equals(1,select(2,job:gsub('SAS_ZONES:','')))
    assert.is_nil(job:find('Summary_BLUE',1,true))
  end)

  it('supports one default item and reuses a helper across calls',function()
    local job=compile((source:gsub('RED BLUE','RED'))..'%let more=GREEN GOLD; %totals(names=&more)')
    assert.equals(1,select(2,job:gsub('def macro_totals%(','')))
    assert.matches('SAS_MORE: Sequence[str]',job,1,true)
    assert.matches('SAS_ZONES: Sequence[str] = ("RED",)',job,1,true)
  end)

  it('does not couple unrelated substitutions or change strict expansion',function()
    local other=source:gsub('%%let z=%%scan','%%let other=%%scan(&names,&i); %%let z=%%scan')
      :gsub('Summary_&z','Summary_&other')
    local unrelated=compile(other)
    assert.is_nil(unrelated:find('def macro_totals',1,true))
    local strict=compile(source,'minio-delta','strict')
    assert.matches('work.Summary_RED',strict,1,true)
    assert.is_nil(strict:find('sas_zones',1,true))
  end)
end)

describe('PySpark LIBNAME handling',function()
  it('skips library configuration before expanding paths or engine options',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local job=compile([[
        %let lib=work;
        LiBnAmE &lib. "&root./sales;archive" /* ; */ access=readonly;
        libname other oracle path=%unknown(&connection);
        data out; set &lib..sales; run;
      ]],'generic',mode)
      assert.matches('sales',job,1,true)
      assert.is_nil(job:find('archive',1,true))
    end
  end)

  it('ignores LIBNAME in a macro branch without consuming subsequent statements',function()
    local job=compile([[
      %macro load();
        %if 1 %then libname work "&unavailable.";
        %else libname work clear;
        data out; set work.sales; run;
      %mend;
      %load();
    ]])
    assert.matches('sales',job,1,true)
  end)

  it('preserves ordinary variables, quoted text and original line numbers',function()
    local result=compiler.transpile([[libname work '/tmp/sas';
data out;
  libname = "libname demo;"; libname2=1;
run;]],{dialect='pyspark'})
    assert.is_true(result.ok)
    assert.equals(2,result.ast.units[1].span.start_line)
    assert.matches('libname demo;',result.sql.python,1,true)
    assert.matches('libname2',result.sql.python,1,true)
  end)

  it('still diagnoses an unresolved reference outside LIBNAME',function()
    local result=compiler.transpile([[libname work "&path.";
data out; set &missing..sales; run;]],{dialect='pyspark'})
    assert.is_false(result.ok)
    assert.equals('MACRO-SUBSET',result.diagnostics[1].code)
    assert.equals(2,result.diagnostics[1].span.start_line)
  end)
end)

describe('PySpark OPTIONS handling',function()
  it('warns for skipped session options without expanding their values',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local result=compiler.transpile([[
        OpTiOnS /* ; */ compress=yes obs=10 title="a;b" fmtsearch=(work &unknown.);
        data out; set work.sales; run;
        options nofmterr;
        proc sql; create table totals as select count(*) as n from work.sales; quit;
      ]],{dialect='pyspark',spark_fidelity=mode,schema_provider=schema})
      assert.is_true(result.ok)
      assert.equals(2,#result.diagnostics)
      for _,d in ipairs(result.diagnostics) do assert.equals('SAS-OPTIONS-IGNORED',d.code) end
      assert.equals(2,#result.ast.units)
      assert.is_nil(result.sql.python:find('unknown',1,true))
    end
  end)

  it('preserves assignments and text while skipping a macro branch option',function()
    local code=compile([[
      %macro load();
        %if 1 %then options obs=&unknown.;
        data out; set work.sales; options = "options obs=5;"; options2=1; run;
      %mend;
      %load();
    ]])
    assert.matches('options obs=5;',code,1,true)
    assert.matches('options2',code,1,true)
  end)

  it('detects plain OPTIONS without a macro or other preprocessing trigger',function()
    local r=compiler.transpile('options compress=yes;\ndata out; set work.sales; run;',
      {dialect='pyspark',schema_provider=schema})
    assert.is_true(r.ok)
    assert.equals(2,r.ast.units[1].span.start_line)
  end)
end)
