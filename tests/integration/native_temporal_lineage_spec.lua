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
local schema={source={
  {name='id',type='numeric'},
  {name='event',type='numeric',format='DATE9.'},
  {name='cutoff',type='numeric',informat='YYMMDD10.'},
  {name='stamp',type='numeric',format='DATETIME20.'},
  {name='raw',type='numeric'},
  {name='other',type='numeric'},
},timing={
  {name='clock',type='numeric',semantic_kind='time'},
  {name='formatted',type='numeric',format='TIME8.'},
}}

local function compile(code,mode)
  return compiler.transpile(code,{
    dialect='pyspark',spark_fidelity='idiomatic',spark_lazy_work=true,spark_native_inputs=true,
    spark_temporal_mode=mode or 'native',stop_after='optimize',schema_provider=schema,
    observation_order={source={key='id',stable=true,unique=true,source='metadata'}},
  })
end

local function kinds(result,name)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  local out={}
  for _,col in ipairs(result.semantic.output_schema['work.'..name]) do
    out[col.name]=col.semantic_kind or col.type
  end
  return out
end

describe('Native calendar type lineage',function()
  it('distinguishes timestamps and dates from offsets, counts and durations',function()
    local r=compile([[
      data times;
        set source;
        format recorded datetime20.;
        informat parsed date9.;
        recorded=raw; parsed=raw; copied=parsed;
        opening='01jan1960'd; closing='31jan2025:12:00:00'dt;
        due=event+30; earlier=stamp-60; midnight=dhms(event,0,0,0); day=datepart(stamp);
        next=intnx('dtmonth',stamp,1,'same'); span=intck('day',event,cutoff);
        seconds=stamp-earlier; days=cutoff-event; prior=lag(event); difference=dif(event);
        first=min(event,cutoff); last=max(stamp,closing);
        if id=1 then candidate=.; else candidate=stamp;
      run;
    ]])
    assert.same({id='numeric',event='date',cutoff='date',stamp='datetime',raw='numeric',other='numeric',
      recorded='datetime',parsed='date',copied='date',opening='date',closing='datetime',due='date',
      earlier='datetime',midnight='datetime',day='date',next='datetime',span='numeric',
      seconds='numeric',days='numeric',prior='date',difference='numeric',first='date',last='datetime',
      candidate='datetime'},kinds(r,'times'))
    assert.same({event='date',cutoff='date',stamp='datetime'},
      r.optimized_ir.subgraphs[1].external_inputs['work.source'].temporal)
  end)

  it('carries SQL aliases through a second query without retyping the source',function()
    local r=compile([[
      proc sql;
        create table selected as select event as opened, stamp as posted,
          raw as calendar format=date9., raw as quantity,
          intnx('day',event,1) as tomorrow, datepart(stamp) as day,
          case when id=0 then . else stamp end as candidate,
          intnx('month',calculated calendar,1,'same') as due from source;
        create table bounds as select min(opened) as low, max(posted) as high,
          count(opened) as n, range(opened) as width from selected;
      quit;
    ]])
    assert.same({opened='date',posted='datetime',calendar='date',quantity='numeric',
      tomorrow='date',day='date',candidate='datetime',due='date'},kinds(r,'selected'))
    assert.same({low='date',high='datetime',n='numeric',width='numeric'},kinds(r,'bounds'))
    assert.equals('date',r.semantic.steps[1].plan.columns[5].expr.args[2].type.semantic_kind)
    assert.equals('datetime',r.semantic.steps[1].plan.columns[6].expr.args[1].type.semantic_kind)
  end)

  it('applies late INFORMAT metadata and infers the first nonmissing calendar assignment',function()
    local r=compile([[
      data converted;
        set source(keep=id raw);
        registered=raw;
        informat raw datetime20.;
        posted=.;
        if id>1 then posted=registered;
      run;
    ]])
    assert.same({id='numeric',raw='datetime',registered='datetime',posted='datetime'},kinds(r,'converted'))
    assert.same({event='date',cutoff='date',stamp='datetime',raw='datetime'},
      r.optimized_ir.subgraphs[1].external_inputs['work.source'].temporal)
  end)

  it('infers the units of unformatted inputs used directly in a calendar interval',function()
    local r=compile([[
      data stage; set source(keep=raw other); run;
      proc sql; create table counts as
        select intck('month',raw,event) as months, intck('dtday',stamp,other) as days from source;
      quit;
    ]])
    assert.same({raw='date',other='datetime'},kinds(r,'stage'))
    assert.same({months='numeric',days='numeric'},kinds(r,'counts'))
    for _,graph in ipairs(r.optimized_ir.subgraphs) do
      local fields=graph.external_inputs['work.source'].temporal
      assert.equals('date',fields.raw)
      assert.equals('datetime',fields.other)
    end
    assert.is_nil(schema.source[5].semantic_kind)
  end)

  it('infers direct calendar comparisons on either side in DATA and SQL filters',function()
    local programs={
      [[data filtered; set source(keep=raw other);
          where raw >= '01jan2026'd and '31jan2026:18:00:00'dt > other; run;]],
      [[proc sql; create table filtered as select raw, other from source
          where '01jan2026'd <= raw and other < '31jan2026:18:00:00'dt; quit;]],
    }
    for _,code in ipairs(programs) do
      local r=compile(code)
      assert.same({raw='date',other='datetime'},kinds(r,'filtered'))
      local fields=r.optimized_ir.subgraphs[1].external_inputs['work.source'].temporal
      assert.equals('date',fields.raw)
      assert.equals('datetime',fields.other)
    end
  end)

  it('does not infer calendar inputs from arithmetic or time-only literals',function()
    local r=compile([[
      data filtered; set source(keep=raw other);
        where raw + 1 >= '01jan2026'd and other < '12:00:00't;
      run;
    ]])
    assert.same({raw='numeric',other='numeric'},kinds(r,'filtered'))
  end)

  it('propagates late units through SET and SQL UNION without changing an earlier numeric producer',function()
    for _,stack in ipairs{
      'data joined; set derived source(keep=raw other); run;',
      'proc sql; create table joined as select raw,other from derived union all select raw,other from source; quit;',
    } do
      local r=compile('data derived; raw=0; other=0; run; '..stack..[[
        data used; set joined; yr=year(raw); day=datepart(other); run;
      ]])
      assert.same({raw='numeric',other='numeric'},kinds(r,'derived'))
      assert.same({raw='date',other='datetime'},kinds(r,'joined'))
      local temporal=r.optimized_ir.subgraphs[2].external_inputs['work.source'].temporal
      assert.equals('date',temporal.raw)
      assert.equals('datetime',temporal.other)
    end
  end)

  it('diagnoses conflicting calendar units across SET and SQL UNION',function()
    for _,source in ipairs{
      'data joined; set source(keep=event) source(keep=stamp rename=(stamp=event)); run;',
      'proc sql; create table joined as select event from source union all select stamp from source; quit;',
    } do
      local result=compile(source)
      assert.is_false(result.ok)
      assert.equals('SEM-TEMPORAL-CONFLICT',result.diagnostics[1].code)
    end
  end)

  it('preserves explicit non-calendar units in a literal comparison',function()
    local r=compile([[
      proc sql; create table filtered as select clock, formatted from timing
        where clock < '01jan2026'd and formatted < '01jan2026:12:00:00'dt;
      quit;
    ]])
    assert.same({clock='time',formatted='numeric'},kinds(r,'filtered'))
    assert.is_nil(r.optimized_ir.subgraphs[1].external_inputs['work.timing'].temporal)
  end)

  it('diagnoses contradictory day and second units and leaves SAS mode unchanged',function()
    local code=[[
      data a; set source; m=month(raw); run;
      proc sql; create table b as select datepart(raw) as d from source; quit;
    ]]
    local result=compile(code)
    assert.is_false(result.ok)
    assert.equals('SEM-TEMPORAL-CONFLICT',result.diagnostics[1].code)
    local sas=compile(code,'sas')
    assert.equals('numeric',kinds(sas,'a').raw)
    assert.is_nil(sas.optimized_ir.subgraphs[1].external_inputs['work.source'].temporal)
  end)
end)
