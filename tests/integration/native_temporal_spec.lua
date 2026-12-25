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

local function compile(source,mode,options)
  local opts={
    dialect='pyspark',spark_lazy_work=true,spark_temporal_mode=mode,
    schema_provider={src={{name='d',type='numeric',format='date9.'},
                          {name='stamp',type='numeric',format='datetime20.'},
                          {name='amount',type='numeric'}}}
  }
  for k,v in pairs(options or {}) do opts[k]=v end
  local result=compiler.transpile(source,opts)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  local tables={}
  for _,t in ipairs(result.sql.output_manifest.tables) do
    local fields={}
    for _,field in ipairs(t.columns) do fields[field.name]=field.spark_type end
    tables[table.concat(t.name_parts,'.')]=fields
  end
  return result.sql.python,tables
end

describe('Native PySpark temporal mode',function()
  local source=[[
    data stage; set src;
      where d >= '01jan2020'd;
      due=intnx('month',d,1,'same'); n=intck('month',d,due);
      recorded=datepart(stamp); today=today(); elapsed=recorded-d;
      y=year(d); m=month(d); day=day(d); q=qtr(d); dow=weekday(d);
    run;
    data perm.results; set stage; run;
  ]]

  it('leaves SAS numeric mode unchanged when requested explicitly',function()
    local default,old=compile(source)
    local explicit,fields=compile(source,'sas')
    assert.equals(default,explicit)
    assert.same(old,fields)
    assert.equals('DOUBLE',fields['stage'].d)
    assert.equals('DOUBLE',fields['perm.results'].stamp)
    assert.equals('DATE',fields['perm.results'].d)
    assert.matches('SAS.intnx(',default,1,true)
  end)

  it('keeps calendar columns and predicates native through WORK and permanent output',function()
    local job,fields=compile(source,'native',{standalone=true})
    local types={d='DATE',stamp='TIMESTAMP',amount='DOUBLE',due='DATE',n='DOUBLE',recorded='DATE',
                 today='DATE',elapsed='DOUBLE',y='DOUBLE',m='DOUBLE',day='DOUBLE',q='DOUBLE',dow='DOUBLE'}
    assert.same(types,fields['stage'])
    assert.same(types,fields['perm.results'])
    for _,token in ipairs{'F.add_months(', 'F.year(', 'F.month(', 'F.dayofmonth(', 'F.quarter(',
        'F.dayofweek(', 'F.to_date(', 'F.datediff(', 'F.current_date()', 'df_perm_results = df_stage',
        'F.col("d") >= F.lit("2020-01-01").cast("date")'} do
      assert.matches(token,job,1,true)
    end
    for _,token in ipairs{'sas_runtime','addPyFile','def intck(', 'def intnx(', '_sas_date_inputs',
                           'SAS.sas_days(', 'SAS.sas_seconds(', 'def shift_timestamp_months('} do
      assert.is_nil(job:find(token,1,true),token)
    end
  end)

  it('does not add calendar code when no temporal column is used',function()
    local sql='data x; amount=2; run;'
    local job=compile(sql,'native',{standalone=true})
    assert.equals(compile(sql,'sas',{standalone=true}),job)
  end)

  it('uses native filters and date extrema in PROC SQL with explicit projections',function()
    local job=compile([[
      proc sql;
        create table bounds as select min(d) as first_day, max(stamp) as last_stamp
        from src where d >= '01jan2025'd;
      quit;
    ]],'native',{spark_native_inputs=false})
    for _,token in ipairs{'F.min(', 'F.max(', 'F.lit("2025-01-01").cast("date")'} do
      assert.matches(token,job,1,true)
    end
    assert.is_nil(job:find('SAS.sas_days(',1,true))
  end)

  it('keeps compound intervals and continuous counts on native calendar operands',function()
    local job,types=compile([[
      data x; set src;
        months=intck('month',d,'31dec2025'd,'continuous');
        next=intnx('month2',d,1,'same');
        time=intnx('dtmonth2',stamp,1,'same');
      run;
    ]],'native')
    assert.matches('SAS.native_intck(',job,1,true)
    assert.matches('SAS.native_intnx(',job,1,true)
    assert.matches('SAS.month_periods(2, 0)',job,1,true)
    for _,token in ipairs{'SAS.sas_days(', 'SAS.sas_seconds(', 'SAS.intck(', 'SAS.intnx('} do
      assert.is_nil(job:find(token,1,true),token)
    end
    assert.equals('DOUBLE',types['x'].months)
    assert.equals('DATE',types['x'].next)
    assert.equals('TIMESTAMP',types['x'].time)
  end)

  it('retains the default timestamp mode and exposes NTZ in WORK and permanent manifests',function()
    local old,fields=compile(source,'native',{standalone=true})
    local ltz,declared=compile(source,'native',{standalone=true,spark_timestamp_mode='ltz'})
    assert.same(fields,declared)
    assert.equals(old,ltz)
    local ntz,typed=compile(source,'native',{standalone=true,spark_timestamp_mode='ntz'})
    assert.matches('SAS.datetime_ntz_frame',ntz,1,true)
    for _,table in ipairs{'stage','perm.results'} do
      assert.equals('TIMESTAMP_NTZ',typed[table].stamp)
      assert.equals('DATE',typed[table].d)
      assert.equals('DOUBLE',typed[table].amount)
    end
    assert.is_nil(ntz:find('spark.conf.set("spark.sql.timestampType"',1,true))
  end)

  it('creates clock fields directly for literals, DATETIME, DHMS and differences',function()
    local job,types=compile([[
      data x; set src;
        start='10mar2024:02:30:00'dt; now=datetime();
        next=dhms(d,2,30,0); previous=stamp-1; delta=previous-start;
      run;
    ]],'native',{spark_timestamp_mode='ntz',standalone=true})
    for _,field in ipairs{'start','now','next','previous'} do
      assert.equals('TIMESTAMP_NTZ',types.x[field],field)
    end
    assert.equals('DOUBLE',types.x.delta)
    for _,token in ipairs{'F.localtimestamp()', 'SAS.shift_datetime_ntz(', 'SAS.elapsed_seconds_ntz(',
                           'F.lit("2024-03-10 02:30:00").cast("timestamp_ntz")'} do
      assert.matches(token,job,1,true)
    end
    for _,token in ipairs{'F.current_timestamp()', '.cast("timestamp")','F.unix_micros(', 'sas_runtime'} do
      assert.is_nil(job:find(token,1,true),token)
    end
  end)

  it('rejects incompatible dialects, strict fidelity and unknown modes',function()
    for _,opts in ipairs{{dialect='spark',spark_temporal_mode='native'},
                         {dialect='pyspark',spark_temporal_mode='other'},
                         {dialect='pyspark',spark_timestamp_mode='ntz'},
                         {dialect='pyspark',spark_temporal_mode='sas',spark_timestamp_mode='ntz'},
                         {dialect='pyspark',spark_temporal_mode='native',spark_timestamp_mode='bad'},
                         {dialect='pyspark',spark_temporal_mode='native',spark_fidelity='strict'}} do
      assert.has_error(function() compiler.new(opts) end)
    end
  end)
end)
