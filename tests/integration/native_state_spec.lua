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

local function generate(program,mode,strategy)
  local result=compiler.transpile(program,{
    dialect='pyspark',spark_lazy_work=true,spark_temporal_mode=mode or 'native',
    spark_loop_strategy=strategy,
    schema_provider={sales={{name='seq',type='numeric'},{name='store',type='numeric'},
                            {name='d',type='numeric',format='date9.'},
                            {name='ts',type='numeric',format='datetime20.'}}},
    observation_order={sales={key='seq',stable=true,unique=true,source='metadata',sorted_by={'store'}}}
  })
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  local job=result.sql.python
  if mode~='sas' then
    for _,token in ipairs{'numeric=True','_sas_date_inputs(','SAS.sas_days(','SAS.sas_seconds(',
        'SAS.spark_date(','SAS.spark_timestamp('} do assert.is_nil(job:find(token,1,true),token) end
  end
  return job
end

describe('Native calendar DATA-step state',function()
  it('keeps calendar extrema, queue values and grouped resets typed while computing numeric differences',function()
    local job=generate([[
      data result; set sales; by store;
        retain start peak earliest;
        if first.store then do; start=d; peak=.; earliest=.; end;
        peak=max(peak,d); earliest=min(earliest,ts);
        prev=lag(d); if first.store then prev=.;
        if store>1 then when_seen=lag(ts);
        days=dif(d); seconds=dif(ts);
      run;
    ]])
    for _,fragment in ipairs{'F.first(F.col("`d`")','F.max(F.col("`d`"))','F.min(F.col("`ts`"))',
        'F.lag(F.col("`d`"), 1, None).over(by_store)', 'F.datediff(', 'SAS.elapsed_seconds('} do
      assert.matches(fragment,job,1,true)
    end
  end)

  it('shifts reset-aware retained days and timestamps with numeric increments',function()
    local job=generate([[
      data result; set sales; by store;
        retain x y;
        format x date9. y datetime20.;
        if first.store then do; x=d; y=ts; end;
        x=x+1; y=y+0.5;
      run;
    ]])
    assert.matches('F.first(F.col("`d`"), ignorenulls=False).over(by_store_to_date)',job,1,true)
    assert.matches('F.first(F.col("`ts`"), ignorenulls=False).over(by_store_to_date)',job,1,true)
    assert.is_nil(job:find('reset_segment',1,true))
    assert.matches('shift=SAS.shift_date,',job,1,true)
    assert.matches('shift=SAS.shift_datetime,',job,1,true)
    assert.is_nil(job:find('SAS.with_running_state(',1,true))
  end)

  it('distinguishes a grouped epoch from a plain numeric count',function()
    local job=generate([[
      data result; set sales; by store;
        format idx date9.;
        if first.store then do; idx=0; n=0; end;
        idx+1; n+1; following=idx+1;
      run;
    ]])
    assert.matches('F.lit("1960-01-01").cast("date")',job,1,true)
    assert.matches('shift=SAS.shift_date,',job,1,true)
    assert.matches('F.count(F.lit(1)).over(by_store_to_date)',job,1,true)
    assert.matches('F.date_add(F.col("`idx`"), 1)',job,1,true)
  end)

  it('builds typed retained chains including explicit updates to a missing value',function()
    local job=generate([[
      data result; set sales;
        retain current prior;
        format current prior date9.;
        prior=current; current=d;
      run;
    ]])
    assert.matches('def advance_retained_',job,1,true)
    assert.matches('F.collect_list(F.struct(',job,1,true)
    assert.matches('previous["v2"]',job,1,true)
    assert.matches('F.lit(None).cast("date")',job,1,true)
  end)

  it('expands independent OUTPUT rows with native calendar fields and indices',function()
    local source=[[
      data expanded; set sales;
        do i=1 to 2;
          next_day=d+i; alarm=ts+i;
          following=next_day+1;
          output;
        end;
      run;
      data schedule; set sales;
        do day=d to d+2;
          yr=year(day); output;
        end;
      run;
    ]]
    local job=generate(source)
    assert.equals(2,select(2,job:gsub('SAS%.do_sequence%(','')))
    for _,token in ipairs{'F.explode(', 'SAS.shift_date(', 'SAS.shift_datetime(',
        'F.datediff(', 'F.year(', 'F.date_add('} do assert.matches(token,job,1,true) end
    for _,token in ipairs{'SAS.do_fold(', 'SAS.do_calendar_fold(', 'snapshots'} do
      assert.is_nil(job:find(token,1,true),token)
    end
    job=generate(source,'native','fold')
    assert.is_nil(job:find('SAS.do_sequence(',1,true))
    for _,token in ipairs{'SAS.do_fold(', 'SAS.shift_date(', 'SAS.shift_datetime(', ':timestamp',
         'SAS.do_calendar_fold(', 'F.datediff(', 'F.year('} do assert.matches(token,job,1,true) end
  end)

  it('retains stateful snapshots for dependent or guarded loops',function()
    local job=generate([[
      data result; set sales;
        cursor=d;
        do i=1 to 2;
          cursor=cursor+i; output;
        end;
      run;
      data limited; set sales;
        do idx=d to d+2;
          if idx=d+1 then leave;
          output;
        end;
      run;
    ]],'native','auto')
    assert.is_nil(job:find('SAS.do_sequence(',1,true))
    assert.matches('SAS.do_fold(',job,1,true)
    assert.matches('SAS.do_calendar_fold(',job,1,true)
  end)

  it('allows deterministic datetime intervals inside a native retained recurrence',function()
    local job=generate([[
      data result; set sales;
        retain latest day_due stamp stamp_due;
        format latest day_due date9. stamp stamp_due datetime20.;
        day_due=intnx('month',latest,1,'same');
        latest=d;
        stamp_due=intnx('dtmonth',stamp,1,'same');
        stamp=ts;
      run;
    ]])
    assert.matches('F.add_months(previous["v2"], 1)',job,1,true)
    assert.matches('SAS.shift_timestamp_months(previous["v4"], F.lit(1))',job,1,true)
  end)

  it('routes large calendar increments through the bounded shift helper',function()
    local job=generate([[
      data result; set sales; by store;
        retain day_cursor;
        format day_cursor date9.;
        if first.store then day_cursor=d;
        day_cursor=day_cursor+1000000000000;
      run;
    ]])
    assert.matches('SAS.with_calendar_state(',job,1,true)
    assert.matches('F.lit(1000000000000.0)',job,1,true)
    assert.matches('shift=SAS.shift_date,',job,1,true)
  end)

  it('retains SAS numeric windows in compatibility mode',function()
    local job=generate([[
      data result; set sales;
        retain earliest;
        format earliest date9.;
        earliest=min(earliest,d);
      run;
    ]],'sas')
    assert.matches('SAS.with_running_state(',job,1,true)
    assert.is_nil(job:find('SAS.with_calendar_state(',1,true))
  end)
end)
