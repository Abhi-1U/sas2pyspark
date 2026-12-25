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
local layout=require('sas2pyspark.transpilers.spark_layout')

local function compile(source,options)
  local opts={dialect='pyspark',spark_lazy_work=true,standalone=true,fail_on_incomplete=true,
    schema_provider={src={{name='seq',type='numeric'},{name='store',type='numeric'},
      {name='amount',type='numeric'}}},
    observation_order={src={key='seq',stable=true,unique=true,source='metadata',sorted_by={'store'}}}}
  for k,v in pairs(options or {}) do opts[k]=v end
  local r=compiler.transpile(source,opts)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  assert.is_nil(r.sql.python:find('import sas_runtime',1,true))
  local windows={}
  for _,issue in ipairs(r.diagnostics) do
    if issue.code=='SAS-WINDOW-001' then windows[#windows+1]=issue end
  end
  return r.sql.python,windows
end

describe('Specialized Spark DATA step counters and window diagnostics',function()
  it('rejects invalid strategies and incompatible output modes',function()
    for _,options in ipairs{
      {dialect='pyspark',spark_window_strategy='other',spark_lazy_work=true},
      {dialect='pyspark',spark_window_strategy='distributed',spark_fidelity='strict'},
      {dialect='pyspark',spark_persist_reused=true},
      {dialect='spark',spark_window_strategy='auto'},
    } do
      assert.has_error(function() compiler.transpile('data t; id=1; run;',options) end)
    end
  end)

  local program=[[
data numbered;
  set src;
  seq_no+1;
run;]]
  it('chooses the default plan without bundling the general sum or rank helpers',function()
    local code,warnings=compile(program)
    assert.matches('SAS.with_row_counter(',code,1,true)
    assert.matches('strategy="auto"',code,1,true)
    assert.is_nil(code:find('with_running_state',1,true))
    assert.is_nil(code:find('with_global_rank',1,true))
    assert.is_nil(code:find('approx_count_distinct',1,true))
    assert.equals(1,#warnings)
    assert.equals(3,warnings[1].span.start_line)
    assert.matches('WARNING SAS-WINDOW-001',code,1,true)
  end)

  it('respects the selected strategy and preserves the semantic ordering',function()
    for _,strategy in ipairs{'distributed','single'} do
      local code,windows=compile(program,{spark_window_strategy=strategy})
      if strategy=='single' then
        assert.matches('F.count(F.lit(1)).over(Window.orderBy(',code,1,true)
        assert.is_nil(code:find('with_row_counter',1,true))
        assert.is_nil(code:find('_range_prefix',1,true))
      else
        assert.matches('SAS.with_row_counter(',code,1,true)
        assert.matches('strategy="'..strategy..'"',code,1,true)
      end
      assert.matches('F.col("`seq`").asc_nulls_first()',code,1,true)
      assert.equals(strategy=='single' and 1 or 0,#windows)
    end
  end)

  it('distinguishes a sequential _N_ from an arbitrary unique identifier',function()
    local src='data want; set src; observation=_n_; run;'
    local ordered,d=compile(src,{spark_window_strategy='distributed',spark_row_number='sequential'})
    assert.matches('SAS.with_row_counter(',ordered,1,true)
    assert.equals(0,#d)
    local unique,w=compile(src,{spark_row_number='unique'})
    assert.matches('monotonically_increasing_id',unique,1,true)
    assert.is_nil(unique:find('with_row_counter',1,true))
    assert.equals(0,#w)
  end)

  it('retains state for seeded, conditional, dynamic and non-unit increments',function()
    for _,body in ipairs{'retain n 6; n+1;', 'if amount>0 then n+1;', 'n+&unit.;', 'n+2;'} do
      local code,warnings=compile('%let unit=1; data numbered; set src; '..body..' run;',
        {spark_window_strategy='distributed',retain_macros=true})
      assert.is_nil(code:find('with_row_counter',1,true),body)
      assert.matches('SAS.with_running_state(',code,1,true)
      assert.equals(1,#warnings)
    end
  end)

  it('warns for global queues and running totals but skips unused and partitioned windows',function()
    local code,local_warnings=compile([[
      data out; set src; by store;
        if first.store then n=0;
        n+1;
        if amount>0 then prev=lag(amount);
      run;
      data unused; set src; drop n prev; n+1; prev=lag(amount); run;
    ]])
    assert.equals(0,#local_warnings)
    assert.matches('F.count(F.lit(1)).over(by_store_to_date)',code,1,true)
    assert.is_nil(code:find('with_row_counter',1,true))
    local _,global=compile([[
      data want; set src; n+1; prev=lag(amount); run;
      data amounts; set src; total+amount; run;
    ]],{spark_window_strategy='distributed'})
    assert.equals(2,#global)
  end)

  it('handles fallback SQL and ignores text that looks like a window clause',function()
    local _,issues=compile(program,{spark_lazy_work=false,spark_profile='minio-delta',
      spark_fidelity='strict',spark_code_style='raw'})
    assert.equals(1,#issues)
    assert.is_false(layout.global_window("SELECT 'SUM(1) OVER ()', `OVER` /* OVER () */"))
    assert.is_false(layout.global_window("SELECT SUM(x) OVER (PARTITION BY store ORDER BY id)"))
    assert.is_true(layout.global_window("SELECT SUM(x) OVER (ORDER BY id)"))
  end)

  it('detects windows in global SQL remerge and PROC FREQ',function()
    local _,issues=compile([[
      proc sql; create table t as select seq,max(amount) as maximum from src; quit;
      proc freq data=src; tables store / out=counts; run;
    ]])
    assert.equals(2,#issues)
  end)
end)
