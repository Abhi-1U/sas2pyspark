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
local function generate(source,opts)
  opts=opts or {spark_persist_reused=true}
  opts.dialect='pyspark'
  opts.spark_lazy_work=true
  opts.spark_native_inputs=true
  opts.standalone=true
  opts.fail_on_incomplete=true
  opts.schema_provider={sales={{name='id',type='numeric'},{name='amount',type='numeric'}}}
  local result=compiler.transpile(source,opts)
  assert.is_true(result.ok, result.diagnostics[#result.diagnostics] and result.diagnostics[#result.diagnostics].message)
  assert.is_nil(result.sql.python:find('sas_runtime',1,true))
  return result.sql.python
end

local totals='proc sql; create table totals as select id,sum(amount) as total from sales group by id; quit; '
local outputs=[[
  data analytics.monthly; set totals; run;
  data analytics.yearly; set totals; annual=total*12; run;
]]

describe('Selective PySpark persistence',function()
  it('is opt-in and ignores cheap inputs or reuse within a single write',function()
    for _,code in ipairs{
      generate(totals..outputs,{}),
      generate('data totals; set sales; total=amount*2; run; '..outputs),
      generate(totals..'data first; set totals; run; data second; set totals; run;'),
      generate(totals..[[
        data first; set totals; run;
        data second; set totals; run;
        data analytics.combined; set first second; run;
      ]])
    } do
      assert.is_nil(code:find('ExitStack',1,true))
      assert.is_nil(code:find('.persist()',1,true))
    end
  end)

  it('persists the shared result before consumption and releases it before returning WORK',function()
    local code=generate(totals..outputs)
    local scope=assert(code:find('with ExitStack() as _sas_cache:',1,true))
    local check=assert(code:find('if df_totals.storageLevel == StorageLevel.NONE:',scope,true))
    local cache=assert(code:find('df_totals.persist()',check,true))
    local cleanup=assert(code:find('_sas_cache.callback(df_totals.unpersist)',cache,true))
    local write=assert(code:find('io.write(df_analytics_monthly',cleanup,true))
    assert.matches('\n    return {"totals": df_totals}, queries',code,write,true)
    assert.equals(1,select(2,code:gsub('%.persist%(%)','')))
  end)

  it('caches a costly permanent table before its own write when another write reuses it',function()
    local code=generate([[
      proc sql;
        create table analytics.sales_total as select id,sum(amount) as total from sales group by id;
      quit;
      data analytics.yearly; set analytics.sales_total; annual=total*12; run;
    ]])
    local pos=assert(code:find('df_analytics_sales_total.persist()',1,true))
    assert.matches('io.write(df_analytics_sales_total',code,pos,true)
    assert.equals(1,select(2,code:gsub('%.persist%(%)','')))
  end)

  it('tracks in-place versions and avoids caching an already shielded input',function()
    local code=generate(totals..[[
      proc sql; create table daily as select id,max(total) as total from totals group by id; quit;
      data analytics.first; set daily; run;
      data analytics.second; set daily; run;
      data totals; set totals; total=total+1; run;
      data analytics.third; set totals; run;
    ]])
    assert.matches('df_daily.persist()',code,1,true)
    assert.matches('df_totals_v1.persist()',code,1,true)
    assert.matches('_sas_cache.callback(df_totals_v1.unpersist)',code,1,true)
    assert.matches('df_totals = df_totals_v1.withColumn(',code,1,true)
    assert.equals(2,select(2,code:gsub('%.persist%(%)','')))
    local branch=generate(totals..[[
      proc sql; create table daily as select id,max(total) as total from totals group by id; quit;
      data analytics.first; set daily; run;
      data analytics.second; set daily; run;
    ]])
    assert.matches('df_daily.persist()',branch,1,true)
    assert.is_nil(branch:find('df_totals.persist()',1,true))
  end)

  it('passes the cache scope to named WORK builders only when needed',function()
    local code=generate(totals..'data view_only; set totals; run; '..outputs,
      {spark_persist_reused=true,spark_step_functions=true})
    assert.matches('def build_totals(df_sales, _sas_cache):',code,1,true)
    assert.matches('df_totals = build_totals(df_sales, _sas_cache)',code,1,true)
  end)
end)
