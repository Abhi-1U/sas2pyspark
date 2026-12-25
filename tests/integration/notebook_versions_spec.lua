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

local function generate(source,options)
  local opts={dialect='pyspark',spark_lazy_work=true,spark_notebook=true,
    schema_provider={items={{name='sku',type='numeric'},{name='price',type='numeric'}}}}
  for key,value in pairs(options or {}) do opts[key]=value end
  local result=compiler.transpile(source,opts)
  assert.is_true(result.ok,result.diagnostics[#result.diagnostics] and result.diagnostics[#result.diagnostics].message)
  return result.sql.python
end

describe('Lazy DataFrame versions',function()
  it('binds the preceding WORK result for every update and exposes only the latest result',function()
    local code=generate([[
      data basket; units=4; run;
      data work.Basket; set basket; units=units+2; run;
      data snapshot; set basket; run;
      data basket; set work.basket; units=units*3; run;
    ]])
    assert.matches('df_basket_v2 = df_basket_v1.withColumn(',code,1,true)
    assert.matches('df_snapshot = df_basket_v2',code,1,true)
    assert.matches('df_basket = df_basket_v2.withColumn(',code,1,true)
    assert.matches('return {"basket": df_basket, "snapshot": df_snapshot}, queries',code,1,true)
  end)

  it('keeps permanent targets and deferred publication intact',function()
    local code=generate([[
      data reports.prices; set items; run;
      data snapshot; set reports.prices; run;
      data reports.prices; set reports.prices; price=price+1; run;
    ]])
    assert.matches('df_reports_prices_v1 = df_items',code,1,true)
    assert.matches('df_snapshot = df_reports_prices_v1',code,1,true)
    assert.matches('df_reports_prices = df_reports_prices_v1.withColumn(',code,1,true)
    assert.matches('io.write(df_reports_prices, "reports.prices")',code,1,true)
    assert.equals(1,select(2,code:gsub('io%.write%(','')))
  end)

  it('protects external inputs and real targets resembling generated version names',function()
    local code=generate([[
      data items; set items; price=price+2; run;
      data copy; set items; run;
      data items; set work.items; price=price*3; run;
      data items_v1; set items; result=price; run;
    ]],{spark_step_functions=true})
    assert.matches('df_items_input = io.read("items")',code,1,true)
    assert.matches('df_items_v1_2 = update_items_v1_2(df_items_input)',code,1,true)
    assert.matches('df_copy = df_items_v1_2',code,1,true)
    assert.matches('df_items = update_items(df_items_v1_2)',code,1,true)
    assert.matches('df_items_v1 = build_items_v1(df_items)',code,1,true)
  end)

  it('separates an external WORK input from an in-place first step',function()
    local code=generate('data items; set work.items; price=price+2; run;')
    assert.matches('df_items_input = io.read("items")',code,1,true)
    assert.matches('df_items = df_items_input.withColumn(',code,1,true)
    assert.matches('return {"items": df_items}, queries',code,1,true)
  end)

  it('keeps the binding lifetime of append targets and dropped tables',function()
    local source='data a; set items; run; data a; set a; price=price+1; run; '
    local appended=generate(source..'proc append base=a data=items; run;')
    assert.is_nil(appended:find('df_a_v1',1,true))
    assert.matches('return {"a": df_a}, queries',appended,1,true)
    local dropped=generate(source..'proc sql; drop table a; quit;')
    assert.matches('del df_a',dropped,1,true)
    assert.matches('return {}, queries',dropped,1,true)
  end)

  it('binds a delayed SQL fallback to its own output, including with step functions',function()
    local source=[[
      data a; set items; run;
      proc contents data=a out=cols(keep=name varnum) noprint; run;
      data cols; set cols; ordinal=varnum+1; run;
      data b; set cols; run;
    ]]
    for _,enabled in ipairs{false,true} do
      local code=generate(source,{spark_step_functions=enabled})
      assert.matches('df_cols_v1 = spark.sql(',code,1,true)
      assert.matches('df_cols = df_cols_v1.withColumn(',code,1,true)
      assert.matches('"cols": io.output_frame(df_cols)',code,1,true)
      assert.is_nil(code:find('"cols": io.output_frame(df_cols_v1)',1,true))
    end
  end)

  it('uses the same version for the inline order shadow and public rows',function()
    local code=generate([[
data days;
  input id x;
  datalines;
1 2
1 3
2 4
;
run;
proc sort data=days out=sorted nodupkey dupout=dups; by id; run;
data days; set days; x=x+1; run;
data result; set sorted; run;
    ]],{spark_step_functions=true})
    assert.matches('df_days_v1, _ordered_df_days_v1 = build_days_v1(spark)',code,1,true)
    assert.matches('df_sorted, df_dups = build_sorted_and_dups(_ordered_df_days_v1)',code,1,true)
    assert.matches('df_days = update_days(df_days_v1)',code,1,true)
  end)

  it('keeps cache ownership attached to the version selected for reuse',function()
    local code=generate([[
      proc sql; create table totals as select sku,sum(price) as total from items group by sku; quit;
      data reports.first; set totals; run;
      data totals; set totals; total=total+1; run;
      data reports.second; set totals; run;
    ]],{spark_persist_reused=true})
    assert.matches('_sas_cache.callback(df_totals_v1.unpersist)',code,1,true)
    assert.matches('df_reports_first = df_totals_v1',code,1,true)
    assert.matches('df_reports_second = df_totals',code,1,true)
    assert.is_nil(code:find('df_totals.persist()',1,true))
  end)
end)

describe('Delta table revision generation',function()
  it('submits only final permanent schemas after staging all outputs within cache scope',function()
    local source=[[
      proc sql; create table totals as select sku,sum(price) as total from items group by sku; quit;
      data mart.summary; set totals; run;
      data mart.summary; set mart.summary; posted="01jan2026"d; format posted date9.; run;
      data mart.detail; set totals; run;
    ]]
    local opts={spark_persist_reused=true}
    local direct=generate(source,opts)
    assert.is_nil(direct:find('RevisionJob',1,true))
    assert.equals(2,select(2,direct:gsub('io%.write%(','')))
    opts.table_revision_generator=true
    opts.revision_pipeline='stock'
    local code=generate(source,opts)
    assert.matches('from sas_runtime.revisions import RevisionJob',code,1,true)
    assert.matches('pipeline="stock"',code,1,true)
    assert.matches('"mart.summary":[("sku","double"),("total","double"),("posted","date")',
      code:gsub('%s+',''),1,true)
    assert.is_nil(code:find('"work.totals":',1,true))
    assert.is_nil(code:find('io.write(',1,true))
    assert.equals(2,select(2,code:gsub('io%.stage%(','')))
    local start=assert(code:find('io.stage(df_mart_summary, "mart.summary", "posted")',1,true))
    local last=assert(code:find('io.stage(df_mart_detail, "mart.detail")',start,true))
    assert.matches('\n        revision = io.submit()\n    return ',code,last,true)
    assert.matches('}, queries, revision',code,1,true)
  end)

  it('rejects incomplete revisions, member collisions and untracked writes',function()
    for _,source in ipairs{
      'data scratch; x=1; run;',
      'data temp.scratch; x=1; run; data mart.events; set temp.scratch; run;',
      'data sales.events; x=1; run; data finance.EVENTS; x=2; run;',
      'data mart.events; x=1; run; proc sql; drop table mart.events; quit;',
      'data scratch; x=1; run; proc append base=mart.events data=scratch; run;',
      'data mart.events; x=1; run; proc export data=mart.events outfile="events.csv" dbms=csv replace; run;',
      '%let name=events; data mart.&name.; x=1; run;',
      '%audit(); data mart.events; x=1; run;',
    } do
      local result=compiler.transpile(source,{dialect='pyspark',table_revision_generator=true,retain_macros=true})
      assert.is_false(result.ok,source)
      local denied=false
      for _,issue in ipairs(result.diagnostics) do
        if issue.code=='DELTA-REVISION' then denied=true end
      end
      assert.is_true(denied,source)
    end
  end)
end)
