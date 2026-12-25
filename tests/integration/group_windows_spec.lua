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

local function generate(body,sorted)
  local result=compiler.transpile(body,{
    dialect='pyspark',spark_fidelity='idiomatic',spark_lazy_work=true,
    schema_provider={sales={{name='seq',type='numeric'},{name='store',type='numeric'},
      {name='item',type='numeric'},{name='amount',type='numeric'}}},
    observation_order={sales={key='seq',stable=true,unique=true,source='metadata',
      sorted_by=sorted and {'store','item'} or nil}}
  })
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  return result.sql.python
end

describe('Partition-local idiomatic DATA steps',function()
  it('reuses frames and identical sums for both detail and closing records',function()
    local code=generate([[
      data detail(keep=seq n running start prev)
           closing(keep=store n invalid total peak);
        set sales; by store;
        retain start peak;
        if first.store then do;
          n=0; invalid=0; running=0; total=0; start=amount; peak=.;
        end;
        prev=lag(amount);
        if first.store then prev=.;
        if missing(amount) then invalid+1;
        else do; running+amount; total+amount; peak=max(peak,amount); end;
        n+1;
        output detail;
        if last.store then output closing;
      run;
    ]],true)
    assert.matches('by_store = Window.partitionBy(F.col("`store`")).orderBy(F.col("`seq`").asc_nulls_first())',code,1,true)
    assert.matches('F.first(F.col("`amount`"), ignorenulls=False).over(by_store_to_date)',code,1,true)
    assert.matches('F.lag(F.col("`amount`"), 1, None).over(by_store)',code,1,true)
    assert.matches('F.count_if(F.col("`amount`").isNull()).over(by_store_to_date)',code,1,true)
    assert.matches('F.count(F.lit(1)).over(by_store_to_date)',code,1,true)
    assert.matches('F.max(F.col("`amount`")',code,1,true)
    assert.matches('F.col("`running`").cast("double").alias("total")',code,1,true)
    assert.equals(1,select(2,code:gsub('SAS%.with_running_state%(','')))
    for _,marker in ipairs{'first_store','reset_segment','Window.orderBy','if_condition'} do
      assert.is_nil(code:find(marker,1,true),marker)
    end
  end)

  it('keeps both prefix depths and descending order inside each group',function()
    local code=generate([[
      proc sort data=sales out=ordered; by store descending item; run;
      data detail; set ordered; by store descending item;
        if first.store then n=0;
        if first.item then m=0;
        n+1; m+1;
      run;
    ]])
    assert.matches('by_store = Window.partitionBy(F.col("`store`"))',code,1,true)
    assert.matches('F.col("`item`").desc_nulls_last()',code,1,true)
    assert.matches('by_store_item = Window.partitionBy(F.col("`store`"), F.col("`item`"))',code,1,true)
    assert.matches('over(by_store_item_to_date)',code,1,true)
    assert.is_nil(code:find('reset_segment',1,true))
  end)

  it('keeps original queue reads, conditional queues and LAG2 global across groups',function()
    local code=generate([[
      data detail; set sales; by store;
        prev=lag(amount); original=prev; if first.store then prev=.;
        prior2=lag2(amount); if first.store then prior2=.;
        if amount>0 then positive=lag(amount);
      run;
    ]],true)
    assert.matches('F.lag(F.col("`amount`"), 1, None).over(by_store)',code,1,true)
    assert.matches('F.lag(F.col("`amount`"), 1, None).over(Window.orderBy(',code,1,true)
    assert.matches('F.lag(F.col("`amount`"), 2, None).over(Window.orderBy(',code,1,true)
    assert.matches('first_store',code,1,true)
    assert.matches('queue_order = Window.partitionBy(',code,1,true)
    assert.matches('.over(queue_order)',code,1,true)
    assert.matches('F.lag(F.when(',code,1,true)
  end)

  it('keeps non-identifier names out of runtime helper arguments',function()
    local code=generate([[
      data detail; set sales; by store;
        if first.store then 'running.amt'n=0;
        'running.amt'n+amount;
      run;
    ]],true)
    assert.matches('.alias("running.amt")',code,1,true)
    assert.matches('SAS.with_running_state%(%s*df,%s*"running_amt',code)
  end)

  it('removes fixed survivor order terms but preserves tie direction and sequence',function()
    local code=generate([[
      proc sort data=sales out=ordered; by store descending item; run;
      proc sort data=ordered out=latest nodupkey equals; by store; run;
    ]])
    local order=assert(code:match('survivors = .-%.orderBy%((.-)\n    %)'))
    assert.is_nil(order:find('`store`',1,true))
    assert.matches('F.col("`item`").desc_nulls_last()',order,1,true)
    assert.matches('F.col("`seq`").asc_nulls_first()',order,1,true)
    assert.is_nil(code:find('.select(',1,true))
    assert.matches('df_ordered = df_sales',code,1,true)
  end)

  it('keeps segment resets on disjoint runs, dynamic seeds and extra predicates',function()
    for _,case in ipairs{
      {'by store; if first.store then n=0;',false},
      {'by store notsorted; if first.store then n=0;',true},
      {'by store; if first.store then n=amount;',true},
      {'by store; if first.store and amount>0 then n=0;',true},
    } do
      local code=generate('data report(keep=store n); set sales; '..case[1]..' n+1; if last.store then output; run;',case[2])
      assert.matches('reset_segment',code,1,true)
      assert.is_nil(code:find('.groupBy(',1,true))
    end
  end)
end)
