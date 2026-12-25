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

local function generate(source,arithmetic)
  local result=compiler.transpile(source,{
    dialect='pyspark',spark_fidelity='idiomatic',spark_lazy_work=true,spark_arithmetic=arithmetic,
    schema_provider={sales={{name='seq',type='numeric'},{name='store',type='numeric'},
      {name='item',type='numeric'},{name='amount',type='numeric'}}},
    observation_order={sales={key='seq',stable=true,unique=true,source='metadata',sorted_by={'store','item'}}}
  })
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  return result.sql.python
end

describe('Idiomatic LAST. summaries',function()
  it('combines independent metrics, including conditional updates and retained extrema',function()
    local code=generate([[
      data report(keep=store item n total low high returns positive closing);
        set sales;
        by store item;
        retain low high;
        if first.item then do;
          n=0; total=0; low=.; high=.; returns=0; positive=0;
        end;
        n+1;
        total+amount;
        if amount<0 then returns+1;
        if amount>0 then positive+amount;
        low=min(low,amount);
        high=max(high,amount);
        if last.item then do; closing=amount; output; end;
      run;
    ]])
    for _,pattern in ipairs{
      '.groupBy(F.col("store"), F.col("item")).agg(',
      'F.count("*").cast("double").alias("n")','F.count_if(',
      'F.sum(F.col("amount"))','F.when(','F.min(F.col("amount"))',
      'F.max(F.col("amount"))','F.max_by(F.col("amount"), F.struct(F.col("seq")))',
    } do assert.matches(pattern,code,1,true) end
    assert.is_nil(code:find('with_running_state',1,true))
    assert.is_nil(code:find('Window.orderBy',1,true))
  end)

  it('uses the requested BY prefix and preserves aliases on subsetting IF',function()
    local code=generate([[
      data report(keep=store n rename=(store=branch n=positive));
        set sales; by store item;
        if first.store then n=0;
        n+(amount>0);
        if last.store;
      run;
    ]])
    assert.matches('.groupBy(F.col("store").alias("branch")).agg(',code,1,true)
    assert.matches('F.count_if(',code,1,true)
    assert.matches('.cast("double").alias("positive")',code,1,true)
  end)

  it('computes derived metrics once from completed, renamed aggregate columns',function()
    for _,output in ipairs{
      'if last.store then do; average=total/n; output; end;',
      'if last.store; average=total/n;',
    } do
      local code=generate([[
        data report(keep=store n total average rename=(total=revenue));
          set sales; by store;
          if first.store then do; total=0; n=0; end;
          total+amount;
          if not missing(amount) then n+1;
      ]]..output..'run;')
      assert.matches('.groupBy(F.col("store")).agg(',code,1,true)
      assert.matches('.alias("revenue")',code,1,true)
      assert.matches('F.try_divide(F.col("revenue"), F.col("n"))',code,1,true)
      assert.matches('.alias("average")',code,1,true)
    end
  end)

  it('keeps floating sums ordered with strict arithmetic and still groups counts',function()
    local source=[[
      data totals(keep=store n);
        set sales; by store;
        if first.store then n=0;
        n+amount;
        if last.store;
      run;
    ]]
    local code=generate(source,'strict')
    assert.matches('SAS.with_running_state(',code,1,true)
    assert.matches('partition_by=[F.col("`store`")]',code,1,true)
    assert.is_nil(code:find('.groupBy(',1,true))
    assert.is_nil(code:find('SAS-SUM-001',1,true))
    assert.matches('.groupBy(',generate(source),1,true)
    assert.matches('SAS-SUM-001',generate(source),1,true)
    assert.matches('.groupBy(',generate(source:gsub('n%+amount','n+1'),'strict'),1,true)
  end)

  it('keeps ordered execution for unmatched boundaries or dependent state',function()
    for _,body in ipairs{
      'if first.store then n=0; n+1; if last.item;',
      'if first.store then n=10; n+amount; if last.store;',
      'if first.store then n=0; n+1; if last.store and amount>0 then output;',
      'if first.store then do; n=0; t=0; end; n+1; t+n; if last.store;',
      'if first.store then do; n=0; t=0; end; n+1; if n>2 then t+amount; if last.store;',
      'if first.store then n=0; if rand("uniform")<0.5 then n+1; if last.store;',
      'if first.store then n=0; n+1; if last.store; average=n+amount;',
      'if first.store then n=0; n+1; output; if last.store then output;',
    } do
      local code=generate('data report; set sales; by store item; '..body..' run;')
      assert.is_nil(code:find('.groupBy(',1,true),body)
    end
  end)
end)
