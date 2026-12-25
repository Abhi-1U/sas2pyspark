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
local schema={
  policy={{name='pol_id',type='numeric'},{name='city',type='character',length=12}},
  claim={{name='pol_id',type='numeric'},{name='claim_id',type='numeric'},{name='paid',type='numeric'}}
}
local function compile(source,options)
  options=options or {}
  options.dialect='pyspark'
  options.spark_fidelity=options.spark_fidelity or 'idiomatic'
  options.spark_lazy_work=options.spark_fidelity=='idiomatic'
  options.spark_native_inputs=options.spark_fidelity=='idiomatic'
  options.standalone=true
  options.schema_provider=schema
  options.fail_on_incomplete=true
  return compiler.transpile(source,options)
end

local function check_order_required(result)
  assert.is_false(result.ok)
  for _,d in ipairs(result.diagnostics) do
    if d.code=='SEM-ORDER-REQUIRED' then return end
  end
  error('Expected SEM-ORDER-REQUIRED')
end

describe('standalone DATA step row counters after SQL and SORT',function()
  local function number(query)
    return compile('proc sql; create table stats as '..query..'; quit; data ranked; set stats; position+1; run;')
  end
  it('reconstructs grouped SQL order after staging aggregates and HAVING',function()
    local result=number([[
      select p.city, count(c.claim_id) as n_claim, coalesce(sum(c.paid),0) as total_amt
      from policy as p left join claim as c on p.pol_id=c.pol_id
      group by p.city having calculated n_claim>0 order by total_amt desc, city]])
    assert.is_true(result.ok)
    local code=result.sql.python
    assert.matches('[F.col("`total_amt`").desc_nulls_last(), F.rpad(F.coalesce(F.col("`city`"), F.lit("")), 12, " ").asc_nulls_first()]',code,1,true)
    assert.is_nil(code:find('SAS-ORDER-003',1,true))
    assert.is_nil(code:find('import sas_runtime',1,true))
  end)

  it('maps qualified group keys to projected aliases, retaining direction',function()
    local result=number([[
      select c.pol_id as policy_id,c.claim_id as id,sum(paid) as amount
      from claim as c group by c.pol_id,c.claim_id order by c.claim_id desc,policy_id]])
    assert.is_true(result.ok)
    assert.matches('[F.col("`id`").desc_nulls_last(), F.col("`policy_id`").asc_nulls_first()]',result.sql.python,1,true)
  end)

  it('does not infer a sequence for partial keys, hidden order terms or remerged detail',function()
    check_order_required(number('select pol_id,claim_id,sum(paid) as amount from claim group by pol_id,claim_id order by claim_id'))
    check_order_required(number('select pol_id,sum(paid) as amount from claim group by pol_id order by count(*),pol_id'))
    check_order_required(number('select pol_id,claim_id,sum(paid) as amount from claim group by pol_id order by pol_id'))
  end)

  local sort='proc sort data=claim; by descending paid claim_id; run; '
  local counter='data numbered; set claim; seq_no+1; run;'
  it('uses each sort key once and warns about unverified ties before numbering rows',function()
    local result=compile(sort..counter)
    assert.is_true(result.ok)
    local code=result.sql.python
    assert.matches('WARNING SAS-ORDER-003 Row counter',code,1,true)
    assert.matches('[F.col("`paid`").desc_nulls_last(), F.col("`claim_id`").asc_nulls_first(), F.col("`pol_id`").asc_nulls_first()]',code,1,true)
    local verified=compile(sort..counter,{observation_order={unique_by={'claim_id'}}})
    assert.is_true(verified.ok)
    assert.is_nil(verified.sql.python:find('SAS-ORDER-003',1,true))
    assert.matches('[F.col("`paid`").desc_nulls_last(), F.col("`claim_id`").asc_nulls_first()]',verified.sql.python,1,true)
  end)

  it('keeps the verified-order requirement for unsorted inputs, strict mode and running totals',function()
    check_order_required(compile(counter))
    check_order_required(compile(sort..counter,{spark_fidelity='strict'}))
    check_order_required(compile(sort..'data numbered; set claim; total+paid; run;'))
    check_order_required(compile(sort..'data numbered; set claim; if paid>0 then seq_no+1; run;'))
  end)
end)
