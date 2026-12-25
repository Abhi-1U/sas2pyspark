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
  txns={{name='cust_id',type='numeric'},{name='txn_id',type='numeric'},{name='amt_abs',type='numeric'}},
  customers={{name='cust_id',type='numeric'},{name='region',type='character',length=10}}
}

local function compile(source,options)
  options=options or {}
  options.dialect='pyspark'
  options.spark_fidelity='idiomatic'
  options.spark_lazy_work=true
  options.schema_provider=schema
  options.fail_on_incomplete=true
  local result=compiler.transpile(source,options)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  return result.sql.python,result.diagnostics,result.sql
end

local function check_warning(code,diagnostics,id,detail)
  for _,d in ipairs(diagnostics) do
    if d.code==id then
      assert.equals('warning',d.severity)
      assert.matches(detail,d.message,1,true)
      assert.matches('# WARNING '..id..' '..d.message,code,1,true)
      return
    end
  end
  error('Expected '..id)
end

describe('PySpark output order review',function()
  local sort='proc sort data=txns; by cust_id descending amt_abs txn_id; run;'
  local ctas=[[proc sql;
    create table region_stats as select cust_id, sum(amt_abs) as net_amt
    from txns group by cust_id order by net_amt desc, cust_id;
  quit;]]
  it('keeps logical sort notes in source order even for trailing and empty plans',function()
    local code,ds,bundle=compile(sort)
    assert.equals(0,#bundle.statements)
    assert.equals(0,#bundle.output_manifest.tables)
    check_warning(code,ds,'SEM-SORT-LOGICAL','cust_id ASC, amt_abs DESC, txn_id ASC')
    local flow=compile(sort..ctas..sort,{standalone=true})
    local first=assert(flow:find('# WARNING SEM-SORT-LOGICAL',1,true))
    local job=assert(flow:find('df_region_stats =',1,true))
    local last=assert(flow:find('# WARNING SEM-SORT-LOGICAL',first+1,true))
    assert.is_true(first<job and job<last)
    assert.is_nil(flow:find('.orderBy(',1,true))
  end)

  it('warns on a skipped CTAS sort and honors the preserve option',function()
    local code,ds=compile(ctas)
    check_warning(code,ds,'SAS-WRITE-ORDER','ORDER BY net_amt DESC, cust_id ASC')
    assert.is_nil(code:find('.orderBy(',1,true))
    local ordered=compile(ctas,{spark_write_order='preserve'})
    assert.matches('.orderBy(',ordered,1,true)
    assert.matches('.desc_nulls_last()',ordered,1,true)
    assert.is_nil(ordered:find('SAS-WRITE-ORDER',1,true))
    local displayed=compile('proc sql; select cust_id from txns order by cust_id; quit;')
    assert.matches('.orderBy(',displayed,1,true)
    assert.is_nil(displayed:find('SAS-WRITE-ORDER',1,true))
  end)

  it('distinguishes NODUPKEY selection from terminal output sorting',function()
    local code,ds=compile('proc sort data=txns out=kept nodupkey; by cust_id; run;',
      {observation_order={txns={key='txn_id',stable=true,unique=true,source='metadata'}}})
    check_warning(code,ds,'SAS-WRITE-ORDER','ORDER BY cust_id ASC')
    assert.is_nil(code:find('SAS-ORDER-001',1,true))
    assert.matches('.orderBy(',code,1,true)
  end)

  it('directs MERGE reviewers to the compiler in both the warning and the runtime check',function()
    local code,ds=compile([[data master; set customers; run;
      data master; merge master(in=a) customers(in=b); by cust_id; if a; run;]])
    check_warning(code,ds,'SAS-MERGE-003','compiler option --observation-order order.csv')
    assert.matches('Recompile the SAS source using this compiler option.',code,1,true)
    assert.matches('Pass --observation-order order.csv to the sas2pyspark compiler',code,1,true)
  end)

  it('flags global remerge and rank windows once per step',function()
    local code=compile([[
      proc sql;
        create table stats as select cust_id,sum(amt_abs) as s,max(amt_abs) as m from txns;
        create table grouped as select cust_id,txn_id,max(amt_abs) as m from txns group by cust_id;
      quit;
      proc rank data=txns out=ranking; var amt_abs; ranks sr; run;
      proc rank data=txns out=by_group; by cust_id; var amt_abs; ranks sr; run;
    ]])
    assert.equals(2,select(2,code:gsub('# WARNING SAS%-WINDOW%-001','')))
  end)
end)
