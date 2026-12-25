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
local metadata=require('sas2pyspark.spark_metadata_csv')

local function compile(source,unique)
  local function fields(name)
    return {{name='id',type='numeric'},{name='seq',type='numeric'},{name=name,type='numeric'}}
  end
  local order=metadata.order('dataset,sequence,sorted_by,unique_by\nwork.a,seq,id,\nwork.b,seq,id,'..
    (unique and 'id' or '')..'\n','order.csv')
  return compiler.transpile(source,{dialect='pyspark',spark_fidelity='idiomatic',
    spark_lazy_work=true,observation_order=order,
    schema_provider={['work.a']=fields('amount'),['work.b']=fields('charge')}})
end

local function generate(source,unique)
  local result=compile(source,unique)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  return result.sql.python
end

describe('Versioned WORK order',function()
  local sort='proc sort data=a; by id descending amount; run; '
  local filter='data a; set a; if amount>0; run; '
  it('uses the current sort before the source tiebreaker for NODUPKEY and FIRST.',function()
    for _,tail in ipairs{
      'proc sort data=a out=output equals nodupkey; by id; run;',
      'data output; set a; by id; if first.id; run;'
    } do
      local job=generate(sort..filter..tail)
      local desc=assert(job:find('F.col("`amount`").desc_nulls_last()',1,true))
      assert.matches('F.col("`seq`").asc_nulls_first()',job,desc,true)
    end
  end)
  it('remaps the tiebreaker through in-place projections and renames',function()
    local job=generate(sort..[[
      data a(keep=id amount seq rename=(seq=line)); set a; if amount>0; run;
      data a(rename=(line=item)); set a; run;
      data output; set a; prev=lag(amount); run;
    ]])
    assert.matches('F.col("`amount`").desc_nulls_last(), F.col("`item`").asc_nulls_first()',job,1,true)
  end)
  it('does not revive a sequence after its assignment',function()
    local result=compile([[
      data a; set a; seq=0; run;
      proc sort data=a out=output nodupkey equals; by id; run;
    ]])
    assert.is_true(result.ok)
    assert.equals('SEM-SORT-TIES',result.diagnostics[1].code)
  end)
end)

describe('Retained match MERGE updates',function()
  local merge='data out; merge a(in=x) b(in=y drop=seq); by id; '
  it('uses master order and BY partitioning for a declared lookup',function()
    local job=generate(merge..'charge=charge+1; run;',true)
    assert.matches('SAS.with_running_state(',job,1,true)
    assert.matches('partition_by=[F.col("`id_1`")]',job,1,true)
    assert.matches('F.col("`seq_2`").asc_nulls_first()',job,1,true)
    assert.is_nil(job:find('__sas_merge_read_',1,true))
    local other=generate(merge..'amount=amount+1; run;',true)
    assert.is_nil(other:find('with_running_state',1,true))
  end)
  it('keeps a private sequence when the master projection excludes it',function()
    local job=generate('data out; merge a(drop=seq) b(drop=seq); by id; charge=charge-1; run;',true)
    assert.matches('master["seq"].alias("__sas_merge_order_',job,1,true)
    assert.is_nil(job:find('.alias("seq")',1,true))
  end)
  it('orders unmatched right rows by their own sequence',function()
    local job=generate(merge..'if not x and y; if charge>0 then amount=7; run;')
    assert.matches('"left_anti"',job,1,true)
    assert.matches('lookup["seq"].alias("__sas_merge_order_',job,1,true)
    assert.matches('Window.partitionBy(F.col("`id_1`")).orderBy(F.col("`__sas_merge_order_',job,1,true)
  end)
  it('identifies actual reads independently on either side of a sequential MERGE',function()
    local job=generate(merge..'charge=charge+1; if charge>0 then amount=7; run;')
    assert.matches('F.col("read_b_charge").isNotNull()',job,1,true)
    assert.matches('F.col("read_a_amount").isNotNull()',job,1,true)
    assert.matches('partition_by=[F.col("`id_1`"), F.col("`__sas_merge_read_',job,1,true)
    assert.matches('Window.partitionBy(F.col("`id_1`"), F.col("`__sas_merge_read_',job,1,true)
  end)
  it('rejects unsupported recurrences and reads before the update',function()
    for _,body in ipairs{'charge=charge*2;', 'prior=charge; charge=charge+1;', 'output; charge=charge+1;',
        'charge=charge+1; charge=charge+2;', 'if charge>0 then charge=0;'} do
      for _,unique in ipairs{false,true} do
        local result=compile(merge..body..' run;',unique)
        assert.is_false(result.ok,body)
        assert.equals('SEM-MERGE-UPDATE',result.diagnostics[1].code)
      end
    end
  end)
end)
