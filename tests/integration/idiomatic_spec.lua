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
local schema={['work.orders']={{name='id',type='numeric'},{name='amount',type='numeric'}}}

local function generate(source,mode,options)
  options=options or {}
  options.dialect='pyspark'
  options.schema_provider=schema
  options.spark_fidelity=mode
  local result=compiler.transpile(source,options)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  return result.sql.python
end

local source=[[
data report;
  set orders;
  scratch=amount;
  unused=round(amount+400, 0.05);
  total=round(scratch*1.2, 0.01);
  duplicate=round(scratch*1.2, 0.01);
  if amount>10 then band=1;
  else if amount>5 then band=2;
  else band=3;
  drop scratch unused;
run;]]

describe('PySpark fidelity',function()
  it('leaves strict defaults unchanged for every profile',function()
    for _,profile in ipairs({'generic','minio-hive','minio-delta'}) do
      assert.equals(generate(source,nil,{spark_profile=profile}),generate(source,'strict',{spark_profile=profile}))
      local job=generate(source,'idiomatic',{spark_profile=profile})
      assert.matches('col_total = F.round(',job,1,true)
      assert.matches('.when(',job,1,true)
      assert.matches('col_total.cast("double").alias("duplicate")',job,1,true)
      for _,text in ipairs({'if_condition','unused','scratch','400','SAS.finite','Spark SQL fallback'}) do
        assert.is_nil(job:find(text,1,true),text)
      end
    end
  end)

  it('respects construct overrides, units and declared facts',function()
    local facts=metadata.order('dataset,nonnull,unique_by\norders,amount|id,id\n','order.csv')
    local job=generate(source,'idiomatic',{spark_rounding='strict',observation_order=facts})
    assert.matches('SAS.round(',job,1,true)
    assert.is_nil(job:find('F.coalesce',1,true))
    job=generate(source,'idiomatic',{spark_arithmetic='strict'})
    assert.matches('F.round(SAS.finite(',job,1,true)
    job=generate('data a;set orders; y=round(amount,0.03);z=round(amount,id);run;','idiomatic')
    assert.matches('SAS.round(',job,1,true)
    assert.is_nil(job:find('F.round(',1,true))
    job=generate('%let unit=0.01;data a;set orders;y=round(amount,&unit);run;','idiomatic',{spark_profile='minio-hive'})
    assert.matches('SAS.round_native(F.col("amount"), sql_parameters["sas_unit"])',job,1,true)
  end)

  it('keeps versioned reads and shares split outputs',function()
    local job=generate([[
      data high low;set orders;
      before=amount;amount=amount+1;
      if amount>0 then output high;else output low;
      run;]],'idiomatic')
    assert.matches('F.col("amount").alias("before")',job,1,true)
    assert.matches('col_amount.alias("amount")',job,1,true)
    assert.matches('.persist()',job,1,true)
    assert.matches('shared.unpersist()',job,1,true)
    assert.equals(2,select(2,job:gsub('shared%.filter','')))
  end)

  it('preserves survivor ordering and optional write ordering',function()
    local sort='proc sort data=orders out=sorted nodupkey;by amount;run;'
    local opts={observation_order={['work.orders']={key='id',stable=true,unique=true,source='metadata'}}}
    local job=generate(sort,'idiomatic',opts)
    assert.matches('Window.partitionBy(',job,1,true)
    assert.equals(1,select(2,job:gsub('%.orderBy%(','') ))
    opts.spark_write_order='preserve'
    assert.equals(2,select(2,generate(sort,'idiomatic',opts):gsub('%.orderBy%(','') ))
  end)

  it('uses Columns for PROC SQL and retains result ordering',function()
    local job=generate('proc sql;select id,round(amount,0.1) as fee from orders order by id;quit;','idiomatic')
    assert.matches('F.round(',job,1,true)
    assert.matches('.orderBy(',job,1,true)
    assert.matches('queries.append(',job,1,true)
  end)

  it('rejects invalid modes and accepts reusable compiler overrides',function()
    assert.has_error(function() compiler.new{dialect='spark',spark_fidelity='idiomatic'} end)
    assert.has_error(function() generate(source,'permissive') end)
    assert.has_error(function() generate(source,'idiomatic',{spark_code_style='raw'}) end)
    local c=compiler.new{dialect='pyspark',spark_fidelity='idiomatic',schema_provider=schema}
    assert.equals(generate(source,nil),c:transpile(source,{spark_fidelity='strict'}).sql.python)
  end)
end)

describe('Idiomatic deployment metadata',function()
  it('reads non-null facts from schema CSV through typed input columns',function()
    local columns=require('sas2pyspark.schema_csv').parse(
      'libname,memname,name,type,length,varnum,nullable\nwork,orders,amount,numeric,8,1,false\n','s.csv')
    local r=compiler.transpile(source,{dialect='pyspark',spark_fidelity='idiomatic',schema_provider=columns})
    assert.is_true(r.ok)
    assert.is_nil(r.sql.python:find('F.coalesce',1,true))
  end)

  it('shares the clean Hive template with the installed runtime',function()
    local f=assert(io.open('sas_runtime/hive.py'))
    local line=f:read('l')
    while line and (line=='' or line:match('^#')) do line=f:read('l') end
    assert.equals('"""Hive deployment helpers generated from transpilers/minio_hive.lua."""',line)
    local body=f:read('a')
    f:close()
    assert.equals(require('sas2pyspark.transpilers.minio_hive')('',true),body)
  end)
end)
