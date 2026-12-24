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
  src={{name='seq',type='numeric'},{name='amount',type='numeric'},{name='code',type='character',length=4}},
  dst={{name='seq',type='numeric'},{name='value',type='numeric'},{name='code',type='character',length=7}},
  rates={{name='id',type='numeric'},{name='rate',type='numeric'},{name='code',type='character',length=4}}}
local function convert(source,mode)
  return compiler.transpile(source,{dialect='pyspark',standalone=true,fail_on_incomplete=true,
    schema_provider=schema,spark_profile='minio-delta',spark_code_style='clean',
    spark_fidelity=mode or 'idiomatic',spark_lazy_work=mode~='strict',spark_native_inputs=mode~='strict'})
end
local function accepted(source,mode)
  local r=convert(source,mode)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  for _,dep in ipairs{'sas_runtime','addPyFile','openpyxl','mpmath','NotImplementedError'} do
    assert.is_nil(r.sql.python:find(dep,1,true))
  end
  return r.sql.python,r.semantic.output_schema,r.diagnostics
end

describe('Inspection procedures for validation',function()
  for _,mode in ipairs{'strict','idiomatic'} do
    it('returns reports and metadata for newly created columns in '..mode,function()
      local py,tables=accepted([[
        data labeled; set src; label amount='Net amount'; format amount comma8.2; run;
        proc contents data=labeled varnum; run;
        proc contents data=src out=cols(keep=name varnum rename=(name=variable)) noprint; run;
      ]],mode)
      assert.matches('Net amount',py,1,true)
      assert.matches('queries.append(',py,1,true)
      assert.equals('variable',tables['work.cols'][1].name)
      assert.equals(2,#tables['work.cols'])
    end)
    it('aligns renamed columns by ID and preserves wider character widths in '..mode,function()
      local py,tables=accepted([[
        proc compare base=src compare=dst out=diffs outbase outcomp outdif outnoequal
            method=absolute criterion=1e-6;
          id seq; var amount code; with value code;
        run;
      ]],mode)
      local cols=tables['work.diffs']
      assert.equals(5,#cols)
      assert.equals('_TYPE_',cols[2].name)
      assert.equals('amount',cols[4].name)
      assert.equals(7,cols[5].length)
      assert.matches('FULL OUTER JOIN',py,1,true)
      assert.matches('requires unique ID',py,1,true)
    end)
  end
  it('supports comparisons within one table and identifies a shared-column comparison',function()
    local _,_,issues=accepted('proc compare base=src compare=dst; id seq; run;')
    assert.equals('SAS-COMPARE-SCHEMA',issues[1].code)
    accepted('proc compare base=src out=checks method=percent; id code; var seq; with amount; run;')
  end)
  it('rejects unknown, ambiguous or unsafe requests before rendering a job',function()
    for _,source in ipairs{
      'proc compare base=src compare=dst out=d; run;',
      'proc compare base=src compare=dst out=d; id seq; var amount; with code; run;',
      'proc compare base=src compare=dst out=d; id seq; var amount code; with value; run;',
      'proc compare base=src compare=dst out=d criterion=wrong; id seq; run;',
      'proc compare base=src compare=dst out=d; id unknown; run;',
      'proc contents data=src out=src; run;',
      'proc contents data=src(where=(amount>0)) out=d; run;',
      'proc contents data=src noprint; run;',
    } do
      local r=convert(source)
      assert.is_false(r.ok,source)
      assert.is_nil(r.sql)
    end
  end)
end)

describe('Read-only DATA step hash lookups',function()
  local setup=[[
    if _n_=1 then do;
      dcl hash h(dataset:"rates");
      h.definekey('code');
      h.definedata('rate');
      h.definedone();
    end;
  ]]
  for _,mode in ipairs{'strict','idiomatic'} do
    it('shares a single lookup and keeps helpers private in '..mode,function()
      local py,tables=accepted('data out; '..setup..' set src; rc=h.find(); if h.check()=0 then total=amount*rate; run;',mode)
      local _,joins=py:gsub('LEFT JOIN','')
      assert.equals(1,joins)
      assert.matches('Duplicate hash key',py,1,true)
      assert.equals(6,#tables['work.out'])
      for _,col in ipairs(tables['work.out']) do assert.is_nil(col.name:match('^__sas_')) end
    end)
  end
  it('binds explicit keys and does not read payload data for CHECK',function()
    local py=accepted([[
      data members;
        set src;
        if _n_=1 then do;
          declare hash h(dataset:"rates");
          rc=h.definekey('id'); rc=h.definedone();
        end;
        rc=h.check(key:seq);
        if rc=0;
      run;
    ]])
    assert.matches('driving.`seq` <=> h1.k1',py,1,true)
    assert.is_nil(py:find('lookup_src.`rate`',1,true))
  end)
  it('keeps an input flag and checks the current key version at each call',function()
    accepted('data out; '..setup..' set src(in=a); rc=h.find(); fromsrc=a; run;')
    for _,statement in ipairs{"array k[1] $4 code; k[1]='X';", "call missing(of code:);"} do
      local r=convert('data out; '..setup..'set src; '..statement..'rc=h.find(); run;')
      assert.is_false(r.ok)
      assert.equals('SEM-HASH',r.diagnostics[1].code)
    end
    local r=convert('data out; set src; '..setup:gsub('h.definedone%(%)','h.definedone();call missing(code)')..'rc=h.find(); run;')
    assert.is_false(r.ok)
    assert.equals('SEM-HASH',r.diagnostics[1].code)
  end)
  it('diagnoses invalid methods, unsafe keys and missing duplicate order',function()
    for _,body in ipairs{
      setup..' set src; code="ABC"; rc=h.find();',
      setup..' set src; rc=h.find(key:amount);',
      setup..' set src; rc=h.find(key:code,key:code);',
      setup..' set src; rc=h.add();',
      'declare hash h(dataset:"rates"); set src; rc=h.find();',
      'declare hash h(dataset:"rates", duplicate:"replace"); h.defineKey("code"); h.defineDone(); set src; rc=h.find();',
      'declare hash h(dataset:"rates"); h.defineKey("missing"); h.defineDone(); set src; rc=h.find();',
    } do
      local r=convert('data out; '..body..'run;')
      assert.is_false(r.ok,body)
      assert.is_nil(r.sql)
    end
  end)
end)
