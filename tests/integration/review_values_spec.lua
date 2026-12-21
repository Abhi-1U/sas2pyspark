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
local columns={{name='id',type='numeric'},{name='x',type='numeric'},{name='y',type='numeric'}}
local function compile(source, native)
  return compiler.transpile(source,{dialect='pyspark',spark_lazy_work=true,
    retain_macros=true,spark_native_inputs=native,
    schema_provider={src=columns,ref=columns,['lib.src']=columns}})
end

local function generate(source,native)
  local r=compile(source,native)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  return r.sql.python
end

describe('Migration review DATA step regressions',function()
  it('evaluates retained IN= parameters at runtime and still optimizes static filters',function()
    local merge='data result;merge src(keep=id x in=a) ref(keep=id y in=b);by id;if '
    for _,native in ipairs{true,false} do
      for _,condition in ipairs{'a=&flag.','&flag.=a','not (a=&flag.) and b=1'} do
        local code=generate('%let flag=1;'..merge..condition..';run;',native)
        assert.matches('"full"',code,1,true)
        assert.matches('F.lit(sql_parameters["sas_flag"])',code,1,true)
      end
      assert.matches('"left"',generate(merge..'a=1;run;',native),1,true)
    end
  end)

  it('distinguishes fixed mutation targets from runtime identifiers',function()
    local code=generate('%let flag=1;data t;set lib.src;x=&flag.;run;proc sql;drop table lib.src;quit;')
    assert.matches('io.snapshot_inputs(["lib.src"])',code,1,true)
    local result=compile('%let name=src;proc sql;drop table lib.&name.;quit;')
    assert.is_false(result.ok)
    assert.equals('SEM-MUTATION',result.diagnostics[1].code)
  end)

  it('binds each volatile call once before reads of its assigned value',function()
    local code=generate([[
      data t;set src;u=rand('uniform');v=rand('uniform');saved=u;
      token=uuidgen();other=uuidgen();copy=token;run;]])
    local _,draws=code:gsub('F%.rand%(%)','')
    local _,tokens=code:gsub('SAS%.uuidgen%(%)','')
    assert.equals(2,draws)
    assert.equals(2,tokens)
    assert.matches('withColumn("u_1", F.rand())',code,1,true)
    assert.matches('withColumn("saved_3", F.col("`u_1`"))',code,1,true)
  end)

  it('enforces schema at the external read, once across copies and wildcards',function()
    local source=[[
      data t;set src;x=x+1;run;
      proc sql;create table saved as select * from t;select * from src;quit;]]
    local code=generate(source,true)
    local _,checks=code:gsub('SAS%.declared_input','')
    assert.equals(1,checks)
    assert.matches('io.read("src").transform(SAS.declared_input, ["id", "x", "y"])',code,1,true)
    assert.is_nil(generate(source,false):find('SAS.declared_input',1,true))
  end)

  it('keeps declared fields unchanged when a macro selects a column',function()
    local code=generate('%let measure=x;data selected;set src;value=&measure.;run;',true)
    assert.matches('SAS.declared_input, ["id", "x", "y"]',code,1,true)
    assert.matches('F.col(sas_measure)',code,1,true)
  end)

  it('guards row and group overflow across Spark SQL and DataFrame emission',function()
    local r=compile([[
      data t;set src;a=sum(x,y);b=range(x,y);run;
      proc sql;create table g as select id,sum(x) as total from src group by id;quit;]])
    assert.is_true(r.ok)
    assert.matches('SAS.finite(F.sum(',r.sql.python,1,true)
    local rows=r.sql.statements[1].sql:gsub('%s+',' ')
    assert.matches('s -> CASE WHEN ABS(s)',rows,1,true)
    assert.matches('delta -> CASE WHEN ABS(delta)',rows,1,true)
    assert.matches('CASE WHEN ABS(SUM(',r.sql.statements[2].sql:gsub('%s+',' '),1,true)
  end)
end)
