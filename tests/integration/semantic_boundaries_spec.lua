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

local function compile(source,options)
  local opts={dialect='pyspark',spark_lazy_work=true,fail_on_incomplete=true,
    schema_provider={
      src={{name='x',type='numeric'},{name='s',type='character',length=5}},
      keys={{name='id',type='numeric',semantic_kind='reference_id'}},
    }}
  for key,value in pairs(options or {}) do opts[key]=value end
  return compiler.transpile(source,opts)
end

local function generated(source,options)
  local r=compile(source,options)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  return r.sql.python
end

describe('Migration boundary conditions',function()
  it('keeps reference comparisons integral on either side and throughout lists',function()
    local code=generated([[
      data a; set keys; if 9007199254740993=id; run;
      data b; set keys; if id in (5,9007199254740993); run;
      proc sql; create table c as select id from keys
        where id between -9007199254740993 and 9007199254740993; quit;
    ]])
    assert.matches('F.lit(9007199254740993)',code,1,true)
    assert.matches('isin(5, 9007199254740993)',code,1,true)
    assert.matches('F.lit(-9007199254740993)',code,1,true)
    assert.is_nil(code:find('9007199254740992',1,true))
    local lowest=generated('data t; set keys; if id=-9223372036854775808; run;')
    assert.matches('F.lit(-9223372036854775808)',lowest,1,true)
    local double=generated('data a; set src; if x=5; run;')
    assert.matches('F.lit(5.0)',double,1,true)
  end)

  it('rejects a lossy BIGINT comparison rather than rounding a key',function()
    for _,num in ipairs{'9223372036854775808','9007199254740993.0','1.25'} do
      local r=compile('data a; set keys; if id='..num..'; run;')
      assert.is_false(r.ok)
      assert.equals('SEM-REFERENCE-ID',r.diagnostics[1].code)
    end
  end)

  it('preserves stored width on both sides of INDEX and does not pad STRIP results',function()
    local code=generated([[data a; set src;
      x1=index(s,' '); x2=index('ABC',s); x3=index('ABC',strip(s)); run;]])
    local _,pads=code:gsub('SAS%.char_pad%(','')
    assert.equals(2,pads)
    assert.matches('SAS.strip(',code,1,true)
  end)

  it('recognizes WHERE predicates only inside a WHERE expression',function()
    local code=generated([[data a; set src;
      where x between 5 and 1 and s not like 'X%' or s contains 'AB'; run;
      data b; set src(where=(s is not missing)); run;]])
    assert.matches('F.like(',code,1,true)
    assert.matches('SAS.index(',code,1,true)
    for _,bad in ipairs{"where x between 1", "where s is blue", "where x like 'a'", "if s like 'a'"} do
      assert.is_false(compile('data a; set src; '..bad..'; run;').ok)
    end
  end)

  it('evaluates eligible macro dates once per run, including retained bindings',function()
    for _,retain in ipairs{true,false} do
      local code=generated([[%let d=%sysfunc(date());
        data a; day=&d; second=%sysfunc(today()); stamp="&sysdate9."; run;]],{retain_macros=retain})
      local _,calls=code:gsub('date%.today%(%)','')
      assert.equals(1,calls)
      assert.matches('sas_d: Optional[int] = None',code,1,true)
      assert.matches('sas_sysdate9: Optional[str] = None',code,1,true)
    end
  end)

  it('requires a pinned date for compile-time operations at the publication gate',function()
    local source=[[%let d=%sysfunc(today()); %if &d > 0 %then %do;
      data dst; day=&d; stamp="&sysdate9."; run; %end;]]
    local result=compile(source)
    assert.is_false(result.ok)
    assert.same({'MACRO-TODAY'},result.metadata.blocking_codes)
    local pinned=compile(source,{batch_date='2024-02-29'})
    assert.is_true(pinned.ok)
    assert.matches('day=23435',pinned.ast.expanded_source,1,true)
    assert.matches('29FEB2024',pinned.ast.expanded_source,1,true)
    assert.is_nil(pinned.sql.python:find('date.today()',1,true))
    assert.has_error(function() compile(source,{batch_date='2023-02-29'}) end)
  end)
end)
