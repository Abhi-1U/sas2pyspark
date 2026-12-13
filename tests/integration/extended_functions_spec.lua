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

describe('Extended SAS functions',function()
  local function compile(source,target)
    return compiler.transpile(source,{dialect=target or 'pyspark',schema_provider={
      src={{name='x',type='numeric',label='Source label',format='z5.'},
           {name='s',type='character',length=10}}}})
  end

  for _,target in ipairs{'spark','pyspark'} do
    it('uses native SQL for literal formats, metadata, statistics and random draws on '..target,function()
      local r=compile([[
        proc sql;
        select vlabel(x),vname(s),vvalue(x),putn(x,'z4.'),inputn(s,'8.'),
               css(x,2),pctl(25,x,3),whichc(s,'a'),sin(x),uuidgen(1,1),rand('normal')
        from src;
        quit;
      ]],target)
      assert.is_true(r.ok)
      local sql=r.sql.statements[1].sql
      for _,text in ipairs{'Source label','%05.0f','%04.0f','AGGREGATE','ARRAY_POSITION','UNHEX','RANDN()'} do
        assert.matches(text,sql,1,true)
      end
      assert.is_nil(r.sql.runtime_functions)
    end)
  end

  it('resolves declarations for the whole step and carries metadata into subsequent steps',function()
    local r=compile([[
      data mid; set src; title=vlabel(x); code=vvalue(x); label x='New label'; format x z6.; run;
      data finished; set mid; title2=vlabel(x); code2=vvalue(x); run;
    ]])
    assert.is_true(r.ok)
    for _,stmt in ipairs(r.sql.statements) do
      assert.matches('New label',stmt.sql,1,true)
      assert.matches('%06.0f',stmt.sql,1,true)
    end
  end)

  it('expands explicit OF lists and numbered variable ranges',function()
    local r=compile([[
      data dest; set src;
        a1='z'; a2='b'; a3='a'; call sortc(of a1-a3);
        x1=1; x2=2; x3=3; c=css(of x1-x3); q=pctl(50,of x x1 x2);
        w=whichc(s,of a1-a3); text=putn(x,'z3.',5);
      run;
    ]])
    assert.is_true(r.ok)
    assert.matches('%05.0f',r.sql.statements[1].sql,1,true)
    assert.is_nil(r.sql.runtime_functions)
  end)

  it('rejects bad shape, type, metadata expressions and repeated output variables',function()
    for _,stmt in ipairs{"call sortc(s,s)","call sortc(x,s)","t=vname(x+1)","t=whichn(x)",
        "t=putc(s,'z5.')","t=irr(1,2)","t=uuidgen(1,x)","t=atan2(x)","t=rand(1)"} do
      local r=compile('data result; set src; '..stmt..'; run;')
      assert.is_false(r.ok,stmt)
    end
  end)
end)
