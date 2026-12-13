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

describe('Native Spark functions',function()
  local function compile(source,target)
    return compiler.transpile(source,{dialect=target,schema_provider={
      ['work.a']={{name='x',type='numeric'},{name='y',type='numeric'},
        {name='s',type='character',length=10}}}})
  end
  for _,target in ipairs{'spark','pyspark'} do
    it('compiles native expressions without runtime registration on '..target,function()
      local result=compile([[
        data b; set a;
        a1=strip(s); a2=trim(s); a3=trimn(s); a4=upcase(s); a5=lowcase(s);
        a6=compbl(s); a7=length(s); a8=lengthn(s); a9=lengthc(s); a10=lengthm(s);
        a11=qtr(x); a12=ceil(x); a13=ceilz(x); a14=floor(x); a15=floorz(x);
        a16=intz(x); a17=rounde(x,.01); a18=roundz(x); a19=ifc(x,s,'n','m');
        a20=ifn(x,1,0,.); a21=put(x,z5.);
        run;
      ]],target)
      assert.is_true(result.ok)
      assert.is_nil(result.sql.runtime_functions)
      assert.matches('%05.0f',result.sql.statements[1].sql,1,true)
    end)
    it('keeps PROC SQL sample aggregates separate from row statistics on '..target,function()
      local result=compile([[
        proc sql;
        select std(x), var(x) from a;
        select std(x,y), var(x,y), median(x,y), largest(2,x,y), smallest(1,x,y) from a;
        quit;
      ]],target)
      assert.is_true(result.ok)
      assert.matches('STDDEV_SAMP',result.sql.statements[1].sql,1,true)
      assert.matches('VAR_SAMP',result.sql.statements[1].sql,1,true)
      assert.matches('ARRAY_COMPACT',result.sql.statements[2].sql,1,true)
    end)
    it('rejects invalid rank lists and format widths on '..target,function()
      for _,expr in ipairs{'largest(1)','smallest(2,s)','var(x,s)','ifn(x,y)','put(x,z0.)'} do
        assert.is_false(compile('data b;set a;t='..expr..';run;',target).ok,expr)
      end
    end)
  end
end)
