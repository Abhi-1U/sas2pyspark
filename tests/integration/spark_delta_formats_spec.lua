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
local function compile(body,prefix)
  return compiler.transpile((prefix or '')..'data result; set src; '..body..' run;',{
    dialect='pyspark',spark_profile='minio-delta',datestyle='DMY',yearcutoff=1950,
    schema_provider={src={{name='x',type='numeric'},{name='y',type='numeric'},
      {name='s',type='character',length=32}}}})
end

describe('Delta numeric and format rendering',function()
  it('folds signed integer constants and skips fuzz only for proven integer operands',function()
    local folded=compile('z=mod(-7,3);')
    assert.is_true(folded.ok)
    assert.is_nil(folded.sql.python:find('SAS.mod',1,true))
    local fast=compile('z=mod(year(x),4);')
    assert.is_true(fast.ok)
    assert.is_nil(fast.sql.statements[1].sql:find('LOG2',1,true))
    local generic=compile('z=mod(x,y); q=modz(x,y);')
    assert.is_true(generic.ok)
    assert.matches('LOG2',generic.sql.statements[1].sql,1,true)
    assert.is_nil(generic.sql.python:find('sasrt_',1,true))
  end)

  it('uses native expressions for numeric CAT, BEST, formats and integral dates',function()
    local r=compile([[
      a=catx('-',year(x),month(x)); b=cat(x,y); c=cats(s,x); d=catt(x,y);
      e=put(x,best12.); f=putn(x,'BEST12.'); g=vvalue(y);
      h=put(x,comma10.2); i=input(s,anydtdte32.); j=put(x,datetime22.3);
      k=put(x,time12.3); l=put(s,$upcase12.); m=input(s,yymmdd8.);
    ]])
    assert.is_true(r.ok)
    assert.is_nil(r.sql.python:find('sasrt_',1,true))
    assert.matches('1950',r.sql.python,1,true)
    assert.matches('%,.2f',r.sql.python,1,true)
  end)

  it('keeps the new literal formats and informats native',function()
    local r=compile([[
      a=put(x,nlmny14.2); b=put(x,commax10.2); c=put(x,worddate18.);
      d=put(x,mmddyy8.); e=put(x,ddmmyy8.); f=put(x,yymmdd6.);
      g=input(s,monyy7.); h=input(s,datetime22.); i=input(s,time12.);
      j=input(s,dollar12.); k=input(s,percent8.); l=input(s,commax12.);
    ]])
    assert.is_true(r.ok)
    assert.is_nil(r.sql.python:find('sasrt_',1,true))
  end)

  it('returns a variable-length PUT record without declaring a Delta output',function()
    local options={dialect='pyspark',spark_profile='minio-delta',
      schema_provider={src={{name='s',type='character',length=8},{name='x',type='numeric'}}}}
    local function record(stmt)
      return compiler.transpile('data _null_; set src; '..stmt..' run;',options)
    end
    local result=record('put s $varying8. x;')
    assert.is_true(result.ok)
    assert.matches('queries.append',result.sql.python,1,true)
    assert.equals(0,#result.sql.output_manifest.tables)
    for _,stmt in ipairs{'put s $varying8. s;', 'put x $varying8. x;', 'put s $varying0. x;',
                         'put s $varying8. x; x=2;'} do
      assert.is_false(record(stmt).ok,stmt)
    end
  end)

  it('passes options to dynamic INPUTN',function()
    local r=compile("z=inputn('01/02/60',s);")
    assert.is_true(r.ok)
    assert.matches('DMY',r.sql.python,1,true)
    assert.matches('1950',r.sql.python,1,true)
  end)

  it('validates widths, decimal counts, and overlapping or empty intervals',function()
    for _,e in ipairs{'put(x,date12.)','put(x,worddate2.)','input(s,time4.)','input(s,datetime12.)',
        'put(s,$varying8.)','put(x,time8.2)','put(x,monyy4.)',
        'put(x,comma8.8)','input(s,anydtdte33.)','put(x,best33.)','put(s,$upcase0.)'} do
      assert.is_false(compile('a='..e..';').ok,e)
    end
    for _,range in ipairs{"0 - 10='a' 10 - 20='b'", "1 -< 1='a'", "0 -< 11='a' 10 <- 20='b'"} do
      assert.is_false(compile('a=put(x,band.);','proc format; value band '..range..'; run;').ok,range)
    end
    for _,range in ipairs{"0 -< 10='a' 10 - 20='b'", "0 - 10='a' 10 <- 20='b'", "0 <-< 10='a' 10 - 20='b'"} do
      assert.is_true(compile('a=put(x,band.);','proc format; value band '..range..'; run;').ok,range)
    end
  end)
end)
