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

describe('PySpark assignment types for new DATA-step columns', function()
  local function compile(body,mode)
    return compiler.transpile('data work.derived; set src; '..body..' run;',{
      dialect='pyspark',spark_profile='minio-delta',spark_lazy_work=mode=='lazy',
      spark_fidelity=mode=='lazy' and 'idiomatic' or mode,
      schema_provider={src={{name='id',type='numeric'},{name='checkout_date',type='numeric',format='date9.'},
        {name='code',type='character',length=6}}}})
  end
  local function diagnostics(r,code)
    local found={}
    for _,d in ipairs(r.diagnostics) do
      if d.code==code then found[#found+1]=d end
    end
    return found
  end
  local function success(r,source)
    local messages={}
    for _,d in ipairs(r.diagnostics) do messages[#messages+1]=d.code..' '..d.message end
    assert.is_true(r.ok,source..'\n'..table.concat(messages,'\n'))
    local fields={}
    for _,c in ipairs(r.sql.output_manifest.tables[1].columns) do fields[c.name]=c.sas end
    local warnings=diagnostics(r,'SAS-TYPE-INFERENCE')
    assert.equals(#warnings,select(2,r.sql.python:gsub('# WARNING SAS%-TYPE%-INFERENCE','')),source)
    for _,d in ipairs(warnings) do
      assert.equals('warning',d.severity)
      assert.is_truthy(d.span.start_offset)
      assert.is_truthy(r.sql.python:find('# WARNING SAS-TYPE-INFERENCE '..d.message,1,true),source)
    end
    return fields,warnings
  end
  local forms={
    'if id then v=%s; else v=%s;',
    'if id then do; v=%s; end; else do; v=%s; end;',
    'if id then do; if id=7 then v=%s; else v=%s; end;',
    'do i=1 to 2; if i=1 then v=%s; else v=%s; end;',
    'if missing(id) then v=%s; else if id>0 then v=%s;',
    'v=%s; if id>0 then v=%s;',
    'do; v=%s; v=%s; end;',
    'if 0 then v=%s; else v=%s;'
  }
  for _,mode in ipairs{'strict','idiomatic','lazy'} do
    local strict=mode=='strict'
    it(mode..' resolves first assignments in source order across branches and loops',function()
      local date='mdy(month(checkout_date),15,year(checkout_date))'
      for _,form in ipairs(forms) do
        for _,pair in ipairs{
          {"''","123"},{"''",date,true},{"''","'15JAN2026'd",true},{"''","checkout_date",true},
          {"''","id*2"},{".","123"},{".",date},{"123","''"},{date,"''"},
          {"''","'ABC'"},{"''","''"}
        } do
          local source=form:format(pair[1],pair[2])
          local fields,warnings=success(compile(source,mode),source)
          local text=pair[2]=="'ABC'" or pair[1]=="''" and (strict or pair[2]=="''")
          assert.equals(text and 'character' or 'numeric',fields.v.type,source)
          assert.equals(text and (not strict and pair[2]=="'ABC'" and 3 or 1) or 8,fields.v.length,source)
          if pair[3] and not strict then
            assert.equals('date',fields.v.temporal and fields.v.temporal.kind,source)
          end
          assert.equals(pair[1]=="." and 0 or 1,#warnings,source)
        end
      end
    end)
    it(mode..' reports each column once and considers late assignments, widths and dependencies',function()
      local source=[[
        if id then do; price=''; month_day=""; result=' '; flag=''; end;
        else do;
          price=id*2;
          d=mdy(1,15,2026);
          month_day=d;
          if id=1 then result='OK'; else result=code;
          flag='    ';
        end;
        if id>10 then result='APPROVED';
      ]]
      local fields,warnings=success(compile(source,mode),source)
      assert.equals(4,#warnings)
      assert.equals(strict and 'character' or 'numeric',fields.price.type)
      assert.equals(strict and 1 or 8,fields.result.length)
      assert.equals(1,fields.flag.length)
      local messages={}
      for _,d in ipairs(warnings) do messages[d.message:match('^%S+')]=d.message end
      assert.matches(strict and 'BEST1%.' or 'NULL',messages.price)
      if not strict then assert.equals('date',fields.month_day.temporal.kind) end
    end)
    it(mode..' respects explicit descriptors and input widths',function()
      local source=[[
        length a 8 fixed $2;
        format b yymmn6. c $6.;
        informat d yymmdd10. e $char7.;
        if id then do; a=''; b=''; c=''; d=''; e=''; fixed=''; code=''; end;
        else do; a=7; b=mdy(1,15,2026); c=123; d=checkout_date; e='ABC'; fixed='ABC'; code='LONGER'; end;
      ]]
      local fields,warnings=success(compile(source,mode),source)
      assert.equals('numeric',fields.a.type)
      assert.equals('date',fields.b.temporal.kind)
      assert.equals('date',fields.d.temporal.kind)
      assert.equals(6,fields.c.length)
      assert.equals(7,fields.e.length)
      assert.equals(2,fields.fixed.length)
      assert.equals(6,fields.code.length)
      assert.equals(5,#warnings)
      assert.is_false(compile("if id then code=''; else code=123;",mode).ok)
    end)
    it(mode..' preserves expression types and warns about genuine conflicts',function()
      for _,source in ipairs{
        "if id then v='ABC'; else v=123;",
        "if id then v=1; else v='42';",
        "v=''; if id=1 then v=123; else if id=2 then v='N/A';"
      } do
        local r=compile(source,mode)
        assert.equals(1,#diagnostics(r,'SAS-TYPE-INFERENCE'))
        if strict then
          local fields=success(r,source)
          assert.equals(source:find('then v=1;',1,true) and 'numeric' or 'character',fields.v.type)
        else
          assert.is_false(r.ok)
          assert.matches('conflicting nonblank',diagnostics(r,'SEM-ASSIGN')[1].message)
        end
      end
    end)
  end
  it('resolves dependent blank-first columns, unpopulated dates and queued values',function()
    local source=[[
      format default_date date9.;
      x=''; y=''; z=''; prior='';
      if id=1 then x=y; else y=3;
      if id=0 then z=default_date;
      prior=lag(id);
    ]]
    local r=compile(source,'lazy')
    local fields,warnings=success(r,source)
    assert.equals(4,#warnings)
    assert.equals('numeric',fields.x.type)
    assert.equals('numeric',fields.y.type)
    assert.equals('numeric',fields.prior.type)
    assert.equals('date',fields.z.temporal.kind)
    assert.equals(1,#diagnostics(r,'SAS-ORDER-003'))
    assert.equals(1,#diagnostics(r,'SAS-UNINITIALIZED'))
  end)
  it('does not hide real expression errors and infers PUT widths',function()
    assert.equals(1,#diagnostics(compile("v=''; if id then v=unknown_column;",'lazy'),'SEM-UNBOUND'))
    local source="v=''; if id then v=put(checkout_date,yymmn6.);"
    local fields=success(compile(source,'lazy'),source)
    assert.equals(6,fields.v.length)
  end)
end)
