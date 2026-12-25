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
local schema={['work.src']={{name='seq',type='numeric'},{name='x',type='numeric'},
  {name='text',type='character',length=5}}}
local function compile(source,overrides)
  local options={dialect='pyspark',standalone=true,spark_fidelity='idiomatic',spark_lazy_work=true,
    missing_policy='collapse',strict=false,schema_provider=schema}
  for k,v in pairs(overrides or {}) do options[k]=v end
  return compiler.transpile(source,options)
end

describe('PySpark pre-deployment checks',function()
  it('warns once per executed configuration site with no values in the output',function()
    local r=compile([[
      %macro setup;
        %if 0 %then options obs=3;
        %do i=1 %to 2;
          options obs=10 yearcutoff=1950;
          libname raw oracle password="not_for_logs";
        %end;
      %mend;
      %setup;
      data result; options='options obs=5'; libname=1; run;
    ]])
    assert.is_true(r.ok)
    assert.is_false(r.sql.authoritative)
    assert.same({'SAS-OPTIONS-IGNORED','SAS-LIBNAME-IGNORED'},r.metadata.incomplete_codes)
    assert.equals(2,#r.diagnostics)
    for i,d in ipairs(r.diagnostics) do
      assert.equals(i+3,d.span.start_line)
      assert.is_nil(d.message:find('not_for_logs',1,true))
      assert.matches(d.code,r.sql.python,1,true)
    end
    assert.is_nil(r.sql.python:find('not_for_logs',1,true))
  end)

  it('blocks lost or incomplete results only on request, including in standalone jobs',function()
    for _,case in ipairs{
      {'options obs=2; data want; x=1; run;','SAS-OPTIONS-IGNORED'},
      {'libname a "/example"; data want; x=1; run;','SAS-LIBNAME-IGNORED'},
      {'%unavailable(); data want; x=1; run;','MACRO-STUB'},
      {'data want; x=beta(2,3); run;','SEM-STANDALONE-MPMATH'},
      {'proc export data=src outfile="skip.xlsx" dbms=xlsx; run;','SEM-STANDALONE-OPENPYXL'},
      {'data want; set src; if x=.A then x=2; run;','SEM-110'},
    } do
      local result=compile(case[1],{fail_on_incomplete=true})
      assert.is_false(result.ok,case[1])
      assert.is_nil(result.sql)
      assert.same({case[2]},result.metadata.incomplete_codes)
      assert.equals('PY-INCOMPLETE',result.diagnostics[#result.diagnostics].code)
    end
    local ok=compile('data want; set src end=e; done=e; run;',{fail_on_incomplete=true})
    assert.is_true(ok.ok)
    assert.equals('SAS-ORDER-003',ok.diagnostics[1].code)
    assert.is_true(ok.sql.authoritative)
  end)

  it('accepts explicitly mapped LIBNAME directories but still blocks ignored settings',function()
    local opts={spark_schema='analytics',fail_on_incomplete=true}
    local ok=compile('libname out "/private/path"; data out.saved; x=1; run;',opts)
    assert.is_true(ok.ok)
    assert.equals('SAS-LIBNAME-MAPPED',ok.diagnostics[1].code)
    assert.equals('info',ok.diagnostics[1].severity)
    assert.matches('io.write(df_analytics_saved, "analytics.saved")',ok.sql.python,1,true)
    assert.is_nil(ok.sql.python:find('/private/path',1,true))
    for _,declaration in ipairs{
      'libname out oracle user=x password=y;',
      'libname out "/private/path" access=readonly;',
      'libname out "&unknown.";','libname out clear;',
      'libname out "/first"; libname out "/second";',
      '%macro bind(p); libname out &p; %mend; %bind("/first"); %bind(oracle);'
    } do
      local r=compile(declaration..' data out.saved; x=1; run;',opts)
      assert.is_false(r.ok,declaration)
      assert.same({'SAS-LIBNAME-IGNORED'},r.metadata.incomplete_codes)
    end
  end)

  local partial=[[
    data result; x=beta(2,3); run;
    proc export data=result outfile="skip.xlsx" dbms=xlsx; run;
  ]]
  local math_code,xlsx_code='SEM-STANDALONE-MPMATH','SEM-STANDALONE-OPENPYXL'

  it('keeps both package warnings and marks allowed output for review',function()
    local r=compile(partial,{fail_on_incomplete=true,allow_incomplete={'mpmath','openpyxl'}})
    assert.is_true(r.ok)
    assert.is_false(r.sql.authoritative)
    assert.same({math_code,xlsx_code},r.metadata.incomplete_codes)
    assert.is_nil(r.metadata.blocking_codes)
    local header=r.sql.python:match('^[^\n]+')
    assert.matches('PY-INCOMPLETE',header,1,true)
    for i,code in ipairs(r.metadata.incomplete_codes) do
      assert.equals(code,r.diagnostics[i].code)
      assert.equals('warning',r.diagnostics[i].severity)
      assert.matches(code,header,1,true)
    end
  end)

  it('lists only unapproved diagnostics in the blocking error',function()
    for _,case in ipairs{
      {partial,{'mpmath'},xlsx_code},
      {partial,{'openpyxl'},math_code},
      {'options obs=2; '..partial,{'mpmath','openpyxl'},'SAS-OPTIONS-IGNORED'},
    } do
      local r=compile(case[1],{fail_on_incomplete=true,allow_incomplete=case[2]})
      assert.is_false(r.ok)
      assert.is_nil(r.sql)
      assert.same({case[3]},r.metadata.blocking_codes)
      local warnings={}
      for _,d in ipairs(r.diagnostics) do
        if d.severity=='warning' then warnings[d.code]=true end
      end
      local err=r.diagnostics[#r.diagnostics]
      assert.equals('PY-INCOMPLETE',err.code)
      assert.matches(case[3],err.message,1,true)
      for _,code in ipairs{math_code,xlsx_code} do
        assert.is_true(warnings[code])
        if code~=case[3] then assert.is_nil(err.message:find(code,1,true)) end
      end
    end
  end)

  it('rejects invalid exceptions and missing prerequisite flags',function()
    for _,opts in ipairs{
      {allow_incomplete={'mpmath'}},
      {fail_on_incomplete=true,standalone=false,allow_incomplete={'openpyxl'}},
      {fail_on_incomplete=true,allow_incomplete=true},
      {fail_on_incomplete=true,allow_incomplete={}},
      {fail_on_incomplete=true,allow_incomplete={'mpmath','mpmath'}},
      {fail_on_incomplete=true,allow_incomplete={'mpmath','unknown'}},
    } do
      assert.has_error(function() compile(partial,opts) end)
    end
  end)

  it('continues to block every other incomplete conversion in a mixed job',function()
    local function columns(width)
      return {{name='x',type='numeric'},{name='city',type='character',length=width}}
    end
    local source=[[
      options obs=2;
      libname foo '/ignored';
      %unavailable();
    ]]..partial..[[
      data want; set small large; if x=.A then z=3; run;
      proc append base=small data=large force; run;
    ]]
    local r=compile(source,{fail_on_incomplete=true,allow_incomplete={'mpmath','openpyxl'},
      schema_provider={small=columns(2),large=columns(10)}})
    assert.is_false(r.ok)
    assert.is_nil(r.sql)
    assert.equals(8,#r.metadata.incomplete_codes)
    assert.same({'SAS-OPTIONS-IGNORED','SAS-LIBNAME-IGNORED','MACRO-STUB',
      'SEM-SET-TRUNCATION','SEM-110','SAS-APPEND-FORCE'},r.metadata.blocking_codes)
  end)

  it('preserves previous CLI output until all blocking warnings have been addressed',function()
    local input,output,log=os.tmpname(),os.tmpname(),os.tmpname()
    local function write(path,body)
      local file=assert(io.open(path,'wb'))
      file:write(body)
      file:close()
    end
    local function read(path)
      local file=assert(io.open(path,'rb'))
      local value=file:read('a')
      file:close()
      return value
    end
    write(input,partial)
    write(output,'previous result')
    local cmd=('lua cli/sas2pyspark -t pyspark --standalone --fail-on-incomplete -i %q -o %q 2>%q'):format(input,output,log)
    local _,_,status=os.execute(cmd)
    local contents,diagnostics=read(output),read(log)
    local allowed=os.execute(cmd..' --allow-incomplete mpmath,openpyxl')
    local generated,warnings=read(output),read(log)
    os.remove(input)
    os.remove(output)
    os.remove(log)
    assert.equals(1,status)
    assert.matches('PY-INCOMPLETE',diagnostics,1,true)
    assert.equals('previous result',contents)
    assert.is_true(allowed)
    assert.matches('PY-INCOMPLETE',generated,1,true)
    assert.matches(math_code,warnings,1,true)
    assert.matches(xlsx_code,warnings,1,true)
  end)
end)

describe('Array list expansion and SET END=',function()
  it('checks each dimension and rejects conflicting controls',function()
    for _,case in ipairs{
      {'set src end=seq;','SEM-SET'},
      {'set src end=f end=g;','SEM-SET'},
      {'set src nobs=f end=f;','SEM-SET'},
      {'set src end=done; done=0;','SEM-SET'},
      {'set src; array a[2,2]; x=a[1,3];','SEM-ARRAY-INDEX'},
      {'set src; array a[2,2]; a[0,2]=1;','SEM-ARRAY-INDEX'},
      {'array a(64,65);','SEM-ARRAY'},
      {'array a(2,2); x=dim(a,3);','SEM-ARRAY'},
      {'set src; x=sum(of absent[*]);','SEM-ARRAY'},
      {'set src; array a[2] _temporary_; if x>0 then a[1]=x;','SEM-ARRAY-RETAIN'},
      {'set src; array a[2] _temporary_; x=sum(of a[*]); a[1]=2;','SEM-ARRAY-RETAIN'},
      {'set src; array a[2] _temporary_; a[seq]=x;','SEM-ARRAY-RETAIN'},
      {'set src; array a[2] r1-r2 (1 2); r2=x;','SEM-ARRAY-RETAIN'},
    } do
      local r=compile('data want; '..case[1]..' run;')
      assert.is_false(r.ok,case[1])
      assert.equals(case[2],r.diagnostics[1].code,case[1])
    end
  end)

  it('reads temporary matrices, variable lists and explicit bounds',function()
    local r=compile([[
      data want;
        set src;
        array a(0:1,2) _temporary_ (1 2 3 4);
        v1=a(0,1); v2=a{1,2}; v3=a[1,1];
        total=sum(of a[*]); lo=lbound(a); maxcol=hbound(a,2);
        m=mean(of v:); n=nmiss(of _numeric_); text2=catx('-',of _character_);
      run;
    ]])
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    assert.is_nil(r.sql.python:find('sas_runtime',1,true))
  end)

  it('expands KEEP and DROP selectors on output and keeps temporary cells private',function()
    local r=compile([[
      data numbers;
        keep _numeric_;
        set src;
        array cell[2] _temporary_ (1 2);
        cell[1]=x;
        total=sum(of cell[*]);
      run;
      data trimmed;
        set numbers;
        array measurements[*] score1-score3;
        drop score: seq;
      run;
    ]])
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    local function names(index)
      local result={}
      for _,col in ipairs(r.sql.output_manifest.tables[index].columns) do
        result[#result+1]=col.name
      end
      return result
    end
    assert.same({'seq','x','total'},names(1))
    assert.same({'x','total'},names(2))
  end)

  it('skips unused END and requires a real order in strict mode',function()
    local r=compile('data want; set src end=done; run;')
    assert.is_true(r.ok)
    assert.same({},r.diagnostics)
    assert.is_nil(r.sql.python:find('F.lead(',1,true))
    r=compile('data want; set src end=done; if done; run;',
      {spark_fidelity='strict',spark_lazy_work=false})
    assert.is_false(r.ok)
    assert.equals('SEM-ORDER-REQUIRED',r.diagnostics[1].code)
  end)
end)
