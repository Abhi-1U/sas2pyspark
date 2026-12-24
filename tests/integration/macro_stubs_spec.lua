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
  options=options or {}
  options.dialect=options.dialect or 'pyspark'
  options.schema_provider={src={{name='x',type='numeric'}}}
  return compiler.transpile(source,options)
end

local function review(source,options)
  local result=compile(source,options)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  assert.is_false(result.sql.authoritative)
  assert.is_true(result.sql.requires_python)
  assert.is_true(#result.diagnostics>0)
  for _,d in ipairs(result.diagnostics) do
    assert.equals('warning',d.severity)
    assert.equals('MACRO-STUB',d.code)
  end
  return result.sql.python,result
end

local function ordered(code,fragments)
  local pos=1
  for _,fragment in ipairs(fragments) do
    local _,last=code:find(fragment,pos,true)
    assert.is_truthy(last,'Expected in order: '..fragment)
    pos=last+1
  end
end

describe('Unimplemented macro calls in generated Python',function()
  for _,options in ipairs{
    {},{spark_fidelity='idiomatic'},{spark_profile='minio-delta',retain_macros=true},
    {spark_lazy_work=true,retain_macros=true},
  } do
    local mode=options.spark_lazy_work and 'lazy' or options.spark_profile or options.spark_fidelity or 'default'
    it('preserves subcalls, order and arguments in '..mode,function()
      local code,result=review([[%macro driver(name);
  %audit(&name,level=2);
  data &name.; set src; n=x+1; run;
  %AUDIT(done);
%mend;
%driver(first);
%driver(second);
%finish;]],options)
      assert.equals(3,#result.diagnostics)
      assert.equals(2,result.diagnostics[1].span.start_line)
      assert.equals(4,result.diagnostics[2].span.start_line)
      assert.equals(8,result.diagnostics[3].span.start_line)
      assert.equals(2,#result.sql.output_manifest.tables)
      local _,definitions=code:gsub('def stub_macro_audit%(','')
      assert.equals(1,definitions)
      ordered(code,{'# WARNING MACRO-STUB %AUDIT','def stub_macro_audit(spark, *args):',
        '# TODO','raise NotImplementedError','def run(','# SAS line 2 %audit(&name,level=2)',
        'stub_macro_audit(spark, "first", "level=2")','first','stub_macro_audit(spark, "done")',
        'stub_macro_audit(spark, "second", "level=2")','second','stub_macro_audit(spark, "done")',
        'stub_macro_finish(spark)','return '})
    end)
  end

  it('binds nested scalar results through local variables and supported macro arguments',function()
    local code,r=review([[
      %let today=%sysfunc(custom_today());
      %let month=%sysfunc(custom_intnx(month,&today,0,b),yymmn6.);
      %macro emit(value);
        %local label;
        %let label=period-&value;
        data report;
          length month $16;
          month="&label.";
          number=&today+%newfn(%eval(3+4));
        run;
      %mend;
      %emit(&month);
    ]],{spark_lazy_work=true,retain_macros=true})
    ordered(code,{'def run(','stub_value_1 = stub_sysfunc_custom_today(spark)',
      'float(stub_value_1)','stub_sysfunc_custom_intnx(spark, "month", str(stub_value_1), "0", "b", "yymmn6.")',
      'fit_sas_text("period-" + str(stub_value_2), 16)','stub_macro_newfn(spark, "7")',
      'float(stub_value_3)','F.lit(sql_parameters['})
    assert.is_nil(code:find('SAS_TODAY:',1,true))
    assert.equals(16,r.sql.output_manifest.tables[1].columns[1].sas.length)
  end)

  it('keeps stand-alone calls, inline calls and SQL references distinct',function()
    local code,r=review([[
      %check();
      proc sql;
        select %amount(x) as n, "v=%tag(a)" as text from src;
        %check(done);
        select x+3 as later from src;
      quit;
      %finish();
    ]])
    ordered(code,{'def run(','stub_macro_check(spark)','stub_macro_amount(spark, "x")',
      'stub_macro_tag(spark, "a")','queries.append(', 'args=sql_parameters',
      'stub_macro_check(spark, "done")','queries.append(','stub_macro_finish(spark)'})
    assert.matches(':sas_stub_2',r.sql.statements[1].sql,1,true)
    assert.matches(':sas_stub_3_text',r.sql.statements[1].sql,1,true)
  end)

  it('emits a job containing only an unknown macro and quotes its arguments',function()
    local code=review([[%log("a,b",
        message='say "hello"');]])
    assert.matches([[stub_macro_log(spark, "\"a,b\"", "message='say \"hello\"'")]],code,1,true)
    assert.matches([[# SAS line 1 %log("a,b",]],code,1,true)
  end)

  it('preserves a bare child call before MEND without consuming the next step',function()
    local code=review('%macro parent; %child %mend; %parent; data last;x=5;run;')
    ordered(code,{'def run(','stub_macro_child(spark)','saveAsTable("`last`")'})
  end)

  it('schedules standalone SYSFUNC before the first lazy read and keeps array indices dynamic',function()
    local code=review([[
      %macro setup;
        %sysfunc(custom_setup(src));
      %mend;
      %setup;
      data want; set src;
        other=100;
        array nums[2] x other;
        choice=nums[%which()];
      run;
    ]],{spark_lazy_work=true})
    ordered(code,{'def run(','stub_sysfunc_custom_setup(spark, "src")','stub_macro_which(spark)',
      'io.read("src")','SAS.array_index(F.lit(sql_parameters["sas_stub_2"])'})
  end)

  it('retains static macro behavior and ignores unexecuted or protected calls',function()
    local r=compile([[
      %macro known(value); data out; n=&value.; text='%fake(x)'; run; %mend;
      %if 0 %then %skipped();
      /* %fake() */
      options code=%unused();
      libname lib "%unavailable(path)";
      %let d=%sysfunc(mdy(1,1,2024));
      %known(%length(abc));
    ]],{spark_lazy_work=true})
    assert.is_true(r.ok)
    assert.is_false(r.sql.authoritative)
    assert.same({'SAS-OPTIONS-IGNORED','SAS-LIBNAME-IGNORED'},r.metadata.incomplete_codes)
    assert.is_nil(r.sql.macro_stubs)
    assert.is_nil(r.sql.python:find('NotImplementedError',1,true))
    assert.matches('n=3;',r.ast.expanded_source,1,true)
  end)

  it('keeps invalid syntax, unsupported structure and non-Python targets diagnostic',function()
    for _,source in ipairs{
      '%unknown(unclosed;',
      '%let v=%eval(2/0);',
      '%let v=%sysfunc(mdy(1,2));',
      '%let v=%length(a,b);',
      'data bad; x=&undefined;run;',
      '%if %unknown(flag) %then %do; data out; n=1;run; %end;',
      '%let n=%unknown();%do i=1 %to &n; %end;',
      '%unknown(); data out; y=missing_column;run;',
      '%macro known(a); %mend; %known(1,2);',
    } do
      local r=compile(source)
      assert.is_false(r.ok,source)
      assert.is_nil(r.sql)
    end
    for _,source in ipairs{
      'data out_%suffix(); x=1;run;',
      'data out;set src(obs=%limit());run;',
    } do
      local r=compile(source)
      assert.is_false(r.ok,source)
      assert.equals('MACRO-STUB-CONTEXT',r.diagnostics[1].code)
    end
    for _,dialect in ipairs{'spark','postgres'} do
      local r=compile('%audit(abc); data out; x=1;run;',{dialect=dialect})
      assert.is_false(r.ok)
      assert.equals('MACRO-SUBSET',r.diagnostics[1].code)
    end
  end)
end)
