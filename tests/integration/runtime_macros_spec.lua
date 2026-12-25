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
local literals=require('sas2pyspark.lexer.literals')

local function transpile(source,opts)
  opts=opts or {}
  opts.dialect='pyspark'
  opts.schema_provider={src={{name='id',type='numeric'},{name='label',type='character',length=8}}}
  opts.observation_order={['work.src']={key='id',stable=true,unique=true,source='metadata'}}
  if not opts.spark_fidelity then opts.spark_lazy_work=true end
  return compiler.transpile(source,opts)
end
local function job(source,opts)
  local r=transpile(source,opts)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  assert.is_nil(r.sql.macro_stubs)
  -- The window planner catches unsupported statistics on some Spark clients.
  assert.is_nil(r.sql.python:find('raise NotImplementedError',1,true))
  if opts and opts.standalone then assert.is_nil(r.sql.python:find('sas_runtime',1,true)) end
  return r.sql.python,r
end

describe('SAS macro processing in PySpark',function()
  it('supports fractional arithmetic, simple quoting, indirect names and post-tested macro loops',function()
    local _,r=job([[
      %global batch;
      %let i=1;
      %let amount1=%sysevalf(1.2 + (2.5*2));
      %let batch=%upcase(%str(abc, xyz));
      %let separator=%str(, );
      %let counter=0;
      %do %until(&counter=2); %let counter=%eval(&counter+1); %end;
      %put checked &counter.;
      data x; v=&&amount&i; n=&counter; s="&batch.&separator.%lowcase(HELLO)";
       ok=%sysevalf(0.2<1,boolean); up=%sysevalf(10/3,ceil); down=%sysevalf(10/3,floor); run;
    ]],{standalone=true,retain_macros=true})
    assert.matches('v=6.2; n=2; s="ABC, XYZ, hello";',r.ast.expanded_source,1,true)
    assert.matches('ok=1; up=4; down=3;',r.ast.expanded_source,1,true)
    assert.equals('MACRO-PUT',r.diagnostics[1].code)
    assert.equals('checked 2',r.diagnostics[1].message)
  end)

  it('resolves calendar intervals including leap years with fixed SAS day arithmetic',function()
    local _,r=job([[
      %let start=%sysfunc(mdy(1,31,2024));
      %let leap=%sysfunc(intnx(month,&start,1,same));
      %let label=%sysfunc(putn(&leap,date9.));
      %let month=%sysfunc(intnx(month,&start,-1,end),yymmn6.);
      %let quarter=%sysfunc(intnx(qtr,&start,0,end),yymmddn8.);
      %let next=%sysfunc(intnx(year,'29FEB2024'd,1,s),yymmdd10.);
      data check; s="&label. &month. &quarter. &next."; run;
    ]])
    assert.matches('29FEB2024 202312 20240331 2025-02-28',r.ast.expanded_source,1,true)
  end)

  it('freezes the compiler date once and warns when the result is date-dependent',function()
    local _,r=job([[
      %let now=%sysfunc(today());
      %let stamp=%sysfunc(date(),date9.);
      data check; x=&now.; value="&stamp. &sysdate9"; run;
    ]],{standalone=true})
    local days,stamp,automatic=r.ast.expanded_source:match('x=(%d+); value="(%w+) (%w+)"')
    assert.is_truthy(days)
    assert.equals(stamp,automatic)
    assert.equals(tonumber(days),literals.scan("'"..stamp.."'d",1).value)
    assert.equals('MACRO-TODAY',r.diagnostics[1].code)
  end)

  it('resolves includes once reached, preserving the caller scope and relative origin',function()
    local opened={}
    local library={
      ['sub/macros.sas']=[[%macro make; %include "nested.sas"; data want; tag="&word."; run; %mend;]],
      ['nested.sas']=[[%let word=%upcase(ok);]],
    }
    local _,r=job([[
      %let dir=sub;
      %if 0 %then %include "ignored.sas";
      /* %include "ignored.sas"; */
      %include "&dir./macros.sas";
      %make;
    ]],{include_resolver=function(name,parent)
      opened[#opened+1]={name,parent}
      return library[name],name
    end})
    assert.same({{'sub/macros.sas'},{'nested.sas','sub/macros.sas'}},opened)
    assert.matches('tag="OK"',r.ast.expanded_source,1,true)
    assert.equals(4,r.ast.steps[1].span.start_line)
  end)

  it('diagnoses missing, invalid, recursive and excessive includes',function()
    for _,resolver in ipairs{
      function() return nil,'unavailable' end,
      function() return '%include "x.sas";','x.sas' end,
      function() return string.rep(' ',8*1024*1024+1) end,
    } do
      local r=transpile('%include "x.sas";',{include_resolver=resolver})
      assert.is_false(r.ok)
      assert.equals('MACRO-SUBSET',r.diagnostics[1].code)
    end
    assert.is_false(transpile('%include "no-resolver.sas";').ok)
    assert.is_false(transpile('%include fileref;').ok)
  end)

  it('uses explicit order for final and conditional SYMPUTX in a standalone job',function()
    local py,r=job([[
      data _null_; set src; call symputx('last_id',id); call symputx('last_name',label,'g'); run;
      data _null_; set src end=last; if last then call symputx('doubled',id*2); run;
      data got; x=&last_id; s="name=&last_name"; y=&doubled; run;
    ]],{standalone=true,retain_macros=true})
    assert.is_true(r.sql.requires_python)
    assert.equals(1,#r.sql.output_manifest.tables)
    assert.matches('orderBy("__sas_capture_order", ascending=False).first()',py,1,true)
    assert.matches('No observation reached CALL SYMPUTX',py,1,true)
    assert.matches('macro_numbers[3]',py,1,true)
    assert.matches('"name=" + macro_text[2]',py,1,true)
  end)

  it('handles numbered ranges and lists in later SQL and DATA expressions',function()
    local py=job([[
      proc sql noprint;
        select distinct id into :ids separated by ',' from src order by id;
        select label into :s01-:s99 from src order by id;
        select max(id) into :n from src;
        create table sqlout as select id from src where id in (&ids.) and id<=&n.;
      quit;
      data got; set src; if id not in (&ids); value="&s01 and &s03"; run;
    ]],{standalone=true,retain_macros=true})
    assert.matches('did not assign &S03 (requires 3 rows)',py,1,true)
    assert.matches('macro_text[2] + " and " + macro_text[4]',py,1,true)
    assert.matches('F.exists(F.lit(macro_numbers[1])',py,1,true)
    assert.matches('65534 bytes or elements',py,1,true)
    assert.matches('macro_numbers[101]',py,1,true)
  end)

  it('captures a final guarded group and combines numeric and text bindings',function()
    local py=job([[
      data _null_; set src end=done;
        if done then do;
          call symputx('last_id',id,'G');
          call symputx('last_label',label,'F');
        end;
      run;
      data got; message="&last_id.-&last_label."; run;
    ]],{standalone=true})
    assert.matches('macro_text[1] = _sas_capture_text(',py,1,true)
    assert.matches('macro_text[1] + "-" + macro_text[2]',py,1,true)
  end)

  it('preserves single-quoted text, including an unbound macro name, in SYMPUTX',function()
    local py=job([[
      data _null_; call symputx('value', '&undefined.'); run;
      data got; message="&value."; run;
    ]],{standalone=true})
    assert.matches('&undefined.',py,1,true)
  end)

  it('encodes quoted runtime strings without interpolating them as executable SQL',function()
    local py=job([[
      proc sql noprint; select label into :v from src order by id; quit;
      data got; code=&v; msg="Code &v."; run;
    ]],{spark_fidelity='strict',standalone=true})
    assert.matches('value.encode("utf-8").hex()',py,1,true)
    assert.matches('SELECT INTO :v returned no rows',py,1,true)
    assert.matches('sql_parameters["sas_capture_1_text"]',py,1,true)
  end)

  it('rejects invalid calls, ambiguous contexts and unsafe range controls',function()
    for _,source in ipairs{
      '%let a=%sysevalf(1/0);',
      '%let a=%sysevalf(1.2+3,nonsense);',
      'data _null_; call symputx(name,2); run;',
      'data _null_; call symputx("v",2); call symputx("w","&v"); run;',
      'data want; call symputx("v",2); run;',
      'proc sql noprint; select id into :v1-:w3 from src; quit;',
      'proc sql noprint; select id into :v1-:v10001 from src; quit;',
      'proc sql noprint; select id into :v separated by 1 from src; quit;',
      'proc sql noprint; select id into :v separated by "," from src; quit; data got; x=&v.; run;',
      'proc sql noprint; select max(id) into :v from src; quit; %if &v %then %let n=1;',
    } do
      assert.is_false(transpile(source).ok,source)
    end
  end)
end)
