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

describe('Standalone runtime',function()
  local function generate(profile,mode,standalone)
    local r=compiler.transpile('data result; x=fact(5); run;',{
      dialect='pyspark', spark_profile=profile, spark_fidelity=mode, standalone=standalone,
    })
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    return r.sql.python
  end

  it('embeds every runtime module except the optional math and workbook writers',function()
    local job=generate('minio-delta','strict',true)
    local expected,actual={},{}
    for name in require('lfs').dir('sas_runtime') do
      if name:match('%.py$') and name~='_mpmath.py' and name~='_xlsx.py' then expected[name]=true end
    end
    for name in job:gmatch('\n    "([%w_]+%.py)": ') do actual[name]=true end
    assert.same(expected,actual)
    assert.is_nil(job:find('openpyxl',1,true))
    assert.is_nil(job:find('et_xmlfile',1,true))
    assert.is_nil(job:match('# %%%% Generated PySpark job.*warnings%.warn%('))
    assert.equals(job,generate('minio-delta','strict',true))
  end)

  for _,profile in ipairs{'generic','minio-hive','minio-delta'} do
    it('uses the embedded package only when requested for '..profile,function()
      for _,mode in ipairs{'strict','idiomatic'} do
        local job=generate(profile,mode,true)
        local name=assert(job:match('_load_sas_runtime%("(_sasrt_%x+)"'))
        assert.is_nil(job:find('from sas_runtime',1,true))
        assert.is_truthy(job:find('from '..name..' import functions as SAS',1,true))
        assert.is_truthy(job:find('    _distribute_sas_runtime(spark)',1,true))
        local default=generate(profile,mode,nil)
        assert.is_truthy(default:find('from sas_runtime import functions as SAS',1,true))
        assert.is_nil(default:find('_load_sas_runtime',1,true))
      end
    end)
  end

  it('rejects invalid API options',function()
    assert.has_error(function() compiler.new{dialect='pyspark',standalone='true'} end,
      'standalone must be boolean')
    assert.has_error(function() compiler.new{dialect='spark',standalone=true} end,
      'standalone requires PySpark')
  end)
end)

describe('Standalone workbook exports',function()
  local xlsx='proc export data=unavailable outfile="out.xlsx" dbms=XLSX replace; run;'

  it('skips the export before resolving DATA= and preserves the step warning',function()
    for _,lazy in ipairs{false,true} do
      local r=compiler.transpile(xlsx,{
        dialect='pyspark',spark_profile='minio-delta',spark_lazy_work=lazy,standalone=true,
      })
      assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
      assert.equals(1,#r.diagnostics)
      local d=r.diagnostics[1]
      assert.equals('SEM-STANDALONE-OPENPYXL',d.code)
      assert.equals('warning',d.severity)
      assert.equals(1,d.span.start_line)
      local job=r.sql.python
      assert.is_truthy(job:find('# WARNING '..d.code..' '..d.message,1,true))
      assert.is_truthy(job:find('warnings.warn("'..d.message..'", RuntimeWarning)',1,true))
      assert.is_nil(job:find('from openpyxl',1,true))
      assert.is_nil(job:find('import export_file',1,true))
      assert.is_nil(job:find('out.xlsx',1,true))
      assert.is_nil(job:find('io.read(',1,true))
    end
  end)

  it('warns for each skipped export and continues with CSV and special math',function()
    local source=xlsx..[[

      data report; x=beta(2,3); run;
      proc export data=report outfile="out.csv" dbms=csv; run;
      proc export data=report outfile="other.xlsx" dbms=xlsx; run;
    ]]
    local r=compiler.transpile(source,{dialect='pyspark',spark_lazy_work=true,standalone=true})
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    assert.equals(3,#r.diagnostics)
    assert.equals('SEM-STANDALONE-MPMATH',r.diagnostics[2].code)
    assert.equals(2,select(2,r.sql.python:gsub('warnings%.warn%("Skipped PROC EXPORT','')))
    assert.is_truthy(r.sql.python:find('dbms="csv"',1,true))
    assert.is_nil(r.sql.python:find('dbms="xlsx"',1,true))
  end)

  it('keeps XLSX exports enabled in ordinary jobs',function()
    local r=compiler.transpile(xlsx,{dialect='pyspark',spark_profile='minio-delta',
      schema_provider={unavailable={{name='x',type='numeric'}}}})
    assert.is_true(r.ok)
    assert.same({},r.diagnostics)
    assert.is_truthy(r.sql.python:find('dbms="xlsx"',1,true))
  end)
end)

describe('Standalone special math',function()
  local function compile(source,mode,standalone)
    return compiler.transpile(source,{
      dialect='pyspark', spark_profile='minio-delta', spark_fidelity=mode, standalone=standalone,
      schema_provider={src={{name='x',type='numeric'}}},
    })
  end

  local source=[[
    data result; set src;
      a=airy(x); b=beta(x,2); c=dairy(x); d=digamma(x);
      e=lbeta(x,2); f=trigamma(x); g=airy(x+1);
      h=gamma(x);
    run;
  ]]
  local names={'AIRY','BETA','DAIRY','DIGAMMA','LBETA','TRIGAMMA'}

  for _,mode in ipairs{'strict','idiomatic'} do
    it('warns once per skipped function and emits typed nulls in '..mode..' mode',function()
      local r=compile(source,mode,true)
      assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
      assert.equals(#names,#r.diagnostics)
      local job=r.sql.python
      for i,name in ipairs(names) do
        local d=r.diagnostics[i]
        assert.equals('SEM-STANDALONE-MPMATH',d.code)
        assert.equals('warning',d.severity)
        assert.is_number(d.span.start_line)
        assert.matches(name..' requires mpmath',d.message,1,true)
        assert.matches('NULL',d.message,1,true)
        assert.is_truthy(job:find('# WARNING '..d.code..' '..d.message,1,true))
        assert.is_truthy(job:find('warnings.warn("'..d.message..'", RuntimeWarning)',1,true))
        assert.is_nil(job:find('SAS.'..name:lower()..'(',1,true))
        assert.is_nil(job:find('sasrt_'..name:lower(),1,true))
      end
      assert.is_nil(job:find('import mpmath',1,true))
      assert.is_nil(job:find('from ._mpmath',1,true))
      if mode=='strict' then
        assert.same({'gamma'},r.sql.runtime_functions)
        assert.is_truthy(job:find('CAST(NULL AS DOUBLE)',1,true))
      else
        assert.is_truthy(job:find('SAS.gamma(',1,true))
        assert.is_truthy(job:find('"a": F.lit(None).cast("double")',1,true))
      end
    end)

    it('preserves PROC SQL aggregate cardinality in '..mode..' mode',function()
      local r=compile('proc sql; select beta(2,sum(x)) as skipped from src; quit;',mode,true)
      assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
      assert.equals('SEM-STANDALONE-MPMATH',r.diagnostics[1].code)
      assert.is_nil(r.sql.runtime_functions)
      local sql=r.sql.statements[1].sql
      assert.matches('CAST(NULL AS DOUBLE)',sql,1,true)
      assert.matches('SUM(',sql,1,true)
    end)
  end

  it('retains ordinary scalar functions without standalone mode',function()
    local r=compile(source,'strict',false)
    assert.is_true(r.ok)
    assert.same({},r.diagnostics)
    assert.same({'airy','beta','dairy','digamma','gamma','lbeta','trigamma'},r.sql.runtime_functions)
  end)

  it('still checks arity and only warns on resolved calls',function()
    local r=compile('data result; set src; a=beta(x); run;','strict',true)
    assert.is_false(r.ok)
    assert.equals('FUNC-ARITY',r.diagnostics[1].code)
    local plain=compile("data result; set src; a='airy(x)'; run;",'strict',true)
    assert.is_true(plain.ok)
    assert.same({},plain.diagnostics)
  end)
end)
