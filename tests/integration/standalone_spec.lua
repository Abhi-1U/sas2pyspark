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

  it('includes only the selected SQL function and its dependencies',function()
    local job=generate('minio-delta','strict',true)
    for _,name in ipairs{'fact','scalar','register_sql','write','_resolve'} do
      assert.is_truthy(job:find('def '..name..'(',1,true),name)
    end
    for _,name in ipairs{'gamma','mort','prxmatch','strict_errors','read','libname','protect_replacements'} do
      assert.is_nil(job:find('def '..name..'(',1,true),name)
    end
    assert.is_nil(job:find('warnings.warn(',1,true))
    assert.equals(job,generate('minio-delta','strict',true))
  end)

  it('resolves generated character kernels and ignores helper names in literals',function()
    local r=compiler.transpile([[
      data result; x=anydigit('a1'); y=kupcase('a'); z='SAS.mort(1,2,3)'; run;
    ]],{dialect='pyspark',spark_profile='generic',standalone=true})
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    local job=r.sql.python
    for _,snippet in ipairs{'anydigit = _class_function(', 'def _bytes(', 'def _position_range(',
        'def upcase(', 'def kupcase(', 'SAS.mort(1,2,3)'} do
      assert.is_truthy(job:find(snippet,1,true),snippet)
    end
    for _,snippet in ipairs{'anyalpha =', 'def lowcase(', 'def mort(', 'globals()'} do
      assert.is_nil(job:find(snippet,1,true),snippet)
    end
  end)

  it('adds no helper block to a native Spark job',function()
    local r=compiler.transpile('data result; x=5; run;',{
      dialect='pyspark',spark_profile='generic',standalone=true,
    })
    assert.is_true(r.ok)
    assert.is_nil(r.sql.python:find('_sas_helpers',1,true))
    assert.is_nil(r.sql.python:find('sas_runtime',1,true))
  end)

  it('keeps ordinary CATX expressions independent of checksum and CATQ kernels',function()
    local function job(expr)
      local r=compiler.transpile('data result; set src; '..expr..' run;',{
        dialect='pyspark',spark_fidelity='idiomatic',spark_lazy_work=true,standalone=true,
        schema_provider={src={{name='s',type='character',length=10},{name='x',type='numeric'}}},
      })
      assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
      return r.sql.python
    end
    local plain=job([[a=catx('-',s,x); b=catx('|',s,'text');]])
    for _,fragment in ipairs{'SAS.catx(', 'character_only=True', 'def _cat_field(', 'def _catx_columns('} do
      assert.matches(fragment,plain,1,true)
    end
    for _,unused in ipairs{'_checksum_message', 'catx_missing', 'cat_typed', 'def catq(', 'def _needs_quotes('} do
      assert.is_nil(plain:find(unused,1,true),unused)
    end
    local quoted=job([[a=catq('CS',s,x);]])
    assert.matches('def catq(',quoted,1,true)
    assert.matches('def cat_typed(',quoted,1,true)
    assert.is_nil(quoted:find('_checksum_message',1,true))
  end)

  it('keeps CATX missing markers when any call needs the full signature',function()
    local inline=require('sas2pyspark.transpilers.standalone').inline
    local prefix='from sas_runtime import functions as S\na = S.catx("|", x)\n'
    for _,expr in ipairs{
      'b = S.catx("-", y, missing="?")',
      'b = S.catx("-", y, **options)',
      'helper = S.catx\nb = helper("-", y, missing="?")',
    } do
      local job=assert(inline(prefix..expr))
      assert.matches('def _checksum_message(',job,1,true)
      assert.matches('def catx_missing(',job,1,true)
      assert.is_nil(job:find('def cat_typed(',1,true))
    end
    local plain=assert(inline(prefix..[[label = 'S.catx("-", y, missing="?")']]))
    assert.is_nil(plain:find('_checksum_message',1,true))
  end)

  it('retains the date normalizer defined by the generated job',function()
    local r=compiler.transpile('data result; set src; part=day(d); run;',{
      dialect='pyspark',spark_fidelity='idiomatic',spark_lazy_work=true,standalone=true,
      schema_provider={src={{name='d',type='numeric',format='DATE9.'}}},
    })
    assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
    local job=r.sql.python
    assert.is_truthy(job:find('def _sas_date_inputs(',1,true))
    assert.is_truthy(job:find('_sas_date_inputs(df_src, "d")',1,true))
    assert.is_nil(job:find('sas_runtime',1,true))
  end)

  for _,profile in ipairs{'generic','minio-hive','minio-delta'} do
    it('copies definitions only in standalone mode for '..profile,function()
      for _,mode in ipairs{'strict','idiomatic'} do
        local job=generate(profile,mode,true)
        for _,snippet in ipairs{'sas_runtime','_sasrt_','addPyFile','zipfile','importlib',
            'TemporaryDirectory','sys.path','exec(','openpyxl','mpmath'} do
          assert.is_nil(job:find(snippet,1,true),snippet)
        end
        assert.is_truthy(job:find('def fact(',1,true))
        assert.is_truthy(job:find('def column(',1,true))
        if mode=='idiomatic' then
          assert.is_truthy(job:find('SAS.fact(',1,true))
          assert.is_nil(job:find('def register_sql(',1,true))
        else
          assert.is_truthy(job:find('SAS.register_sql(',1,true))
        end
        local default=generate(profile,mode,nil)
        assert.is_truthy(default:find('from sas_runtime import functions as SAS',1,true))
        assert.is_nil(default:find('def fact(',1,true))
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
      assert.is_nil(job:find('def export_file(',1,true))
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
    assert.is_truthy(r.sql.python:find('def _csv(',1,true))
    assert.is_nil(r.sql.python:find('write_workbook',1,true))
    assert.is_nil(r.sql.python:find('def put(',1,true))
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
