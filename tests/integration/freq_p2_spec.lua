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
local function convert(program,mode)
  return compiler.transpile(program,{dialect='pyspark',standalone=true,fail_on_incomplete=true,
    spark_profile='minio-delta',spark_fidelity=mode or 'idiomatic',spark_code_style='clean',
    spark_native_inputs=mode~='strict',spark_lazy_work=mode~='strict',schema_provider={
      src={{name='grp',type='numeric'},{name='zone',type='character',length=4},
           {name='category',type='character',length=7},{name='tier',type='numeric'},
           {name='weight',type='numeric'}}}})
end
local function compile(program,mode)
  local r=convert(program,mode)
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  for _,name in ipairs{'sas_runtime','addPyFile','import mpmath','import openpyxl','NotImplementedError'} do
    assert.is_nil(r.sql.python:find(name,1,true))
  end
  return r.sql.python,r.sql.output_manifest.tables,r.diagnostics
end
local function names(t)
  local result={}
  for _,col in ipairs(t.columns) do result[#result+1]=col.name end
  return result
end

describe('Standalone PROC FREQ',function()
  it('writes the last request of each TABLES statement and returns earlier reports in order',function()
    local code,tables=compile([[
      proc freq data=src;
        tables tier zone*category / out=pairs;
        table grp / out=counts;
      run;
    ]])
    assert.same({'zone','category','COUNT','PERCENT'},names(tables[1]))
    assert.same({'grp','COUNT','PERCENT'},names(tables[2]))
    assert.equals(1,select(2,code:gsub('queries%.append%(','')))
    local hidden=compile('proc freq data=src noprint; tables zone grp / out=counts;run;')
    assert.is_nil(hidden:find('queries.append(',1,true))
    local only,reports=compile('proc freq data=src; tables zone*category;run;')
    assert.equals(0,#reports)
    assert.matches('queries.append(',only,1,true)
  end)

  it('plans a BY partition outside the table, row and column partitions',function()
    local code,tables=compile([[
      proc freq data=src;
        by descending grp;
        weight weight;
        tables zone*category*tier / out=weighted outpct;
      run;
    ]])
    assert.same({'grp','zone','category','tier','COUNT','PERCENT','PCT_TABL','PCT_ROW','PCT_COL'},names(tables[1]))
    assert.matches('F.sum(weight)',code,1,true)
    assert.matches('F.min(F.col("smallest_weight"))',code,1,true)
    assert.matches('Window.partitionBy(F.col("key_1"), F.col("key_2"), F.col("key_4"))',code,1,true)
    assert.matches('desc_nulls_last()',code,1,true)
  end)

  it('calculates cumulative percentages in ORDER=FREQ order for one-way requests',function()
    local code,tables=compile('proc freq data=src order=freq; tables zone / out=ct outcum;run;')
    assert.same({'zone','COUNT','PERCENT','CUM_FREQ','CUM_PCT'},names(tables[1]))
    assert.matches('margin1 DESC',code,1,true)
    assert.matches('ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW',code,1,true)
  end)

  it('keeps Pearson results separate from cell rows, including named OUTPUT on the last table',function()
    for _,mode in ipairs{'idiomatic','strict'} do
      local code,tables,diagnostics=compile([[
        proc freq data=src;
          tables grp*zone*category / out=ct outexpect chisq;
          output out=test pchi;
        run;
      ]],mode)
      assert.same({'grp','zone','category','COUNT','PERCENT','EXPECTED'},names(tables[1]))
      assert.same({'grp','N','NMISS','_PCHI_','DF_PCHI','P_PCHI'},names(tables[2]))
      assert.matches('regularizedGammaQ',code,1,true)
      -- PERCENT covers all cells, even when the Pearson test has strata.
      assert.matches('SUM(eligible) OVER ()',code,1,true)
      assert.equals(1,#diagnostics)
      assert.equals('SAS-WINDOW-001',diagnostics[1].code)
    end
    local code,_,messages=compile('proc freq data=src; tables zone*category / out=counts chisq;run;')
    assert.matches('queries.append(',code,1,true)
    local codes={}
    for _,issue in ipairs(messages) do codes[#codes+1]=issue.code end
    table.sort(codes)
    assert.same({'SAS-FREQ-CHISQ','SAS-WINDOW-001'},codes)
  end)

  it('projects TABLES and OUTPUT columns after computing all statistics',function()
    local _,tables=compile([[
      proc freq data=src;
        tables grp*zone*category / out=counts(drop=percent rename=(count=visits)) chisq;
        output out=prob(keep=grp p_pchi rename=(p_pchi=p)) pchi;
      run;
    ]])
    assert.same({'grp','zone','category','visits'},names(tables[1]))
    assert.same({'grp','p'},names(tables[2]))
  end)

  it('diagnoses unsupported options, duplicate output names and invalid variables',function()
    for _,body in ipairs{
      'weight zone; tables tier / out=ct;',
      'weight weight tier; tables zone / out=ct;',
      'weight weight / zeros; tables tier / out=ct;',
      'by grp notsorted; tables tier / out=ct;',
      'by grp; tables grp*tier / out=ct;',
      'tables zone*zone*tier / out=ct;',
      'tables zone* / out=ct;',
      'tables unknown zone / out=ct;',
      'tables zone / out=ct; tables tier / out=ct;',
      'tables zone / out=ct(keep=unknown);',
      'tables zone / out=ct(rename=(count=percent));',
      'tables zone / exact out=ct;',
      'tables zone / sparse out=ct;',
      'tables zone / out=ct; output out=stats pchi;',
      'tables zone / out=ct chisq; output out=stats chisq;',
      'tables zone / out=ct chisq; output out=ct pchi;',
      'tables zone / noprint;',
    } do
      local result=convert('proc freq data=src; '..body..' run;')
      assert.is_false(result.ok,body)
    end
  end)
end)
