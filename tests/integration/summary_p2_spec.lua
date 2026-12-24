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
local schema={src={{name='region',type='character',length=4},{name='area',type='numeric'},
  {name='x',type='numeric'},{name='y',type='numeric'},{name='wt',type='numeric'},{name='reps',type='numeric'}}}
local function compile(source,mode)
  mode=mode or 'idiomatic'
  return compiler.transpile(source,{dialect='pyspark',spark_fidelity=mode,spark_profile='minio-delta',
    spark_lazy_work=mode=='idiomatic',standalone=true,fail_on_incomplete=true,missing_policy='collapse',
    schema_provider=schema,strict=false})
end
local function code(source,mode)
  local result=compile(source,mode)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  local py=result.sql.python
  for _,token in ipairs{'sas_runtime','addPyFile','import openpyxl','import mpmath','NotImplementedError'} do
    assert.is_nil(py:find(token,1,true))
  end
  return py
end

describe('Standalone PROC MEANS / SUMMARY',function()
  it('weights separate analysis variables, respects FREQ and leaves percentile helpers out of simple jobs',function()
    local py=code([[
      proc means data=src noprint exclnpwgt; class region; var x y; weight wt; freq reps;
        output out=want n=nx ny mean=mx my sumwgt=sx sy;
      run;
    ]])
    for _,token in ipairs{'rows.cube(', 'F.floor(', 'weight > 0', 'repetitions >= 1','mass = F.greatest(',
        'F.try_divide(', 'alias("mx")','alias("sy")'} do assert.matches(token,py,1,true) end
    assert.is_nil(py:find('summary_percentile',1,true))
    assert.is_nil(py:find('summary_variance',1,true))
  end)

  it('uses exact quantile definitions and includes only selected helpers',function()
    local sas=[[
      proc means data=src qmethod=os qntldef=5;
        var x; output out=stats q1=lo q3=hi p10=tenth p90=ninetieth p95=tail qrange=spread;
      run;
    ]]
    local py=code(sas)
    assert.matches('SAS.summary_percentile(',py,1,true)
    assert.matches('def _summary_pairs(',py,1,true)
    assert.is_nil(py:find('summary_variance',1,true))
    assert.is_nil(py:find('percentile_approx',1,true))
    local strict=code(sas,'strict')
    assert.matches('COLLECT_LIST(',strict,1,true)
    assert.matches('SORT_ARRAY(',strict,1,true)
  end)

  it('uses the requested weighted variance divisor with a guarded denominator',function()
    for _,divisor in ipairs{'DF','N','WDF','WEIGHT','WGT'} do
      local py=code('proc summary data=src vardef='..divisor..'; weight wt; var x; output out=want var=v std=sd; run;')
      assert.matches('SAS.summary_variance(',py,1,true)
      assert.matches('divisor > 0',py,1,true)
      assert.is_nil(py:find('summary_percentile',1,true))
    end
  end)

  it('maps output options and AUTONAME through to downstream steps',function()
    local py=code([[
      proc summary data=src; var x y;
        output out=want(keep=x_Mean y_P90 rename=(x_Mean=average)) mean= p90= / autoname;
      run;
      data checked; set want; spread=y_P90-average; run;
    ]])
    assert.matches('alias("average")',py,1,true)
    assert.matches('alias("y_P90")',py,1,true)
    assert.is_nil(py:find('alias("_TYPE_")',1,true))
  end)

  it('scopes each statistic to its own analysis list and disambiguates generated names',function()
    local py=code([[
      proc means data=src; var x y;
        output out=want mean(y)=avg_y mean(x)=avg_x p90(x y)= p90(y)= / autoname;
      run;
    ]])
    for _,name in ipairs{'avg_y','avg_x','x_P90','y_P90','y_P902'} do
      assert.matches('alias("'..name..'")',py,1,true)
    end
    for _,stat in ipairs{'mean(z)=bad','mean()=bad','mean(x-y)=bad'} do
      local bad=compile('proc means data=src;var x y;output out=want '..stat..';run;')
      assert.is_false(bad.ok,stat)
      assert.equals('SEM-PROC-COLUMN',bad.diagnostics[1].code)
    end
  end)

  it('materializes only requested CLASS combinations for WAYS and TYPES',function()
    local function job(statement)
      return code('proc summary data=src nway; class region area x; '..statement..
        '; var y; output out=want sum=total; run;')
    end
    assert.matches('F.array(F.lit(3), F.lit(5), F.lit(6))',job('ways 2'),1,true)
    local py=job('types () area x*region region*x')
    assert.matches('F.array(F.lit(0), F.lit(2), F.lit(5))',py,1,true)
    assert.is_nil(py:find('rows.cube(',1,true))
  end)

  it('emits a report as a query and excludes control variables from an implicit VAR list',function()
    local py=code('proc means data=src mean p95; class area; weight wt; freq reps; run;')
    assert.matches('queries.append(',py,1,true)
    for _,token in ipairs{'x_Mean','y_P95'} do assert.matches(token,py,1,true) end
    for _,token in ipairs{'area_Mean','wt_Mean','reps_P95'} do assert.is_nil(py:find(token,1,true)) end
  end)

  it('diagnoses unsupported options and invalid controls before creating a partial job',function()
    for _,sas in ipairs{
      'proc means data=src qntldef=1; var x; output out=want p5=z; run;',
      'proc means data=src qmethod=p2; var x; output out=want p90=z; run;',
      'proc means data=src vardef=bad; var x; output out=want var=z; run;',
      'proc means data=src; weight region; var x; output out=want mean=m; run;',
      'proc means data=src; freq wt reps; var x; output out=want mean=m; run;',
      'proc means data=src; class area; ways 2; var x; output out=want mean=m; run;',
      'proc means data=src; class area; types region; var x; output out=want mean=m; run;',
      'proc means data=src; class area; types area*; var x; output out=want mean=m; run;',
      'proc means data=src; class area; types area; ways 0; var x; output out=want mean=m; run;',
      'proc means data=src; var x y; output out=want mean=m; run;',
      'proc means data=src noprint; var x; run;',
      'proc summary data=src; var x; run;',
    } do
      local result=compile(sas)
      assert.is_false(result.ok,sas)
      assert.equals('SEM-MEANS',result.diagnostics[1].code,sas)
    end
  end)
end)
