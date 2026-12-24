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
local schema={obs={{name='dept',type='character',length=5},{name='id',type='numeric'},
  {name='x',type='numeric'},{name='y',type='numeric'},{name='wt',type='numeric'}}}
local function compile(sas,mode,inline)
  return compiler.transpile(sas,{dialect='pyspark',standalone=inline~=false,fail_on_incomplete=true,
    spark_profile='minio-delta',spark_fidelity=mode or 'idiomatic',spark_code_style='clean',
    spark_native_inputs=mode~='strict',spark_lazy_work=mode~='strict',schema_provider=schema})
end
local function accepted(sas,mode)
  local result=compile(sas,mode)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  local py=result.sql.python
  for _,token in ipairs{'sas_runtime','addPyFile','mpmath','openpyxl','numpy','scipy','NotImplementedError'} do
    assert.is_nil(py:find(token,1,true))
  end
  return py,result.semantic.output_schema,result.diagnostics
end
describe('Statistical procedures in standalone PySpark',function()
  for _,mode in ipairs{'strict','idiomatic'} do
    it('builds descriptive reports and typed datasets in '..mode,function()
      local py,tables=accepted([[
        proc univariate data=obs noprint; var x y;
          output out=summary n=nx ny std=sx sy p75=qx qy median=mx my; run;
        proc corr data=obs outp=corrmatrix noprint; var x y; run;
        proc corr data=obs nomiss; var x; with y; run;
        data checks; set summary; diff=mx-my; run;
      ]],mode)
      assert.matches('def stats_univariate(',py,1,true)
      assert.matches('def stats_corr(',py,1,true)
      assert.matches('queries.append(',py,1,true)
      assert.equals(8,#tables['work.summary'])
      assert.equals('mx',tables['work.summary'][7].name)
      assert.equals('diff',tables['work.checks'][9].name)
      assert.equals('_TYPE_',tables['work.corrmatrix'][1].name)
      assert.equals('x',tables['work.corrmatrix'][3].name)
      assert.is_nil(py:find('stats_anova',1,true))
    end)
    it('projects transformed columns and sampling metadata in '..mode,function()
      local py,tables,ds=accepted([[
        proc stdize data=obs(rename=(x=amount)) out=norm(keep=id amount rename=(amount=z)) method=std;
          by dept; var amount; run;
        proc univariate data=norm; var z; output out=check_norm mean=mean_z; run;
        proc standard data=obs out=scores mean=70 std=5 replace; var x; run;
        proc surveyselect data=obs method=srs out=chosen samprate=.25 seed=20 outall stats;
          strata dept;
        run;
      ]],mode)
      assert.equals(2,#tables['work.norm'])
      assert.equals('z',tables['work.norm'][2].name)
      assert.equals('mean_z',tables['work.check_norm'][1].name)
      assert.equals(5,#tables['work.scores'])
      assert.equals(8,#tables['work.chosen'])
      assert.equals('Selected',tables['work.chosen'][6].name)
      assert.equals('SAS-SAMPLE-RNG',ds[1].code)
      assert.matches('def stats_srs(',py,1,true)
      assert.matches('def stats_standardize(',py,1,true)
      assert.is_nil(py:find('_beta_cdf',1,true))
    end)
    it('selects statistical tests and their dependencies in '..mode,function()
      local py,_,ds=accepted([[
        proc surveymeans data=obs mean stderr clm; var x; weight wt; run;
        proc ttest data=obs h0=-1.25 alpha=.1; var x; run;
        proc npar1way data=obs wilcoxon correct=no; class dept; var x; run;
        proc anova data=obs; class dept; model x y = dept; run;
      ]],mode)
      for _,fn in ipairs{'stats_surveymeans','stats_ttest','stats_npar1way','stats_anova',
          '_chi_probability','_f_probability','_t_probability','_beta_fraction'} do
        assert.matches('def '..fn..'(',py,1,true)
      end
      assert.is_nil(py:find('stats_corr',1,true))
      assert.is_nil(py:find('stats_univariate',1,true))
      assert.equals('SAS-NPAR-ORDER',ds[1].code)
    end)
  end
  it('keeps unrelated jobs free of statistical routines',function()
    local py=accepted('data unchanged; set obs; total=x+y; run;')
    assert.is_nil(py:find('def stats_',1,true))
    assert.is_nil(py:find('def _t_probability(',1,true))
    local pkg=compile('proc corr data=obs; var x y; run;',nil,false)
    assert.is_true(pkg.ok)
    assert.matches('from sas_runtime.statistics import stats_corr',pkg.sql.python,1,true)
  end)
  it('rejects unsupported designs, invalid parameters and malformed specifications',function()
    for _,source in ipairs{
      'proc anova data=obs; class dept; model x = dept id; run;',
      'proc anova data=obs; model x=dept; run;',
      'proc npar1way data=obs median; class dept; var x; run;',
      'proc npar1way data=obs wilcoxon; class dept id; var x; run;',
      'proc ttest data=obs alpha=3; var x; run;',
      'proc ttest data=obs h0=0x12; var x; run;',
      'proc ttest data=obs; paired x*y; run;',
      'proc surveymeans data=obs; strata dept; var x; run;',
      'proc surveyselect data=obs out=a sampsize=0; run;',
      'proc surveyselect data=obs out=a samprate=.1 n=5; run;',
      'proc surveyselect data=obs out=a method=urs sampsize=2; run;',
      'proc surveyselect data=obs out=a sampsize=2 seed=999999999999; run;',
      'proc univariate data=obs noprint; var x; run;',
      'proc univariate data=obs out=u; var x; output out=u n=n; run;',
      'proc univariate data=obs; var x y; output out=z mean=mx; run;',
      'proc univariate data=obs pctldef=4; var x; run;',
      'proc corr data=obs spearman; var x y; run;',
      'proc corr data=obs; *unterminated',
      'proc corr data=obs; !',
      'proc corr data=obs(keep=x); with x; run;',
      'proc corr data=obs out=a outp=a; var x; run;',
      'proc corr data=obs outp=s; var x; with y; run;',
      'proc stdize data=obs out=obs; var x; run;',
      'proc stdize data=obs out=want method=unknown; var x; run;',
      'proc standard data=obs out=want std=-1; var x; run;',
      'proc standard mean=data=obs 0 out=want; var x; run;',
      'proc standard data=obs mean=out=want 0; var x; run;',
      'proc standard data=obs out=want; var dept; run;',
    } do
      local r=compile(source)
      assert.is_false(r.ok,source)
      assert.is_nil(r.sql,source)
    end
  end)
end)
