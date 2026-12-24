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
local schema={
  obs={{name='dept',type='character',length=5},{name='id',type='numeric'},
    {name='x',type='numeric'},{name='y',type='numeric'},{name='flag',type='numeric'}},
  weights={{name='_TYPE_',type='character',length=8},{name='_NAME_',type='character',length=8},
    {name='x',type='numeric'},{name='y',type='numeric'}},
  stale={{name='x',type='numeric'}}
}
local function compile(sas,mode,domains)
  return compiler.transpile(sas,{dialect='pyspark',standalone=true,fail_on_incomplete=true,
    spark_profile='minio-delta',spark_fidelity=mode or 'idiomatic',spark_code_style='clean',
    spark_native_inputs=mode~='strict',spark_lazy_work=mode~='strict',schema_provider=schema,
    transpose_domains=domains})
end
local function accepted(sas,mode,domains)
  local result=compile(sas,mode,domains)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  local py=result.sql.python
  for _,token in ipairs{'sas_runtime','addPyFile','mpmath','openpyxl','numpy','scipy','NotImplementedError'} do
    assert.is_nil(py:find(token,1,true),token)
  end
  return py,result.semantic.output_schema
end

describe('Analytical model procedures',function()
  for _,mode in ipairs{'strict','idiomatic'} do
    it('inlines only requested model dependencies in '..mode,function()
      local py=accepted('proc reg data=obs; model y=x; run; quit;',mode)
      for _,fn in ipairs{'model_linear','solve','_moments','_t_probability'} do
        assert.matches('def '..fn..'(',py,1,true)
      end
      for _,fn in ipairs{'model_logistic','model_score','model_mixed','model_survival','model_cox',
          'model_ward','model_princomp','stats_ttest','_softmax_fit','report_print','forecast_esm'} do
        assert.is_nil(py:find(fn,1,true),fn)
      end
    end)
    it('resolves generated estimates and their downstream use in '..mode,function()
      local py,out=accepted([[
        proc reg data=obs noprint outest=fit; model y=x; run;
        proc score data=obs type=parms score=fit out=scored predict; var x; run;
        proc reg data=obs noprint; model y=x / noint; output out=results p=fitted r=e; run;
        data check_pred; set scored; resid=y-MODEL1; run;
      ]],mode)
      assert.matches('def model_score(',py,1,true)
      assert.equals('Intercept',out['work.fit'][5].name)
      assert.equals('MODEL1',out['work.scored'][6].name)
      assert.equals('resid',out['work.check_pred'][7].name)
      assert.equals('e',out['work.results'][7].name)
    end)
    it('uses the correct numerical models in '..mode,function()
      local py,out=accepted([[
        proc glm data=obs; class dept; model y=x dept / solution; run;
        proc genmod data=obs; model y=x / dist=normal; run;
        proc mixed data=obs; class id; model y=x; random intercept / subject=id; run;
        proc logistic data=obs; model flag(event='1')=x; output out=pred p=prob; run;
        proc logistic data=obs; model dept=x / link=glogit; run;
        proc lifetest data=obs outsurv=life; time y*flag(0); strata dept; run;
        proc phreg data=obs; model y*flag(0)=x; run;
        proc princomp data=obs n=1 cov out=pc; var x y; run;
        proc cluster data=obs method=ward; var x y; id id; run;
      ]],mode)
      for _,fn in ipairs{'model_linear','model_mixed','model_logistic','model_survival','model_cox',
          'model_ward','model_princomp','_softmax_fit','_breslow'} do
        assert.matches('def '..fn..'(',py,1,true)
      end
      assert.equals('dept',out['work.life'][1].name)
      assert.equals('SURVIVAL',out['work.life'][3].name)
      assert.equals('prob',out['work.pred'][6].name)
      assert.equals('Prin1',out['work.pc'][6].name)
    end)
  end

  it('supports declared external SCORE labels and requires no fitting helpers',function()
    local py,out=accepted('proc score data=obs score=weights out=result; var x y; run;',
      'idiomatic',{weights={_name_={{value='F1',column_name='Risk'}}}})
    assert.equals('Risk',out['work.result'][6].name)
    assert.matches('def model_score(',py,1,true)
    assert.is_nil(py:find('def solve(',1,true))
  end)

  it('rejects unsupported models, malformed options and ambiguous outputs',function()
    for _,sas in ipairs{
      'proc glm data=obs; class dept; model y=x*dept; run;',
      'proc genmod data=obs; model y=x / dist=poisson; run;',
      'proc reg data=obs; model y=x; output out=r p=x; run;',
      'proc reg data=obs; model y=x; output out=r r=a p=A; run;',
      'proc reg data=obs; model y=dept; run;',
      'proc mixed data=obs; model y=x; random x / subject=id; run;',
      'proc logistic data=obs; model dept=x / link=probit; run;',
      'proc logistic data=obs; model dept=x / link=glogit; output out=b p=p1; run;',
      'proc phreg data=obs; model y*flag(0)=x / ties=efron; run;',
      'proc lifetest data=obs; time y*flag(); run;',
      'proc princomp data=obs n=3; var x y; run;',
      'proc cluster data=obs method=average; var x; run;',
      'proc score data=obs score=weights out=a; var x; run;',
      'proc standard mean=data=obs 0 out=std; var x; run;',
      'proc standard data=obs mean=out=std 0; var x; run;',
      'proc corr data=obs; *unterminated',
      'proc corr data=obs; !'
    } do
      local result=compile(sas)
      assert.is_false(result.ok,sas)
      assert.is_nil(result.sql,sas)
    end
  end)

  it('blocks stale targets when a previous model fails',function()
    for _,producer in ipairs{
      'proc reg data=obs outest=stale; model y=unknown; run;',
      'proc reg data=obs; model y=unknown; output out=work.stale p=p; run;',
      'proc corr data=obs outp=stale; var unknown; run;',
      'proc lifetest data=obs outsurv=stale; time unknown; run;'
    } do
      local result=compile(producer..' data check; set stale; z=x; run;')
      local blocked=false
      for _,d in ipairs(result.diagnostics) do if d.code=='SEM-BLOCKED' then blocked=true end end
      assert.is_true(blocked,producer)
    end
  end)
end)
