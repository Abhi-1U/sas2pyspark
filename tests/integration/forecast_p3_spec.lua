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
local schema={src={{name='grp',type='character',length=5},{name='txn_date',type='numeric'},
  {name='amount',type='numeric'},{name='count',type='numeric'}}}

local function compile(sas,mode,order,package)
  return compiler.transpile(sas,{dialect='pyspark',spark_profile='minio-delta',spark_fidelity=mode or 'idiomatic',
    spark_lazy_work=mode~='strict',spark_native_inputs=mode~='strict',standalone=not package,
    fail_on_incomplete=true,schema_provider=schema,missing_policy='collapse',observation_order=order})
end

local function generated(sas,mode,order)
  local result=compile(sas,mode,order)
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  local py=result.sql.python
  for _,token in ipairs{'sas_runtime','addPyFile','openpyxl','mpmath','NotImplementedError','import numpy','import scipy'} do
    assert.is_nil(py:find(token,1,true))
  end
  return py,result.semantic.output_schema,result.diagnostics
end

describe('Time-series procedures in standalone PySpark',function()
  for _,mode in ipairs{'strict','idiomatic'} do
    it('builds calendar intervals with typed outputs and no model dependencies in '..mode,function()
      local py,tables=generated([[
        proc timeseries data=src out=totals(rename=(amount=total));
          by grp;
          id txn_date interval=month accumulate=total align=end setmissing=-1;
          var amount count;
        run;
        data checked; set totals; adjusted=total+count; run;
      ]],mode)
      assert.matches('def forecast_timeseries(',py,1,true)
      assert.matches('def _calendar(',py,1,true)
      assert.matches('"MONTH"',py,1,true)
      assert.is_nil(py:find('def _smooth(',1,true))
      assert.is_nil(py:find('def _model_rows(',1,true))
      assert.equals('total',tables['work.totals'][3].name)
      assert.equals('adjusted',tables['work.checked'][5].name)
    end)

    it('combines sequential moving transforms with the original columns in '..mode,function()
      local py,tables=generated([[
        proc expand data=src method=none out=rolled;
          by grp; id txn_date;
          convert amount=avg3 / transformout=(movave 3 trimleft 2);
          convert amount=chg / transformout=(dif);
          convert count / transformout=(lag 1 movsum 4);
        run;
      ]],mode)
      assert.matches('def forecast_expand(',py,1,true)
      assert.matches('[["MOVAVE", 3], ["TRIMLEFT", 2]]',py,1,true)
      assert.equals('avg3',tables['work.rolled'][3].name)
      assert.equals('amount',tables['work.rolled'][6].name)
      assert.is_nil(py:find('def _calendar(',1,true))
      assert.is_nil(py:find('def _spline_fill(',1,true))
    end)

    it('includes cubic interpolation before transforms by default and for METHOD=SPLINE in '..mode,function()
      for _,option in ipairs{'','method=spline'} do
        local py=generated('proc expand data=src out=want '..option..'; id txn_date; '..
          'convert amount=avg3 / transformout=(movave 3); run;',mode)
        assert.matches('def _spline_fill(',py,1,true)
        assert.matches('def _spline_curvature(',py,1,true)
        assert.is_nil(py:find('def _ar_fit(',1,true))
      end
    end)

    it('preserves lag positions across missing values for IDENTIFY without fitting in '..mode,function()
      local py=generated('proc arima data=src; identify var=amount(1) nlag=4; run;',mode,
        {src={key='txn_date',stable=true,unique=true,source='metadata'}})
      assert.matches('_difference(rows, diff, allow_missing=True)',py,1,true)
      assert.matches('z[i - lag] is not None',py,1,true)
      assert.is_nil(py:find('def _ar_fit(',1,true))
    end)

    it('adds only the smoothing implementation for ESM in '..mode,function()
      local py,tables,ds=generated([[
        proc esm data=src out=pred lead=6;
          id txn_date interval=month;
          forecast amount count / model=linear;
        run;
      ]],mode)
      assert.equals('SAS-ESM-FIT',ds[1].code)
      assert.matches('def _smooth(',py,1,true)
      assert.is_nil(py:find('def _ar_fit(',1,true))
      assert.equals(3,#tables['work.pred'])
    end)

    it('emits a standalone IDENTIFY report and a distinct forecast dataset in '..mode,function()
      local py,tables,ds=generated([[
        proc arima data=src; identify var=amount nlag=4; run;
        proc arima data=src;
          identify var=amount(1);
          estimate p=0 q=0 noint method=cls;
          forecast id=txn_date interval=month lead=3 out=work.projection;
        run;
      ]],mode,{src={key='txn_date',stable=true,unique=true,source='metadata'}})
      assert.matches('queries.append(',py,1,true)
      assert.matches('def _autoreport(',py,1,true)
      assert.matches('def _ar_lags(',py,1,true)
      assert.equals('SAS-ARIMA-CLS',ds[1].code)
      assert.equals('FORECAST',tables['work.projection'][3].name)
      assert.equals('RESIDUAL',tables['work.projection'][7].name)
    end)
  end

  it('requires an order in strict mode and warns on inferred order in idiomatic mode',function()
    for _,sas in ipairs{
      'proc expand data=src out=want; convert amount=avg3 / transformout=(movave 3); run;',
      'proc arima data=src; identify var=amount; run;',
    } do
      assert.is_false(compile(sas,'strict').ok)
      local _,_,ds=generated(sas)
      assert.equals('SAS-ORDER-003',ds[1].code)
    end
  end)

  it('keeps package imports in regular mode and helpers out of unrelated jobs',function()
    local result=compile('proc esm data=src out=want; id txn_date interval=month; forecast amount; run;',nil,nil,true)
    assert.is_true(result.ok)
    assert.matches('from sas_runtime.forecast import forecast_esm',result.sql.python,1,true)
    local py=generated('data want; set src; x=amount+1; run;')
    assert.is_nil(py:find('def forecast_',1,true))
    assert.is_nil(py:find('def _calendar(',1,true))
  end)

  it('diagnoses invalid options before producing a partial model',function()
    for _,sas in ipairs{
      'proc timeseries data=src; id txn_date interval=month2; var amount; run;',
      'proc timeseries data=src; id txn_date interval=day; var grp; run;',
      'proc timeseries data=src; id txn_date interval=week; var amount / accumulate=bogus; run;',
      'proc expand data=src from=day to=year; convert amount; run;',
      'proc expand data=src method=step; convert amount; run;',
      'proc expand data=src; convert amount / transformout=(movave 0); run;',
      'proc expand data=src; convert amount / transformout=(unknown); run;',
      'proc esm data=src; id txn_date interval=qtr; forecast amount / model=winters; run;',
      'proc esm data=src lead=-1; id txn_date interval=year; forecast amount; run;',
      'proc arima data=src; identify var=amount(2); run;',
      'proc arima data=src; identify var=amount; estimate q=1; forecast out=want; run;',
      'proc arima data=src; identify var=amount; forecast out=want; run;',
      'proc arima data=src; estimate p=1; identify var=amount; forecast out=want; run;',
    } do
      local result=compile(sas)
      assert.is_false(result.ok,sas)
      assert.equals('SEM-'..sas:match('proc (%w+)'):upper(),result.diagnostics[1].code,sas)
    end
  end)
end)
