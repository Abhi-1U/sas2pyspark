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

local function compile(source,mode)
  return compiler.transpile(source,{
    dialect='pyspark',standalone=true,spark_fidelity=mode or 'idiomatic',
    spark_native_inputs=mode~='strict',spark_lazy_work=mode~='strict',
    spark_temporal_mode=mode=='strict' and 'sas' or 'native',
    fail_on_incomplete=true,spark_profile='minio-delta',
    schema_provider={claims={{name='seq',type='numeric'},{name='pol_id',type='numeric'},
      {name='claim_date',type='numeric',format='date9.'},{name='claim_amt',type='numeric'},
      {name='status',type='character',length=6}}},
    observation_order={claims={key='seq',stable=true,unique=true,source='metadata',sorted_by={'pol_id'}}}
  })
end

local function accepted(source,mode)
  local r=compile(source,mode)
  assert.is_true(r.ok,r.diagnostics[#r.diagnostics] and r.diagnostics[#r.diagnostics].message)
  assert.is_nil(r.sql.python:find('sas_runtime',1,true))
  return r.sql.python
end

describe('Guarded RETAIN replacements',function()
  for _,mode in ipairs{'idiomatic','strict'} do
    it('keeps independent conditional sums and date state out of a prefix fold in '..mode,function()
      local py=accepted([[
        data detail(keep=seq gap_days claim_seq run_total)
             summary(keep=pol_id n_missing first_date open_flag);
          set claims; by pol_id;
          retain open_flag first_date;
          format first_date date9.;
          gap_days=dif(claim_date);
          if first.pol_id then do;
            gap_days=.; claim_seq=0; run_total=0;
            n_missing=0; open_flag=0; first_date=claim_date;
          end;
          claim_seq+1;
          if missing(claim_amt) then n_missing+1;
          else run_total+claim_amt;
          if status='OPEN' then open_flag=1;
          output detail;
          if last.pol_id then output summary;
        run;
      ]],mode)
      assert.is_nil(py:find('SAS-RETAIN-FOLD',1,true))
      if mode=='idiomatic' then
        assert.matches('F.first(F.col("`claim_date`"), ignorenulls=False).over(by_pol_id_to_date)',py,1,true)
        assert.matches('F.count_if(F.col("`claim_amt`").isNull()).over(by_pol_id_to_date)',py,1,true)
        assert.matches('F.last(F.when(',py,1,true)
        assert.matches('F.when(SAS.text_eq(F.col("`status`"), "OPEN"), F.lit(1.0)).otherwise(F.lit(0.0))',py,1,true)
        assert.matches('ignorenulls=True).over(Window.partitionBy(F.col("`pol_id`"))',py,1,true)
      else
        assert.matches('LAST_VALUE(',py,1,true)
      end
    end)
  end

  it('keeps state global when FIRST alone does not guarantee a reset',function()
    local py=accepted([[
      data want; set claims; by pol_id;
        retain flag 0;
        if first.pol_id and claim_amt then flag=0;
        if status='OPEN' then flag=1;
      run;
    ]])
    assert.matches('ignorenulls=True).over(Window.orderBy(',py,1,true)
  end)

  it('preserves intermediate reads in the fold and hoists independent IF predicates',function()
    local py=accepted([[
      data want; set claims; by pol_id;
        retain flag 0;
        if first.pol_id then flag=0;
        before=flag;
        if missing(claim_amt) then invalid+1; else running+claim_amt;
        if status='OPEN' then flag=1;
      run;
    ]])
    assert.matches('SAS-RETAIN-FOLD',py,1,true)
  end)

  it('rejects windows whose IF predicate reads the intermediate state',function()
    local r=compile([[
      data want; set claims; by pol_id;
        retain flag 0;
        if first.pol_id then flag=0;
        if flag then closed+1; else running+claim_amt;
        if status='OPEN' then flag=1;
      run;
    ]])
    assert.is_false(r.ok)
    assert.equals('SEM-RETAIN-UPDATE',r.diagnostics[#r.diagnostics].code)
  end)
end)
