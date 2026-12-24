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

local function compile(source,mode,native)
  local r=compiler.transpile(source,{
    dialect='pyspark',spark_fidelity=mode,spark_native_inputs=native,
    spark_lazy_work=mode=='idiomatic',spark_loop_strategy='fold',
    schema_provider={
      keys={{name='id',type='numeric',semantic_kind='reference_id'}},
      src={{name='seq',type='numeric'},{name='x',type='numeric'},{name='y',type='numeric'}}
    },
    observation_order={src={key='seq',stable=true,unique=true,source='metadata',sorted_by={'seq'}}}
  })
  assert.is_true(r.ok,r.diagnostics[1] and r.diagnostics[1].message)
  return r.sql.python,r.sql.output_manifest.tables[1].columns
end

describe('Spark ordered DATA step optimization guards',function()
  it('preserves the loop boundary test and does not expose an artificial index',function()
    for _,mode in ipairs{'strict','idiomatic'} do
      local code,columns=compile([[
        data goal;
          set src;
          years=0;
          do while(years < x and years < 5);
            years=years+1;
          end;
          do until(y <= 0);
            y=y-1;
            if y=1 then continue;
            x=x+1;
          end;
        run;
      ]],mode,false)
      assert.equals(4,#columns)
      if mode=='idiomatic' then
        assert.matches('SAS.do_conditional(',code,1,true)
        assert.matches('until=False',code,1,true)
        assert.matches('until=True',code,1,true)
      else
        assert.matches('SAS DO loop exceeded',code,1,true)
      end
    end
  end)

  it('reports CONTINUE outside an iterative DO, including inside a plain group',function()
    for _,body in ipairs{'continue;', 'if 1 then do; continue; end;'} do
      local r=compiler.transpile('data t; x=1; '..body..' run;',{dialect='pyspark'})
      assert.is_false(r.ok)
      assert.equals('SEM-CONTINUE',r.diagnostics[1].code)
    end
  end)

  it('partitions conditional queues by execution and carries conditional sums and extrema',function()
    local code=compile([[
      data totals;
        set src;
        by x notsorted;
        retain balance peak;
        if first.x then do; balance=0; peak=.; n=0; end;
        if y < 0 then prev=lag(y);
        if not missing(y) then do;
          balance+y;
          n+1;
          peak=max(peak,y);
        end;
      run;
    ]],'idiomatic',true)
    assert.matches('F.lag(',code,1,true)
    assert.matches('Window.partitionBy(',code,1,true)
    assert.matches('extreme="max"',code,1,true)
    assert.matches('missing_as_zero=True',code,1,true)
  end)

  it('retains contiguous runs for BY NOTSORTED but still reduces sorted runs',function()
    local function summary(name,by)
      return compile('data runs(keep='..name..' total);set src;by '..by..'; if first.'..name..
        ' then total=0;total+y;if last.'..name..' then output;run;', 'idiomatic',true)
    end
    for _,by in ipairs{'x notsorted','notsorted x'} do
      local code=summary('x',by)
      assert.is_nil(code:find('.groupBy(',1,true))
      assert.matches('SAS.with_running_state(',code,1,true)
      assert.matches('F.lag(',code,1,true)
      assert.matches('F.lead(',code,1,true)
    end
    local sorted=summary('seq','seq')
    assert.matches('.groupBy(',sorted,1,true)
  end)

  it('keeps BIGINT snapshots and exit values in a typed fold',function()
    for _,native in ipairs{true,false} do
      for _,stmt in ipairs{'output;',''} do
        local code,columns=compile('data copy;set keys;do i=1 to 2;n=id;'..stmt..'end;run;',
          'idiomatic',native)
        assert.equals('BIGINT',columns[3].spark_type)
        assert.matches('SAS.do_fold(',code,1,true)
        assert.matches('F.lit(None).cast("bigint")',code,1,true)
        assert.matches('(F.col("`id`")).cast("bigint")',code,1,true)
        if stmt~='' then assert.matches('field_2:bigint',code,1,true) end
      end
    end
  end)

  it('keeps BIGINT reference fields in Spark SQL array types and lambda casts',function()
    local code=compile('data copy;set keys;do i=1 to 2;n=id;output;end;run;', 'strict',false)
    assert.matches('f2:BIGINT',code,1,true)
    assert.matches('CAST(NULL AS BIGINT)',code,1,true)
    assert.matches('ARRAY(CAST(`__sas_v_1` AS BIGINT))',code,1,true)
  end)

  it('keeps missing branches integral on both sides of an ID assignment',function()
    local code,columns=compile([[
      data copy; set keys;
        do i=1 to 2;
          if i=1 then a=id; else a=.;
          if i=1 then b=.; else b=id;
          output;
        end;
      run;
    ]], 'idiomatic',true)
    assert.equals('BIGINT',columns[3].spark_type)
    assert.equals('BIGINT',columns[4].spark_type)
    assert.matches('.otherwise(F.lit(None).cast("bigint"))',code,1,true)
    assert.matches('F.lit(None).cast("bigint")).otherwise(',code,1,true)
  end)
end)
