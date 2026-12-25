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

local function generate(body,mode)
  local result=compiler.transpile('data result; set src; '..body..' run;',{
    dialect='pyspark',spark_lazy_work=true,spark_temporal_mode=mode or 'native',
    schema_provider={src={{name='seq',type='numeric'},{name='grp',type='numeric'},
      {name='d',type='numeric',format='date9.'},{name='ts',type='numeric',format='datetime20.'},
      {name='inc',type='numeric'}}},
    observation_order={src={key='seq',stable=true,unique=true,source='metadata',sorted_by={'grp'}}}
  })
  assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
  return result.sql.python
end

describe('Calendar prefixes for retained BY-group cursors',function()
  it('uses the first observation including missing values, with the SAS sum fallback only for + statements',function()
    local body=[[
      by grp;
      retain day_cursor;
      format day_cursor date9. time_cursor datetime20.;
      if first.grp then do; day_cursor=d; time_cursor=ts; end;
      day_cursor=day_cursor+inc;
      time_cursor+inc;
    ]]
    local code=generate(body)
    assert.matches('F.first(F.col("`d`"), ignorenulls=False).over(by_grp_to_date)',code,1,true)
    assert.matches('F.first(F.coalesce(F.col("`ts`"), F.lit("1960-01-01").cast("timestamp"))',code,1,true)
    assert.equals(2,select(2,code:gsub('partition_by=%[F%.col%("`grp`"%)%]','')))
    for _,marker in ipairs{'reset_segment','Window.orderBy','if_condition'} do
      assert.is_nil(code:find(marker,1,true),marker)
    end
    assert.matches('reset_segment',generate(body,'sas'),1,true)
  end)

  it('keeps reset segments for disjoint groups, nontrivial seeds and conditional resets',function()
    for _,setup in ipairs{
      'by grp notsorted; retain c; if first.grp then c=d;',
      'by grp; retain c; if first.grp then c=d+1;',
      'by grp; retain c; if first.grp and inc>0 then c=d;',
    } do
      local code=generate(setup..' format c date9.; c=c+inc;')
      assert.matches('reset_segment',code,1,true)
    end
  end)

  it('partitions only the masked DIF of a date or timestamp',function()
    local code=generate([[
      by grp;
      days=dif(d); if first.grp then days=.;
      seconds=dif(ts); if first.grp then seconds=.;
      global_seconds=dif(ts);
    ]])
    assert.matches('F.lag(F.col("`d`"), 1, None).over(by_grp)',code,1,true)
    assert.matches('F.lag(F.col("`ts`"), 1, None).over(by_grp)',code,1,true)
    assert.matches('F.lag(F.col("`ts`"), 1, None).over(Window.orderBy(',code,1,true)
  end)
end)
