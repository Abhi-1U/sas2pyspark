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

local intervals=require('sas2pyspark.transpilers.native_intervals')
local compiler=require('sas2pyspark')

local function emit(fn,name,option)
  local args={{kind='literal',value=name},{kind='variable'},{kind='variable'},
    option and {kind='literal',value=option}}
  local kind=name:sub(1,2)=='dt' and 'datetime' or 'date'
  return intervals.emit(fn,args,{[2]='first',[3]='second'},kind)
end

describe('Extended native Spark intervals',function()
  it('resolves calendar widths and shift origins in their actual units',function()
    for name,descriptor in pairs{
      ['year.4']='month_periods(12, 3)', ['qtr2.3']='month_periods(6, 2)',
      ['semiyear']='month_periods(6, 0)', ['dtmonth2.2']='month_periods(2, 1)',
      ['week.2']='day_periods(7, -4)', ['weekv2.3']='day_periods(14, -2)',
      ['day3.2']='day_periods(3, 1)', ['semimonth2.2']='submonth_periods(2, 1, 2, 15)',
      ['tenday']='submonth_periods(1, 0, 3, 10)', ['yearv2.4']='iso_periods(2, 3)',
      ['weekday67w']='weekday_periods(1, 4, [0, 1, 2, 3, 4])',
      ['dthour8.7']='clock_periods(8, 6, 3600)', ['dtminute5.2']='clock_periods(5, 1, 60)',
    } do
      assert.matches(descriptor,emit('INTCK',name,'c'),1,true)
      assert.matches(descriptor,emit('INTNX',name,'e'),1,true)
    end
    assert.matches('retail_periods(3, 1, [0, 4, 9, 13',emit('INTNX','r454qtr.2','same'),1,true)
    assert.matches('clock=28800',emit('INTNX','dthour8.7','m'),1,true)
    assert.matches('timestamp=True',emit('INTCK','dtmonth','continuous'),1,true)
    assert.matches('"MIDDLE"',emit('INTNX','year','m'),1,true)
  end)

  local function job(source)
    local result=compiler.transpile(source,{
      dialect='pyspark',spark_temporal_mode='native',spark_lazy_work=true,standalone=true,
      schema_provider={src={{name='d',type='numeric',format='date9.'},
                            {name='stamp',type='numeric',format='datetime20.'},
                            {name='option',type='character',length=12}}},
    })
    assert.is_true(result.ok,result.diagnostics[1] and result.diagnostics[1].message)
    local code=result.sql.python
    for _,token in ipairs{'sas_runtime','addPyFile','SAS.intck(', 'SAS.intnx(', 'SAS.sas_days(',
                          'SAS.sas_seconds(', 'numeric=True', 'def _parse(', 'def intnx_dynamic('} do
      assert.is_nil(code:find(token,1,true),token)
    end
    return code
  end

  it('prunes unrelated calendars from a continuous month job',function()
    local code=job([[data x; set src; months=intck('month',d,'01mar2024'd,'c'); run;]])
    assert.matches('def month_periods(',code,1,true)
    assert.matches('SAS.native_intck(',code,1,true)
    for _,unused in ipairs{'def native_intnx(', 'def weekday_periods(', 'def retail_periods(',
                           'def iso_periods(', 'def submonth_periods(', 'def clock_periods('} do
      assert.is_nil(code:find(unused,1,true),unused)
    end
  end)

  it('emits column-based options for DATA and SQL with known interval families',function()
    local code=job([[
      data x; set src;
        due=intnx('month2',d,1,option);
        elapsed=intck('month',d,due,option);
      run;
      proc sql;
        create table y as select intnx('dtsemimonth',stamp,1,'middle') as shifted,
        intck('yearv',d,due,'continuous') as iso_count from x;
      quit;
    ]])
    assert.matches('SAS.native_intnx(',code,1,true)
    assert.matches('SAS.native_intck(',code,1,true)
    assert.matches('SAS.iso_periods(',code,1,true)
    assert.matches('SAS.submonth_periods(',code,1,true)
    assert.matches('F.col("option")',code,1,true)
  end)
end)
