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
local function lit(value) return {kind='literal',value=value} end
local function emit(id,unit,option,n)
  local args={lit(unit),{kind='variable'},n or {kind='variable'},option and lit(option)}
  local kind=unit:sub(1,2)=='dt' and 'datetime' or 'date'
  return intervals.emit(id,args,{[2]='start',[3]=id=='INTCK' and 'finish' or 'i'},kind)
end

describe('Native DATE and TIMESTAMP interval expressions',function()
  it('preserves literal shifts, calendar boundaries and the Sunday week origin',function()
    local prior={kind='unary',operator='-',operand=lit(1)}
    assert.equals('F.add_months(start, -3)',emit('INTNX','quarter','sameday',prior))
    assert.equals('F.last_day(start)',emit('INTNX','month','e',lit(0)))
    assert.equals('F.trunc(start, "year")',emit('INTNX','year',nil,lit(0)))
    assert.equals('F.date_sub(start, F.dayofweek(start) - 1)',emit('INTNX','week','b',lit(0)))
    assert.matches('F.dayofweek(finish)',emit('INTCK','week'),1,true)
    assert.matches('F.dayofweek(start)',emit('INTCK','week'),1,true)
  end)

  it('guards dynamic increments and uses whole seconds for datetime alignment',function()
    assert.equals('F.lit(None).cast("date")',emit('INTNX','month','s',lit(1.5)))
    assert.matches('i == F.floor(i)',emit('INTNX','month','s'),1,true)
    assert.matches('secs=F.lit(-1)',emit('INTNX','dtmonth','end',lit(0)),1,true)
    assert.matches('secs=F.lit(43199)',emit('INTNX','dtday','m',lit(0)),1,true)
    assert.equals('F.date_trunc("second", start)',emit('INTNX','dtsecond','end',lit(0)))
    assert.matches('F.second(finish) - F.second(start)',emit('INTCK','dtsecond','d'),1,true)
  end)

  it('uses typed calendar helpers unless a macro can change the interval family',function()
    assert.matches('SAS.native_intck(',emit('INTCK','month','continuous'),1,true)
    assert.matches('SAS.month_periods(',emit('INTNX','year.4'),1,true)
    assert.matches('timestamp=True',emit('INTNX','dtmonth2'),1,true)
    assert.matches('SAS.weekday_periods(',emit('INTNX','weekday'),1,true)
    local unit=lit('month')
    unit.macro_parts={{name='interval'}}
    assert.is_nil(intervals.emit('INTNX',{unit,{kind='variable'},lit(1)},{[2]='s',[3]='n'},'date'))
  end)
end)
