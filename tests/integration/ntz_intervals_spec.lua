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

local function literal(value) return {kind='literal',value=value} end
local function emit(id,unit,option,n)
  local args={literal(unit),{kind='variable'},n and literal(n) or {kind='variable'},
    option and literal(option) or {kind='variable'}}
  local values={[2]='stamp',[3]=id=='INTCK' and 'finish' or (n and 'F.lit('..n..')' or 'i'),[4]='option'}
  local code=intervals.emit(id,args,values,'datetime',true)
  assert.is_string(code)
  for _,fragment in ipairs{'F.date_trunc(','.cast("timestamp")','SAS.timestamp_date(',
                             'SAS.shift_timestamp_months(','SAS.clock_periods('} do
    assert.is_nil(code:find(fragment,1,true),code)
  end
  return code
end

describe('Native intervals on TIMESTAMP_NTZ columns',function()
  it('computes simple boundaries without resolving local clock fields in a timezone',function()
    for _,name in ipairs{'dtmonth','dtqtr','dtyear','dtweek','dtday','dthour','dtminute','dtsecond'} do
      for _,mode in ipairs{'beginning','middle','end','same'} do
        emit('INTNX',name,mode)
      end
      emit('INTCK',name,'discrete')
    end
    assert.equals('F.trunc(stamp.cast("date"), "month").cast("timestamp_ntz")',
                  emit('INTNX','dtmonth','beginning',0))
    assert.equals('F.lit(None).cast("timestamp_ntz")',emit('INTNX','dtmonth','same',0.5))
    assert.matches('F.make_interval(months=F.lit(3))',emit('INTNX','dtqtr','same',1),1,true)
    assert.matches('SAS.clock_periods_ntz(1, 0, 60)',emit('INTNX','dtminute','end'),1,true)
  end)

  it('selects wall-clock helpers for extended calendars and dynamic options',function()
    for _,name in ipairs{'dthour8.7','dtmonth2.2','dtsemimonth','dtweekv2.3','dtweekday67w',
                         'dtyearv2.4','dtr445mon'} do
      assert.matches('SAS.native_intck_ntz(',emit('INTCK',name,'continuous'),1,true)
      assert.matches('SAS.native_intnx_ntz(',emit('INTNX',name,'same'),1,true)
      assert.matches('option',emit('INTNX',name),1,true)
      assert.matches('option',emit('INTCK',name),1,true)
    end
    assert.matches('SAS.clock_periods_ntz(8, 6, 3600)',emit('INTCK','dthour8.7'),1,true)
  end)

  it('retains DATE outputs in NTZ mode without the instant-based calendar dependencies',function()
    local args={literal('month'),{kind='variable'},literal(1),literal('same')}
    local values={[2]='d',[3]='F.lit(1)'}
    assert.equals('F.add_months(d, 1)',intervals.emit('INTNX',args,values,'date',true))
    args[1]=literal('month2')
    local extended=intervals.emit('INTNX',args,values,'date',true)
    assert.matches('SAS.native_intnx_ntz(SAS.month_periods(2, 0)',extended,1,true)
    assert.is_nil(extended:find('timestamp=True',1,true))
  end)
end)
