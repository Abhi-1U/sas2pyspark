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

--- PySpark calendar operations on DATE and TIMESTAMP operands.
local temporal=require('sas2pyspark.dialects.spark_temporal')
local call=require('sas2pyspark.transpilers.python').call
local M={}

local months={month=1,quarter=3,year=12}
local clock={hour=3600,minute=60,second=1}
local fields={hour='hours',minute='mins',second='secs'}

-- Spark truncates weeks to Monday. SAS WEEK starts on Sunday.
local function sunday(value)
  return call('F.date_sub',{value,'F.dayofweek('..value..') - 1'})
end

local function sum(parts)
  local text=table.concat(parts,' + ')
  if #text<=86 and not text:find('\n',1,true) then return '('..text..')' end
  return '(\n    '..table.concat(parts,'\n+ '):gsub('\n','\n    ')..'\n)'
end

local function count(unit,a,b)
  local function difference(part)
    return '(F.'..part..'('..b..') - F.'..part..'('..a..'))'
  end
  if unit=='year' then return difference('year')..'.cast("double")' end
  if months[unit] then
    return sum{difference('year')..' * '..(12//months[unit]),difference(unit)}..'.cast("double")'
  end
  if unit=='week' then
    return '('..call('F.datediff',{sunday(b),sunday(a)})..' / 7.0)'
  end
  local days=call('F.datediff',{b,a})
  if unit=='day' then return days..'.cast("double")' end
  -- Use local clock components, including before the epoch. Casting a
  -- timestamp to seconds would count elapsed time across DST transitions.
  local terms={days..' * '..(86400//clock[unit])..'.0'}
  for _,part in ipairs{'hour','minute','second'} do
    local scale=clock[part]//clock[unit]
    terms[#terms+1]=difference(part)..(scale>1 and ' * '..scale or '')
    if part==unit then break end
  end
  return sum(terms)
end

local function increment(arg,value,width,offset,limit)
  local sign=1
  if arg.kind=='unary' and (arg.operator=='-' or arg.operator=='+') then
    sign=arg.operator=='-' and -1 or 1
    arg=arg.operand
  end
  if arg.kind=='literal' and type(arg.value)=='number' and not arg.macro_parts then
    local n=math.tointeger(arg.value)
    if not n or n < -limit or n > limit then return end
    return tostring(sign*n*width+offset),true
  end
  -- Spark casts fractional doubles by truncation and ANSI mode raises
  -- on overflow. SAS expects a missing result for invalid increments.
  if arg.kind=='binary' then value='('..value..')' end
  local valid='('..value..'.between(-'..limit..', '..limit..')) & ('..value..' == F.floor('..value..'))'
  local steps=call('F.when',{valid,value..'.cast("int")'})
  if width~=1 then steps=steps..' * '..width end
  if offset~=0 then steps=steps..' + '..offset end
  return steps
end

local function shift(unit,alignment,timestamp,start,arg,value,ntz)
  local same=alignment=='SAME'
  local last=alignment=='END'
  local width=months[unit] or (unit=='week' and 7 or 1)
  local limit=(months[unit] and 30000000 or 1000000000)//width
  local offset,seconds=0,0
  if last then
    if timestamp then offset,seconds=width,-1 else offset=width-1 end
  elseif alignment=='MIDDLE' then
    if timestamp then seconds=((clock[unit] or 86400*width)-1)//2 else offset=width//2 end
  end
  if not same then
    if ntz then
      -- DATE_TRUNC can implicitly promote a wall-clock value to LTZ.
      -- Truncate the calendar date first, then restore an NTZ midnight.
      start=start..'.cast("date")'
      if unit=='week' then start=sunday(start)
      elseif months[unit] then start=call('F.trunc',{start,'"'..unit..'"'}) end
      start=start..'.cast("timestamp_ntz")'
    elseif unit=='week' then
      start=sunday(start)..(timestamp and '.cast("timestamp")' or '')
    elseif timestamp then
      start=call('F.date_trunc',{'"'..unit..'"',start})
    elseif months[unit] and not (unit=='month' and last) then
      start=call('F.trunc',{start,'"'..unit..'"'})
    end
  end
  local steps,constant=increment(arg,value,width,offset,limit)
  if not steps then
    return 'F.lit(None).cast("'..(ntz and 'timestamp_ntz' or timestamp and 'timestamp' or 'date')..'")'
  end
  if timestamp then
    if steps=='0' and seconds==0 then return start end
    local field=fields[unit] or (months[unit] and 'months' or 'days')
    local amount=constant and 'F.lit('..steps..')' or steps
    if same and months[unit] and not ntz then return call('SAS.shift_timestamp_months',{start,amount}) end
    local args={field..'='..amount}
    if seconds~=0 then args[2]='secs=F.lit('..seconds..')' end
    if not ntz and (clock[unit] or alignment=='MIDDLE') then
      -- SAS counts clock hours even on a 23- or 25-hour local day.
      return call('F.try_add',{start..'.cast("timestamp_ntz")',call('F.make_interval',args)})..'.cast("timestamp")'
    end
    return call('F.try_add',{start,call('F.make_interval',args)})
  end
  local result=steps=='0' and start or call(months[unit] and 'F.add_months' or 'F.date_add',{start,steps})
  return last and months[unit] and call('F.last_day',{result}) or result
end

-- Select the calendar at compile time so standalone can prune every other
-- calendar implementation. Width and offset are measured in shift periods.
local function calendar(spec,unit,ntz)
  local mode=spec.mode
  local offset=spec.shift_index-1
  local function periods(name,width,origin,...)
    return call('SAS.'..name..'_periods',{tostring(width),tostring(origin),...})
  end
  if mode=='month' or months[unit] then
    return periods('month',spec.width or months[unit],offset)
  elseif mode=='fixed' or unit=='day' or unit=='week' then
    local base=spec.anchor or (unit=='week' and -5 or 0)
    return periods('day',spec.width or (unit=='week' and 7 or 1),base+offset)
  elseif mode=='seconds' then
    if ntz then
      return call('SAS.clock_periods_ntz',{tostring(spec.width),tostring(offset),tostring(spec.scale)})
    end
    return periods('clock',spec.width,offset,tostring(spec.scale))
  elseif mode=='submonth' then
    return periods('submonth',spec.width,offset,tostring(spec.periods),tostring(spec.days))
  elseif mode=='weekday' then
    return periods('weekday',spec.width,spec.anchor+offset,'['..table.concat(spec.weekdays,', ')..']')
  elseif mode=='iso' then
    return periods('iso',spec.multiplier,offset)
  elseif mode=='retail' then
    return periods('retail',spec.width,offset,'['..table.concat(spec.weeks,', ')..']')
  end
end

function M.emit(id,args,values,kind,ntz)
  if (id~='INTNX' and id~='INTCK') or (kind~='date' and kind~='datetime') then return end
  if not values[2] or not values[3] or not args[1] or args[1].macro_parts then return end
  local dynamic=args[4] and (args[4].kind~='literal' or args[4].macro_parts)
  if dynamic and not values[4] then return end
  local resolved=temporal.resolve(id,dynamic and {args[1],args[2],args[3]} or args)
  local spec=resolved and resolved.interval
  if not spec or spec.family~=kind then return end
  local ntz_stamp=ntz and kind=='datetime'
  local unit=spec.unit:lower()
  if unit=='qtr' then unit='quarter' end
  local simple=(months[unit] or clock[unit] or unit=='week' or unit=='day')
    and spec.multiplier==1 and spec.shift_index==1
  if dynamic or not simple or resolved.method=='CONTINUOUS' or
      (ntz_stamp and clock[unit] and id=='INTNX' and resolved.alignment~='SAME') or
      (resolved.alignment=='MIDDLE' and months[unit]) then
    local periods=calendar(spec,unit,ntz)
    if not periods then return end
    local option=dynamic and values[4] or '"'..(resolved.method or resolved.alignment)..'"'
    local params={periods,values[2],values[3],option}
    if spec.mode=='seconds' then params[5]='clock='..(spec.width*spec.scale)
    elseif kind=='datetime' then params[5]='timestamp=True' end
    -- Both helper families operate on DATE when no timestamp option is
    -- passed. Reuse the NTZ family in mixed jobs to omit LTZ dependencies.
    return call('SAS.native_'..id:lower()..(ntz and '_ntz' or ''),params)
  end
  if id=='INTCK' then
    if kind=='datetime' and months[unit] and not ntz then
      return count(unit,call('SAS.timestamp_date',{values[2]}),call('SAS.timestamp_date',{values[3]}))
    end
    return count(unit,values[2],values[3])
  end
  local alignment=resolved.alignment
  -- The ending whole second of a one-second interval is its beginning.
  if unit=='second' and alignment=='END' then alignment='BEGINNING' end
  return shift(unit,alignment,kind=='datetime',values[2],args[3],values[3],ntz_stamp)
end

return M
