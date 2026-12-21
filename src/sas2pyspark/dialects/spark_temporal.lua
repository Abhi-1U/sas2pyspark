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

--- SAS temporal operations over numeric SAS storage in Spark SQL 3.5.
local date = require('sas2pyspark.functions.date')
local intervals = require('sas2pyspark.dialects.spark_intervals')
local literals = require('sas2pyspark.lexer.literals')
local M = {functions={}}
local epoch = "DATE '1960-01-01'"
local seconds_per_day = '86400D'
-- Spark stores dates as signed 32-bit day counts. These bounds cover SAS
-- dates and leave room for epoch offsets, truncation and month shifts.
local day_limit = 1000000000
local month_limit = 30000000

local function days(sql)
  return 'DATEDIFF('..sql..', '..epoch..')'
end

local function in_range(sql,limit)
  return '('..sql..') BETWEEN -'..limit..'D AND '..limit..'D'
end

local function bounded_int(sql,limit)
  return '(CASE WHEN '..in_range(sql,limit)..' THEN TRY_CAST('..sql..' AS INT) END)'
end

local function calendar(sql)
  return 'DATE_ADD('..epoch..', '..bounded_int(sql,day_limit)..')'
end

local function datepart(sql)
  return 'FLOOR('..sql..' / '..seconds_per_day..')'
end

local function timepart(sql)
  return 'PMOD('..sql..', '..seconds_per_day..')'
end

local month_width = {month=1, quarter=3, year=12}
local function ordinal(unit, value)
  if unit=='day' then return value end
  if unit=='week' then return 'FLOOR(('..value..' + 5) / 7)' end
  local d=calendar(value)
  if unit=='year' then return 'YEAR('..d..')' end
  local m=unit=='month' and 'MONTH('..d..')'..' - 1'
    or 'QUARTER('..d..') - 1'
  return '(YEAR('..d..') * '..(unit=='month' and 12 or 4)..' + '..m..')'
end

local function shift(unit, value, increment, same, constant, checked_date)
  if unit=='day' then return '('..value..' + '..increment..')' end
  if unit=='week' then
    local start=same and value or '('..value..' - PMOD('..value..' + 5, 7))'
    return '('..start..' + 7 * '..increment..')'
  end
  local d=checked_date or calendar(value)
  local start=same and d or 'TRUNC('..d..", '"..unit:upper().."')"
  if constant==0 then return days(start) end
  if constant and math.abs(constant*month_width[unit])<=month_limit then
    return days('ADD_MONTHS('..start..', '..string.format('%.0f',constant*month_width[unit])..')')
  end
  local months='('..increment..') * '..month_width[unit]..'D'
  return days('ADD_MONTHS('..start..', '..bounded_int(months,month_limit)..')')
end

local function interval(args, resolved, node, clean)
  local spec=resolved.interval
  if spec.extended then return intervals.render(args,resolved) end
  local is_datetime=spec.family=='datetime'
  local a='CAST('..args[2]..' AS DOUBLE)'
  local value=is_datetime and datepart(a) or a
  local function valid(sql) return sql..' = FLOOR('..sql..')' end
  local function valid_day(sql)
    return valid(sql)..' AND '..in_range(sql,day_limit)
  end
  local day_check=not is_datetime and valid_day(a) or nil
  if resolved.function_id=='INTCK' then
    local b='CAST('..args[3]..' AS DOUBLE)'
    local other=is_datetime and datepart(b) or b
    local count='('..ordinal(spec.unit,other)..' - '..ordinal(spec.unit,value)..')'
    if resolved.method=='CONTINUOUS' then
      local anniversary=shift(spec.unit,value,count,true)
      if is_datetime then anniversary='('..anniversary..' * '..seconds_per_day..' + '..timepart(a)..')' end
      local direction='SIGNUM('..b..' - '..a..')'
      count='('..count..' - CASE WHEN '..direction..' * ('..anniversary..' - '..b..
        ') > 0 THEN '..direction..' ELSE 0 END)'
    end
    return day_check and 'CASE WHEN '..day_check..' AND '..valid_day(b)..' THEN '..count..' END' or count
  end
  local inc='CAST('..args[3]..' AS DOUBLE)'
  local increment=node.args and node.args[3]
  local constant=increment and increment.kind=='literal' and type(increment.value)=='number'
    and increment.value or nil
  if constant and constant%1~=0 then return 'CAST(NULL AS DOUBLE)' end
  local align=resolved.alignment
  if clean and not is_datetime and constant and align=='SAME' and month_width[spec.unit] and
      math.abs(constant*month_width[spec.unit])<=month_limit then
    -- The guard has already checked the day range before converting to DATE.
    local checked='DATE_ADD('..epoch..', TRY_CAST(sas_day AS INT))'
    local shifted=shift(spec.unit,'sas_day',inc,true,constant,checked)
    return 'ELEMENT_AT(TRANSFORM(ARRAY('..a..'), sas_day -> CASE WHEN '..
      valid_day('sas_day')..' THEN '..shifted..' END), 1)'
  end
  local first=shift(spec.unit,value,inc,align=='SAME',constant)
  local result=first
  local multiplier=is_datetime and seconds_per_day or '1'
  if align=='SAME' and is_datetime then
    result=first..' * '..multiplier..' + '..timepart(a)
  elseif align=='END' or align=='MIDDLE' then
    local last=shift(spec.unit,value,'('..inc..' + 1)',false,constant and constant+1)
    last='('..last..' * '..multiplier..' - 1)'
    result=align=='END' and last or 'FLOOR(('..first..' * '..multiplier..' + '..last..') / 2)'
  elseif is_datetime then result=first..' * '..multiplier end
  local check=day_check
  if not constant then check=valid(inc)..(day_check and ' AND '..day_check or '') end
  if not check then return result end
  return 'CASE WHEN '..check..' THEN '..result..' END'
end

function M.parse_interval(arg,input)
  local spec,issues=intervals.parse(arg,input)
  if spec or issues then return spec,issues end
  return date.parse_interval_spec(arg)
end

local deterministic={YEAR=true,MONTH=true,DAY=true,WEEKDAY=true,MDY=true,
  DATEPART=true,TIMEPART=true,DHMS=true}

function M.resolve(name,args,source)
  if date.lookup(name) then
    local resolved,issues=date.resolve(name,args,{call=source,parse_interval_spec=M.parse_interval})
    if resolved then
      resolved.replay_safe=deterministic[name] or
        ((name=='INTNX' or name=='INTCK') and resolved.interval.family=='date')
    end
    return resolved,issues
  end
  local count=({TIME=0,HMS=3,HOUR=1,MINUTE=1,SECOND=1})[name]
  if count==nil then return nil end
  if #args~=count then
    return nil,{{code='FUNC-DATE-007',message=name..' expects '..count..' arguments'}}
  end
  for _,arg in ipairs(args) do
    if arg.type.kind~='numeric' then
      return nil,{{code='FUNC-DATE-012',message=name..' requires numeric arguments'}}
    end
  end
  return {function_id=name,replay_safe=name~='TIME',result_type=(name=='TIME' or name=='HMS') and 'time' or 'integer'}
end

local function render(args,node,ctx)
  local name=node.function_id or node.name
  local spec=node.resolved_signature
  local a,b,c,d=table.unpack(args)
  if name=='TODAY' or name=='DATE' then return days('CURRENT_DATE()') end
  if name=='DATETIME' or name=='TIME' then
    local now="(TIMESTAMPDIFF(MICROSECOND, TIMESTAMP_NTZ '1960-01-01 00:00:00', "..
      "LOCALTIMESTAMP()) / 1000000D)"
    return name=='TIME' and timepart('('..now..')') or now
  end
  if name=='DATEPART' then return datepart(a) end
  if name=='TIMEPART' then return timepart(a) end
  if name=='YEAR' or name=='MONTH' or name=='DAY' then return name..'('..calendar(a)..')' end
  if name=='WEEKDAY' then return 'DAYOFWEEK('..calendar(a)..')' end
  if name=='HMS' then return a..' * 3600D + '..b..' * 60D + '..c end
  if name=='DHMS' then return a..' * '..seconds_per_day..' + '..b..' * 3600D + '..c..' * 60D + '..d end
  if name=='HOUR' then return 'FLOOR('..timepart(a)..' / 3600D)' end
  if name=='MINUTE' then return 'FLOOR(PMOD('..a..', 3600D) / 60D)' end
  if name=='SECOND' then return 'PMOD('..a..', 60D)' end
  if name=='INTCK' or name=='INTNX' then
    return interval(args,spec,node,ctx and ctx.options and ctx.options.spark_code_style=='clean')
  end
  if name=='MDY' then
    local cutoff=tostring(ctx and ctx.options and ctx.options.yearcutoff or literals.YEARCUTOFF)
    local year='CASE WHEN '..c..' BETWEEN 0 AND 99 THEN '..cutoff..
      ' + PMOD('..c..' - '..cutoff..', 100) ELSE '..c..' END'
    local iso="FORMAT_STRING('%04d-%02d-%02d', TRY_CAST("..year..' AS INT), TRY_CAST('..
      a..' AS INT), TRY_CAST('..b..' AS INT))'
    return 'CASE WHEN '..a..' = FLOOR('..a..') AND '..b..' = FLOOR('..b..') AND '..
      c..' = FLOOR('..c..') AND '..c..' BETWEEN 0 AND 9999 AND '..a..' BETWEEN 1 AND 12 AND '..
      b..' BETWEEN 1 AND 31 THEN '..days('TRY_CAST('..iso..' AS DATE)')..' END'
  end
end

for name in pairs(date.registry) do M.functions[name]=render end
for _,name in ipairs({'TIME','HMS','HOUR','MINUTE','SECOND'}) do M.functions[name]=render end
return M
