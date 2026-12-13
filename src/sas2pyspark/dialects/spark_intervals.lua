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

--- Built-in SAS calendar intervals beyond the original day/week/month subset.
local M={}
local epoch="DATE '1960-01-01'"
local aliases={}
for _,list in ipairs{
  {'YEAR','YEARS','YEARLY','YR','ANNUAL','ANNUALLY','ANNUALS'},
  {'SEMIYEAR','SEMIYEARS','SEMIYEARLY','SEMIYR','SEMIANNUAL','SEMIANN'},
  {'QTR','QUARTER','QUARTERS','QUARTERLY','QTRLY','QTRS'},
  {'MONTH','MONTHS','MONTHLY','MON'}, {'SEMIMONTH','SEMIMONTHS','SEMIMONTHLY','SEMIMON'},
  {'TENDAY'}, {'WEEK','WEEKS','WEEKLY'}, {'WEEKV'}, {'YEARV'},
  {'WEEKDAY','WEEKDAYS','WEEKDAILY'}, {'DAY','DAYS','DAILY'},
  {'HOUR','HOURS','HOURLY','HR'}, {'MINUTE','MINUTES','MIN'}, {'SECOND','SECONDS','SEC'},
} do
  for _,name in ipairs(list) do aliases[name]=list[1] end
end

local months={YEAR=12,SEMIYEAR=6,QTR=3,MONTH=1}
local submonths={SEMIMONTH={2,15},TENDAY={3,10}}
local fixed={DAY={1,0},WEEK={7,-5},WEEKV={7,-4}}
local seconds={HOUR=3600,MINUTE=60,SECOND=1}
local retail={
  ['445']={0,4,8,13,17,21,26,30,34,39,43,47},
  ['454']={0,4,9,13,17,22,26,30,35,39,43,48},
  ['544']={0,5,9,13,18,22,26,31,35,39,44,48},
}

function M.parse(arg,first)
  local name=arg and arg.kind=='literal' and type(arg.value)=='string' and arg.value:upper():match('^%s*(.-)%s*$')
  if not name then
    return nil,{{code='FUNC-DATE-001',message='Interval must be a compile-time SAS string'}}
  end
  local dt=name:sub(1,2)=='DT'
  local rest=dt and name:sub(3) or name
  local base,weekend,tail=rest:match('^(WEEKDAY)([1-7]+)W(.*)$')
  if not base then
    base,tail=rest:match('^(R[45][45][45]%a+)(.*)$')
  end
  if not base then base,tail=rest:match('^(%a+)(.*)$') end
  local multiple,shift
  if tail then
    multiple,shift=tail:match('^(%d*)%.(%d+)$')
    if not multiple then multiple=tail:match('^(%d*)$') end
  end
  local function invalid()
    return nil,{{code='FUNC-DATE-002',message='Unsupported or invalid SAS interval '..name}}
  end
  if not multiple then return invalid() end
  local mult=multiple=='' and 1 or tonumber(multiple)
  local index=shift and tonumber(shift) or 1
  if not mult or mult<1 or mult>1000000 or index<1 then return invalid() end
  local pattern,retail_unit=base:match('^R(%d%d%d)(%a+)$')
  base=aliases[base] or base
  local spec={name=name,unit=base,multiplier=mult,shift_index=index,extended=true,
    family=dt and 'datetime' or 'date'}
  if months[base] then
    spec.mode,spec.width='month',months[base]
  elseif submonths[base] then
    local periods,days=table.unpack(submonths[base])
    spec.mode,spec.width,spec.days,spec.periods='submonth',1,days,periods
  elseif fixed[base] then
    spec.mode,spec.width,spec.anchor='fixed',table.unpack(fixed[base])
  elseif seconds[base] then
    spec.mode,spec.width,spec.scale,spec.anchor='seconds',1,seconds[base],0
    local storage=first and first.type and first.type.semantic_kind
    spec.family=(dt or storage=='datetime') and 'datetime' or 'time'
  elseif base=='WEEKDAY' then
    local excluded={}
    for code in (weekend or '17'):gmatch('.') do
      local day=tonumber(code)-1
      if excluded[day] then return invalid() end
      excluded[day]=true
    end
    local weekdays,ranks={},{}
    local rank=-1
    for day=0,6 do
      if not excluded[day] then
        rank=rank+1
        weekdays[#weekdays+1]=day
      end
      ranks[#ranks+1]=rank
    end
    if #weekdays==0 then return invalid() end
    spec.mode,spec.width,spec.anchor='weekday',1,ranks[6]
    spec.weekdays,spec.ranks=weekdays,ranks
  elseif base=='YEARV' then
    spec.mode,spec.width='iso',52
  elseif retail[pattern] and ({MON=true,QTR=true,YR=true})[retail_unit] then
    spec.mode,spec.width='retail',({MON=1,QTR=3,YR=12})[retail_unit]
    spec.weeks=retail[pattern]
  else return invalid() end
  if index>mult*spec.width then return invalid() end
  if not weekend and multiple=='' and not shift and
      (base=='DAY' or base=='WEEK' or base=='QTR' or base=='MONTH' or base=='YEAR') and rest==base then
    -- Preserve the original emitter for its tested plans.
    return nil
  end
  spec.width=spec.width*mult
  return spec,{}
end

local function par(sql) return '('..sql..')' end
local function floor(sql) return 'FLOOR('..sql..')' end
local function pmod(sql,n) return 'PMOD('..sql..', '..n..')' end
local function castint(sql) return 'TRY_CAST('..sql..' AS INT)' end
local function date(sql) return 'DATE_ADD('..epoch..', '..castint(sql)..')' end
local function day(sql) return 'DATEDIFF('..sql..', '..epoch..')' end
local function iso_year(sql)
  return 'YEAR('..date(sql..' + 3 - '..pmod(sql..' + 4',7))..')'
end
local function iso_start(year)
  return day("TRUNC(MAKE_DATE("..castint(year)..", 1, 4), 'WEEK')")
end
local function element(values,index)
  return 'ELEMENT_AT(ARRAY('..table.concat(values,', ')..'), '..castint(index)..')'
end

local function arithmetic_model(spec,bind)
  local mode,width,offset=spec.mode,spec.width,spec.shift_index-1
  if mode=='fixed' or mode=='seconds' then
    local anchor=(spec.anchor+offset)*(spec.scale or 1)
    width=width*(spec.scale or 1)
    return {
      bucket=function(v) return floor(par(v..' - '..anchor)..' / '..width..'D') end,
      start=function(k) return par(k..' * '..width..'D + '..anchor) end,
      same=function(v,inc) return par(v..' + '..inc..' * '..width..'D') end,
    }
  end
  if mode=='iso' then
    local function start(k)
      return par(iso_start('1960 + '..k..' * '..spec.multiplier)..' + '..offset*7)
    end
    return {
      bucket=function(v)
        return bind(floor(par(iso_year(v)..' - '..(1960+math.floor(offset/52)))..' / '..spec.multiplier..'D'),
          function(k)
            return 'CASE WHEN '..v..' < '..start(k)..' THEN '..k..' - 1 WHEN '..
              v..' >= '..start(par(k..' + 1'))..' THEN '..k..' + 1 ELSE '..k..' END'
          end)
      end,
      start=start,
    }
  end

  local index,at,month_shift
  if mode=='weekday' then
    local weekdays=#spec.weekdays
    offset=offset+spec.anchor
    index=function(v)
      return par(floor(par(v..' + 5')..' / 7')..' * '..weekdays..
        ' + '..element(spec.ranks,pmod(v..' + 5',7)..' + 1'))
    end
    at=function(i)
      return par('7 * '..floor(i..' / '..weekdays)..' - 5 + '..
        element(spec.weekdays,pmod(i,weekdays)..' + 1'))
    end
  elseif mode=='retail' then
    local by_week={}
    local month=1
    for week=0,52 do
      if spec.weeks[month+1] and week>=spec.weeks[month+1] then month=month+1 end
      by_week[#by_week+1]=month-1
    end
    index=function(v)
      return bind(iso_year(v),function(y)
        local week=floor(par(v..' - '..iso_start(y))..' / 7')..' + 1'
        return par('('..y..' - 1960) * 12 + '..element(by_week,week))
      end)
    end
    at=function(i)
      return par(iso_start('1960 + '..floor(i..' / 12'))..' + 7 * '..element(spec.weeks,pmod(i,12)..' + 1'))
    end
  else
    local periods=spec.periods or 1
    local function month_start(i) return 'ADD_MONTHS('..epoch..', '..castint(i)..')' end
    index=function(v)
      return bind(date(v),function(d)
        local month='(YEAR('..d..') - 1960) * 12 + MONTH('..d..') - 1'
        if periods==1 then return par(month) end
        return par('('..month..') * '..periods..' + LEAST('..(periods-1)..', '..
          floor('(DAY('..d..') - 1) / '..spec.days)..')')
      end)
    end
    at=function(i)
      if periods==1 then return day(month_start(i)) end
      return par(day(month_start(floor(i..' / '..periods)))..' + '..spec.days..' * '..pmod(i,periods))
    end
    if periods==1 then
      month_shift=function(v,inc)
        return day('ADD_MONTHS('..date(v)..', '..castint(inc..' * '..width)..')')
      end
    end
  end
  local function bucket(v) return floor(par(index(v)..' - '..offset)..' / '..width..'D') end
  local function start(k) return at(par(k..' * '..width..' + '..offset)) end
  local function same(v,inc)
    if month_shift then return month_shift(v,inc) end
    return bind(index(v),function(i)
      return bind(par(i..' + '..inc..' * '..width),function(next_i)
        -- Keep the original offset within the smallest shift period.
        return 'LEAST('..at(next_i)..' + '..v..' - '..at(i)..', '..at(par(next_i..' + 1'))..' - 1)'
      end)
    end)
  end
  return {bucket=bucket,start=start,same=same}
end

function M.render(args,resolved)
  local spec=resolved.interval
  local serial=0
  local function bind(sql,fn)
    serial=serial+1
    local name='__sas_int_'..serial
    return 'ELEMENT_AT(TRANSFORM(ARRAY('..sql..'), '..name..' -> '..fn(name)..'), 1)'
  end
  local interval=arithmetic_model(spec,bind)
  local datetime=spec.family=='datetime' and spec.mode~='seconds'
  local date_values=spec.family=='date' or datetime
  local scale=datetime and '86400D' or '1D'
  local function days(v) return datetime and floor(v..' / '..scale) or v end
  local function same(v,k,inc)
    local shifted
    if interval.same then shifted=interval.same(days(v),inc)
    else
      shifted='LEAST('..interval.start(par(k..' + '..inc))..' + '..days(v)..' - '..
        interval.start(k)..', '..interval.start(par(k..' + '..inc..' + 1'))..' - 1)'
    end
    return datetime and par(shifted..' * '..scale..' + '..pmod(v,scale)) or shifted
  end
  local count=resolved.function_id=='INTCK'
  local input="NAMED_STRUCT('a', CAST("..args[2].." AS DOUBLE), 'b', CAST("..args[3].." AS DOUBLE))"
  return bind(input,function(v)
    local a,b=v..'.a',v..'.b'
    local check=a..' IS NOT NULL AND '..b..' IS NOT NULL'
    local day_a,day_b=days(a),days(b)
    if date_values then
      check=check..' AND ABS('..day_a..') < 100000000D'
      if count then check=check..' AND ABS('..day_b..') < 100000000D' end
    end
    if spec.family=='date' then
      check=check..' AND '..a..' = '..floor(a)
      if count then check=check..' AND '..b..' = '..floor(b) end
    end
    if not count then check=check..' AND '..b..' = '..floor(b)..' AND ABS('..b..') <= 1000000000D' end
    local result=bind(interval.bucket(day_a),function(k)
      if count then
        local raw=par(interval.bucket(day_b)..' - '..k)
        if resolved.method=='DISCRETE' then return raw end
        return bind(raw,function(n)
          local direction='SIGNUM('..b..' - '..a..')'
          return par(n..' - CASE WHEN '..direction..' * ('..same(a,k,n)..' - '..b..
            ') > 0 THEN '..direction..' ELSE 0 END')
        end)
      end
      if resolved.alignment=='SAME' then return same(a,k,b) end
      local start=interval.start(par(k..' + '..b))..' * '..scale
      if resolved.alignment=='BEGINNING' then return start end
      local finish=interval.start(par(k..' + '..b..' + 1'))..' * '..scale..' - 1D'
      if resolved.alignment=='END' then return finish end
      return floor(par(start..' + '..finish)..' / 2D')
    end)
    return 'CASE WHEN '..check..' THEN '..result..' END'
  end)
end

return M
