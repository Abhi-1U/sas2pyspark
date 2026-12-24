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

--- SAS format catalogs and PUT/INPUT over Spark's SAS numeric storage units.
local native=require('sas2pyspark.dialects.spark_native')
local character=require('sas2pyspark.dialects.spark_character')
local literals=require('sas2pyspark.lexer.literals')
local registry=require('sas2pyspark.dialects.format_registry')
local M={functions={}}
local numeric={kind='numeric'}
local date={kind='numeric',semantic_kind='date',representation='sas'}
local epoch="DATE '1960-01-01'"

local function text(t)
  local value=t and literals.scan(t.raw,1)
  if value and value.kind=='string' and not value.value:find('%z') then return value.value end
end

function M.compile(step,ctx,reject)
  if #step.options>0 then reject(step,'SEM-PROC-FORMAT','PROC FORMAT uses the current program catalog') end
  local definitions={}
  for _,statement in ipairs(step.statements) do
    local mode=statement.name.key
    if mode~='VALUE' and mode~='INVALUE' then reject(statement,'SEM-PROC-FORMAT','Expected VALUE or INVALUE') end
    local tokens=statement.format_tokens
    local i=2
    local character=tokens[i] and tokens[i].raw=='$'
    if character then i=i+1 end
    local name=tokens[i]
    if not name or name.type~='word' or name.raw:match('%d$') then
      reject(statement,'SEM-PROC-FORMAT','Expected a custom format name ending in a letter or underscore')
    end
    local key=mode..':'..(character and '$' or '')..name.key
    if ctx.formats[key] or definitions[key] then reject(statement,'SEM-PROC-FORMAT','Duplicate format '..name.raw) end
    i=i+1
    local spec={rules={},length=1,input_type=mode=='INVALUE' and 'character' or character and 'character' or 'numeric',
      result_type=(mode=='VALUE' or character) and 'character' or 'numeric'}
    local function endpoint(kind)
      local t=tokens[i]
      i=i+1
      if kind=='character' then
        local value=text(t)
        if value~=nil then return {value=value:gsub(' +$','')} end
      elseif t then
        local sign=1
        if t.raw=='-' or t.raw=='+' then sign=t.raw=='-' and -1 or 1; t=tokens[i];i=i+1 end
        if t then
          local value=tonumber(t.raw)
          if value and math.abs(value)<math.huge then return {value=sign*value} end
          if t.raw=='.' then return {missing=true} end
          if t.key=='LOW' or t.key=='HIGH' then return {bound=t.key} end
        end
      end
      reject(statement,'SEM-PROC-FORMAT','Invalid format value or range endpoint')
    end
    while i<=#tokens do
      local other=tokens[i].key=='OTHER'
      local rule={}
      if other then
        if spec.other then reject(statement,'SEM-PROC-FORMAT','Duplicate OTHER range') end
        i=i+1
      else
        rule.low=endpoint(spec.input_type)
        if tokens[i] and tokens[i].raw=='<' then rule.low.open=true; i=i+1 end
        if tokens[i] and tokens[i].raw=='-' then
          i=i+1
          local open=tokens[i] and tokens[i].raw=='<'
          if open then i=i+1 end
          rule.high=endpoint(spec.input_type)
          rule.high.open=open
        elseif rule.low.open then reject(statement,'SEM-PROC-FORMAT','Expected a range after <')
        end
        if rule.low.bound=='HIGH' or rule.high and rule.high.bound=='LOW' or
            not rule.high and rule.low.bound or
            rule.high and (rule.low.missing or rule.high.missing or
              (rule.low.value and rule.high.value and (rule.low.value>rule.high.value or rule.low.value==rule.high.value and (rule.low.open or rule.high.open)))) then
          reject(statement,'SEM-PROC-FORMAT','Invalid format range')
        end
      end
      if not tokens[i] or tokens[i].raw~='=' then reject(statement,'SEM-PROC-FORMAT','Expected = before the format label') end
      i=i+1
      local label
      if spec.result_type=='character' then
        local value=text(tokens[i])
        if value==nil then reject(statement,'SEM-PROC-FORMAT','Expected a quoted character label') end
        label={value=value}
        spec.length=math.max(spec.length,#value)
        i=i+1
      else
        label=endpoint('numeric')
        if label.bound then reject(statement,'SEM-PROC-FORMAT','Expected a numeric informat value') end
      end
      rule.label=label
      if other then spec.other=label
      else
        local function before(a,b)
          if a.missing or b.missing then return a.missing and not b.missing end
          return not a.bound and not b.bound and (a.value<b.value or a.value==b.value and (a.open or b.open))
        end
        for _,prior in ipairs(spec.rules) do
          if not before(prior.high or prior.low,rule.low) and not before(rule.high or rule.low,prior.low) then
            reject(statement,'SEM-PROC-FORMAT','Overlapping format ranges')
          end
        end
        spec.rules[#spec.rules+1]=rule
      end
    end
    if #spec.rules==0 and not spec.other then reject(statement,'SEM-PROC-FORMAT','Expected at least one format mapping') end
    definitions[key]=spec
  end
  for name,spec in pairs(definitions) do ctx.formats[name]=spec end
end

function M.resolve(node,name,arguments,resolve,ctx,reject)
  if #arguments~=2 then reject(node,'FUNC-ARITY',name..' expects a value and a format') end
  local value,format=resolve(arguments[1]),resolve(arguments[2])
  if format.kind~='literal' or format.type.kind~='character' then reject(node,'FUNC-FORMAT','Expected a constant SAS format') end
  local raw=format.value:upper()
  local spec=ctx.formats[(name=='PUT' and 'VALUE:' or 'INVALUE:')..raw:gsub('%.$','')]
  local result
  if spec then
    if value.type.kind~=spec.input_type then reject(node,'FUNC-TYPE','Input type does not match '..raw) end
    result=spec.result_type=='character' and {kind='character',length=spec.length} or numeric
    spec={custom=spec,format_name=ctx.options.spark_fidelity=='idiomatic' and raw or nil}
  else
    local family,width,decimals=raw:match('^(.-)(%d+)%.(%d*)$')
    width,decimals=tonumber(width),tonumber(decimals) or 0
    if not family then family=raw:match('^(.-)%.$') end
    local def=registry[family]
    local reading=name=='INPUT'
    if reading then def=registry.inputs[family] or def end
    if def and def.idiomatic and ctx.options.spark_fidelity~='idiomatic' then def=nil end
    if def and def.modes then
      width=width or (reading and family=='BEST' and 32 or def.default)
      if not def.modes:find(reading and 'i' or 'o') or width<def.min or width>def.max or
          decimals>=width or decimals>def.decimals or def.dates and not def.dates[width] or
          reading and family=='DATE' and width<7 or
          not reading and decimals>0 and (family=='TIME' and width<9+decimals or family=='DATETIME' and width<17+decimals) then
        reject(node,'FUNC-FORMAT','Invalid or unsupported SAS format '..raw)
      end
    end
    if name=='PUT' and (family=='$HEX' or family=='HEX' or raw=='$HEX.' or raw=='HEX.') then
      family=family or raw:sub(1,-2)
      local bytes=family=='$HEX'
      if value.type.kind~=(bytes and 'character' or 'numeric') then
        reject(node,'FUNC-TYPE','Input type does not match '..raw..' (use $HEXw. for digest bytes)')
      end
      width=width or (bytes and math.min(32767,2*value.type.length) or 8)
      if width<1 or width>(bytes and 32767 or 16) or not raw:match('%.$') then
        reject(node,'FUNC-FORMAT','Invalid hexadecimal format '..raw)
      end
      result={kind='character',length=width}
    elseif def and def.modes then
      local char=family:sub(1,1)=='$'
      if value.type.kind~=((reading or char) and 'character' or 'numeric') then
        reject(node,'FUNC-TYPE','Input type does not match '..raw)
      end
      result=(not reading or char) and {kind='character',length=width} or
        (def.dates or family=='ANYDTDTE') and date or numeric
    else
      reject(node,'FUNC-FORMAT','Unsupported or undefined SAS format '..raw)
    end
    spec={family=family,width=width,decimals=decimals,pattern=def and def.dates and def.dates[width]}
    if family=='NLMNY' then spec.locale=ctx.options.locale or 'en_US' end
    if reading and (family=='DATETIME' or family=='TIME') then
      result={kind='numeric',semantic_kind=family:lower(),representation='sas'}
    end
    if reading and (spec.pattern or family=='ANYDTDTE' or family=='DATETIME') then
      spec.datestyle=ctx.options.datestyle or 'MDY'
      spec.yearcutoff=ctx.options.yearcutoff or 1926
    end
    if family=='$HEX' then spec.byte_width=character.byte_width(value) end
  end
  return {kind='call',function_id=name,args={value},type=result,resolved_signature=spec,
    span=node.span,semantics={replay_safe=true}}
end

local function custom(sql,spec,ctx)
  local d=ctx.dialect
  local function literal(entry,kind)
    if entry.missing then return d.render_null(numeric) end
    return d.render_literal(entry.value,{kind=kind})
  end
  local input=d.render_partition_key(sql,{kind=spec.input_type})
  local source=spec.input_type=='character' and input or 'CAST('..sql..' AS STRING)'
  local default=spec.other and literal(spec.other,spec.result_type) or
    spec.result_type=='numeric' and 'CAST(NULL AS DOUBLE)' or "COALESCE("..source..", '.')"
  if #spec.rules==0 then return default end
  local parts={'CASE'}
  for _,rule in ipairs(spec.rules) do
    local low,high=rule.low,rule.high
    local condition
    if high then
      local a=low.bound and input..' IS NOT NULL' or input..(low.open and ' > ' or ' >= ')..literal(low,spec.input_type)
      local b=high.bound and input..' IS NOT NULL' or input..(high.open and ' < ' or ' <= ')..literal(high,spec.input_type)
      condition=a..' AND '..b
    else condition=input..' <=> '..literal(low,spec.input_type) end
    parts[#parts+1]='WHEN '..condition..' THEN '..literal(rule.label,spec.result_type)
  end
  parts[#parts+1]='ELSE '..default..' END'
  return table.concat(parts,' ')
end

local months="'JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','OCT','NOV','DEC'"
local function input_date(sql,spec)
  local raw='UPPER('..sql..')'
  local key=spec.family..spec.width
  if spec.family=='ANYDTDTE' then
    key=spec.family..spec.datestyle
    raw="REGEXP_REPLACE("..raw..", '[T :][0-9]{1,2}:[0-9]{2}.*$', '')"
  end
  local candidates={}
  for _,rule in ipairs(registry.rules[key]) do
    local pattern="'"..rule[1].."'"
    candidates[#candidates+1]="CASE WHEN "..raw.." RLIKE "..pattern.." THEN SPLIT(REGEXP_REPLACE("..
      raw..", "..pattern..", '"..rule[2].."'), '-') END"
  end
  -- A valid but ambiguous month/day pair follows DATESTYLE. Invalid dates
  -- fall through to the next candidate, with two-digit years in a 100-year window.
  local y="TRY_CAST(GET(parts,0) AS INT)"
  local cutoff=spec.yearcutoff
  local year="IF(LENGTH(GET(parts,0))=2, "..cutoff.."+PMOD("..y.."-"..cutoff..",100), "..y..")"
  local month="IF(LENGTH(GET(parts,1))=3, CAST(ARRAY_POSITION(ARRAY("..months.."),GET(parts,1)) AS STRING), GET(parts,1))"
  local parsed="TRY_CAST(CONCAT(CAST("..year.." AS STRING), '-', "..month..", '-', GET(parts,2)) AS DATE)"
  return "DATEDIFF(GET(ARRAY_COMPACT(TRANSFORM(ARRAY("..table.concat(candidates,', ')..
    "), parts -> "..parsed..")), 0), "..epoch..")"
end

local function clock(sql,spec)
  local d,w=spec.decimals,spec.width
  local scale='1'..string.rep('0',d)
  local ticks='TRY_CAST(ROUND(CAST('..sql..' AS DOUBLE)*'..scale..'D) AS BIGINT)'
  local dt=spec.family=='DATETIME'
  local v=dt and 'PMOD('..ticks..', 86400L*'..scale..'L)' or 'ABS('..ticks..')'
  local secs='('..v..' DIV '..scale..'L)'
  local fmt=dt and ':%02d' or '%d'
  local fields={secs..' DIV 3600'}
  if w>=4 then fmt=fmt..':%02d';fields[2]='('..secs..' DIV 60) % 60' end
  if w>=7 then fmt=fmt..':%02d';fields[3]=secs..' % 60' end
  if d>0 then fmt=fmt..'.%0'..d..'d';fields[4]=v..' % '..scale..'L' end
  local prefix="IF("..sql.." < 0, '-', '')"
  if dt then
    local pattern=w-(d>0 and d+1 or 0)>=18 and 'ddMMMyyyy' or 'ddMMMyy'
    prefix="UPPER(DATE_FORMAT(DATE_ADD("..epoch..", TRY_CAST(FLOOR("..ticks..
      "/(86400D*"..scale..")) AS INT)), '"..pattern.."'))"
  end
  return "CASE WHEN "..ticks.." IS NULL THEN REPEAT('*', "..w..") ELSE CONCAT("..prefix..
    ", FORMAT_STRING('"..fmt.."', "..table.concat(fields,', ')..")) END"
end

function M.functions.PUT(args,node,ctx)
  local spec=node.resolved_signature
  local sql=args[1]
  if spec.custom then return custom(sql,spec.custom,ctx) end
  local width=spec.width
  if spec.family=='$HEX' then
    return "RPAD(HEX("..character.bytes(sql,spec.byte_width).."), "..width..", ' ')"
  elseif spec.family=='HEX' then
    if width==16 then
      local bits="JAVA_METHOD('java.lang.Double', 'doubleToRawLongBits', CAST("..sql.." AS DOUBLE))"
      return "CASE WHEN "..sql.." IS NOT NULL THEN LPAD(HEX(CAST("..bits.." AS BIGINT)), 16, '0') END"
    end
    return "SUBSTRING(LPAD(HEX(CAST("..sql.." AS BIGINT)), 16, '0'), "..(17-width)..", "..width..")"
  end
  if spec.family=='$UPCASE' then sql='UPPER('..sql..')' end
  if spec.family:sub(1,1)=='$' then return native.SAS_CHAR_PAD({sql,tostring(width)}) end
  local output
  local x='CAST('..sql..' AS DOUBLE)'
  if spec.pattern then
    output="UPPER(DATE_FORMAT(DATE_ADD("..epoch..", TRY_CAST("..sql.." AS INT)), '"..spec.pattern.."'))"
    if spec.pattern:find('#',1,true) then output="REPLACE("..output..", '#', 'M')" end
  elseif spec.family=='TIME' or spec.family=='DATETIME' then output=clock(sql,spec)
  elseif spec.family=='WORDDATE' then
    local tail=width>=12 and ' d, yyyy' or ''
    local day="DATE_ADD("..epoch..", TRY_CAST("..sql.." AS INT))"
    local full="DATE_FORMAT("..day..", 'MMMM"..tail.."')"
    output="IF(LENGTH("..full..") <= "..width..", "..full..", DATE_FORMAT("..day..", 'MMM"..tail.."'))"
  elseif spec.family=='BEST' then
    -- A strict implicit assignment can wrap an entire MDY or a volatile
    -- expression. Bind it once before testing alternative BEST renderings.
    if spec.implicit then
      local best=native.SAS_BEST({'sas_value'},node)
      -- BEST1. can round a tiny number to zero even though no fractional
      -- digit or exponent fits. A genuinely oversized integer prints '*'.
      if width==1 then best="CASE WHEN ABS(sas_value)<0.5D THEN '0' ELSE "..best.." END" end
      return "ELEMENT_AT(TRANSFORM(ARRAY("..sql.."), sas_value -> LPAD("..best..", "..width..", ' ')), 1)"
    end
    local best=native.SAS_BEST(args,node)
    return "LPAD("..best..", "..width..", ' ')"
  elseif spec.family=='COMMA' then output="FORMAT_STRING('%,."..spec.decimals.."f', "..x..")"
  elseif spec.family=='COMMAX' then
    output="TRANSLATE(FORMAT_STRING('%,."..spec.decimals.."f', "..x.."), ',.', '.,')"
  elseif spec.family=='NLMNY' then
    local l=registry.locales[spec.locale]
    output="CONCAT(IF("..x.." < 0, '-', ''), '"..l[1].."', TRANSLATE(FORMAT_STRING('%,."..
      spec.decimals.."f', ABS("..x..")), ',.', '"..l[3]..l[4].."'), '"..l[2].."')"
  elseif spec.family=='DOLLAR' then
    output="CONCAT(IF("..x.." < 0, '-$', '$'), FORMAT_STRING('%,."..spec.decimals.."f', ABS("..x..")))"
  elseif spec.family=='PERCENT' then
    local raw="FORMAT_STRING('%."..(spec.decimals+2).."f%%', ABS("..x.."))"
    local shifted="REGEXP_REPLACE("..raw..", '^([0-9]+)[.]([0-9]{2})', '$1$2"..(spec.decimals>0 and '.' or '').."')"
    local magnitude="REGEXP_REPLACE("..shifted..", '^0+(?=[0-9])', '')"
    output="CASE WHEN "..x.." >= 0 THEN "..magnitude.." WHEN LENGTH("..magnitude..") > "..(width-2)..
      " THEN REPEAT('*', "..width..") ELSE CONCAT('(', LPAD("..magnitude..", "..(width-2)..", ' '), ')') END"
  elseif spec.family=='Z' then
    output="FORMAT_STRING('%0"..width.."."..spec.decimals.."f', CAST("..sql.." AS DOUBLE))"
  else output="FORMAT_STRING('%."..spec.decimals.."f', CAST("..sql.." AS DOUBLE))" end
  return "CASE WHEN "..sql.." IS NULL THEN LPAD('.', "..width..", ' ') WHEN LENGTH("..output..") <= "..
    width.." THEN LPAD("..output..", "..width..", ' ') ELSE REPEAT('*', "..width..") END"
end

local function read_clock(raw,spec)
  local base="0D"
  raw="UPPER("..raw..")"
  if spec.family=='DATETIME' then
    local day="REGEXP_EXTRACT("..raw..", '"..registry.stamp.."', 1)"
    base=input_date(day,{family='DATE',width=9,yearcutoff=spec.yearcutoff}).." * 86400D"
    raw="REGEXP_EXTRACT("..raw..", '"..registry.stamp.."', 2)"
  end
  local function part(i)
    return "REGEXP_EXTRACT("..raw..", '"..registry.clock.."', "..i..")"
  end
  local h="TRY_CAST("..part(2).." AS INT)"
  local hours="CASE WHEN "..part(5).."='' THEN "..h.." WHEN "..h.." BETWEEN 1 AND 12 THEN PMOD("..
    h..",12)+IF("..part(5).."='PM',12,0) END"
  return "("..base.." + IF("..part(1).."='-',-1,1)*("..hours.."*3600D + TRY_CAST("..
    part(3).." AS INT)*60D + COALESCE(TRY_CAST("..part(4).." AS DOUBLE),0D)))"
end

function M.functions.INPUT(args,node,ctx)
  local spec=node.resolved_signature
  local sql=args[1]
  if spec.custom then return custom(sql,spec.custom,ctx) end
  if spec.family:sub(1,1)=='$' then
    local width=tostring(spec.width)
    local field=native.SAS_CHAR_PAD({sql,width})
    if spec.family=='$' then
      local shifted=native.SAS_CHAR_PAD({"NULLIF(TRIM(field), '.')",width})
      return 'ELEMENT_AT(TRANSFORM(ARRAY('..field..'), field -> '..shifted..'), 1)'
    end
    return field
  end
  sql='SUBSTRING('..sql..', 1, '..spec.width..')'
  sql='TRIM('..sql..')'
  if spec.pattern or spec.family=='ANYDTDTE' then return input_date(sql,spec) end
  local family=spec.family
  if family=='DATETIME' or family=='TIME' then return read_clock(sql,spec) end
  local scale=''
  if family=='COMMA' or family=='DOLLAR' or family=='COMMAX' or family=='PERCENT' then
    if family=='COMMAX' then sql="TRANSLATE("..sql..", ',.', '.,')" end
    if family=='PERCENT' then
      scale=" / IF("..sql.." RLIKE '%[ ]*[)]?$',100D,1D)"
      sql="REGEXP_REPLACE("..sql..", '%[ ]*(?=[)]?$)', '')"
    end
    sql="REGEXP_REPLACE(TRANSLATE("..sql..", ', $', ''), '^[(](.*)[)]$', '-$1')"
    sql="REGEXP_REPLACE("..sql..", '(?<=[0-9])-(?=[0-9])', '')"
  end
  local value="CASE WHEN "..sql.." RLIKE '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$' "..
    'THEN TRY_CAST('..sql..' AS DOUBLE) END'
  -- TRY_CAST accepts overflowing exponents as infinity. Match scalar UDF missing values.
  value='ELEMENT_AT(TRANSFORM(ARRAY('..value..'), parsed -> CASE WHEN ABS(parsed) <= '..
    '1.7976931348623157E308D THEN parsed END), 1)'
  if spec.decimals==0 then return value..scale end
  return '('..value..") / (CASE WHEN "..sql.." RLIKE '[.eE]' THEN 1D ELSE 1E"..spec.decimals.."D END)"..scale
end

return M
