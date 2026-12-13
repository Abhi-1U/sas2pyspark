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
local character=require('sas2pyspark.dialects.spark_character')
local literals=require('sas2pyspark.lexer.literals')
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
        if tokens[i] and tokens[i].raw=='-' then
          i=i+1
          rule.high=endpoint(spec.input_type)
        end
        if rule.low.bound=='HIGH' or rule.high and rule.high.bound=='LOW' or
            not rule.high and rule.low.bound or
            rule.high and (rule.low.missing or rule.high.missing or
              (rule.low.value and rule.high.value and rule.low.value>rule.high.value)) then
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
          return not a.bound and not b.bound and a.value<b.value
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
    spec={custom=spec}
  else
    local family,width,decimals=raw:match('^(.-)(%d+)%.(%d*)$')
    width,decimals=tonumber(width),tonumber(decimals) or 0
    local date_format=({DATE=9,YYMMDD=10,MMDDYY=10,DDMMYY=10,E8601DA=10})[family]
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
    elseif date_format and width==date_format then
      if value.type.kind~=(name=='PUT' and 'numeric' or 'character') then reject(node,'FUNC-TYPE','Input type does not match '..raw) end
      result=name=='PUT' and {kind='character',length=width} or date
    elseif family=='$' or family=='$CHAR' then
      if value.type.kind~='character' or width<1 or width>32767 or decimals~=0 then
        reject(node,'FUNC-FORMAT','Invalid character format '..raw)
      end
      result={kind='character',length=width}
    elseif (family=='' or family=='COMMA' or (family=='Z' and name=='PUT') or (family=='BEST' and name=='INPUT')) and
        width>=1 and width<=32 and decimals>=0 and decimals<width then
      if value.type.kind~=(name=='PUT' and 'numeric' or 'character') then reject(node,'FUNC-TYPE','Input type does not match '..raw) end
      result=name=='PUT' and {kind='character',length=width} or numeric
    else
      reject(node,'FUNC-FORMAT','Unsupported or undefined SAS format '..raw)
    end
    spec={family=family,width=width,decimals=decimals,date_format=date_format~=nil}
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
      local a=low.bound and input..' IS NOT NULL' or input..' >= '..literal(low,spec.input_type)
      local b=high.bound and input..' IS NOT NULL' or input..' <= '..literal(high,spec.input_type)
      condition=a..' AND '..b
    else condition=input..' <=> '..literal(low,spec.input_type) end
    parts[#parts+1]='WHEN '..condition..' THEN '..literal(rule.label,spec.result_type)
  end
  parts[#parts+1]='ELSE '..default..' END'
  return table.concat(parts,' ')
end

local months="'JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','OCT','NOV','DEC'"
local function format_date(sql,family)
  local d='DATE_ADD('..epoch..', TRY_CAST('..sql..' AS INT))'
  if family=='DATE' then
    return "CONCAT(DATE_FORMAT("..d..", 'dd'), ELEMENT_AT(ARRAY("..months.."), MONTH("..d..")), DATE_FORMAT("..d..", 'yyyy'))"
  end
  local pattern=({MMDDYY='MM/dd/yyyy',DDMMYY='dd/MM/yyyy'})[family] or 'yyyy-MM-dd'
  return "DATE_FORMAT("..d..", '"..pattern.."')"
end

local function input_date(sql,family)
  local iso=sql
  if family=='DATE' then
    local month="ARRAY_POSITION(ARRAY("..months.."), UPPER(SUBSTRING("..sql..", 3, 3)))"
    iso="CONCAT(SUBSTRING("..sql..", 6, 4), '-', LPAD(CAST("..month.." AS STRING), 2, '0'), '-', SUBSTRING("..sql..", 1, 2))"
  elseif family=='MMDDYY' or family=='DDMMYY' then
    local m,d=family=='MMDDYY' and 1 or 4,family=='MMDDYY' and 4 or 1
    iso="CONCAT(SUBSTRING("..sql..", 7, 4), '-', SUBSTRING("..sql..", "..m..", 2), '-', SUBSTRING("..sql..", "..d..", 2))"
  end
  local pattern=family=='DATE' and '^[0-9]{2}[A-Za-z]{3}[0-9]{4}$' or
    (family=='MMDDYY' or family=='DDMMYY') and '^[0-9]{2}/[0-9]{2}/[0-9]{4}$' or '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
  return "CASE WHEN "..sql.." RLIKE '"..pattern.."' THEN DATEDIFF(TRY_CAST("..iso.." AS DATE), "..epoch..") END"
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
  if spec.family:sub(1,1)=='$' then return "RPAD(COALESCE("..sql..", ''), "..width..", ' ')" end
  local output
  if spec.date_format then output=format_date(sql,spec.family)
  elseif spec.family=='COMMA' then output='FORMAT_NUMBER('..sql..', '..spec.decimals..')'
  elseif spec.family=='Z' then
    output="FORMAT_STRING('%0"..width.."."..spec.decimals.."f', CAST("..sql.." AS DOUBLE))"
  else output="FORMAT_STRING('%."..spec.decimals.."f', CAST("..sql.." AS DOUBLE))" end
  return "CASE WHEN "..sql.." IS NULL THEN LPAD('.', "..width..", ' ') WHEN LENGTH("..output..") <= "..
    width.." THEN LPAD("..output..", "..width..", ' ') ELSE REPEAT('*', "..width..") END"
end

function M.functions.INPUT(args,node,ctx)
  local spec=node.resolved_signature
  local sql=args[1]
  if spec.custom then return custom(sql,spec.custom,ctx) end
  sql='SUBSTRING('..sql..', 1, '..spec.width..')'
  if spec.family:sub(1,1)=='$' then return "RPAD(COALESCE("..sql..", ''), "..spec.width..", ' ')" end
  sql='TRIM('..sql..')'
  if spec.date_format then return input_date(sql,spec.family) end
  if spec.family=='COMMA' then sql="TRANSLATE("..sql..", ', $', '')" end
  local value="CASE WHEN "..sql.." RLIKE '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$' "..
    'THEN TRY_CAST('..sql..' AS DOUBLE) END'
  if spec.decimals==0 then return value end
  return '('..value..") / (CASE WHEN "..sql.." RLIKE '[.eE]' THEN 1D ELSE 1E"..spec.decimals.."D END)"
end

return M
