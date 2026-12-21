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

--- Spark SQL equivalents of the native Column builders in sas_runtime.functions.
local M={}
local function text(v) return "COALESCE("..v..", '')" end
local function num(v) return 'CAST('..v..' AS DOUBLE)' end

for name,fn in pairs{STRIP='TRIM',TRIMN='RTRIM',UPCASE='UPPER',LOWCASE='LOWER'} do
  M[name]=function(a) return fn..'('..text(a[1])..')' end
end
function M.SAS_CONCAT(a)
  return 'CONCAT('..text(a[1])..', '..text(a[2])..')'
end
function M.TRIM(a) return "COALESCE(NULLIF("..M.TRIMN(a)..", ''), ' ')" end
function M.COMPBL(a) return "REGEXP_REPLACE("..text(a[1])..", ' +', ' ')" end
function M.LENGTHN(a) return 'OCTET_LENGTH('..M.TRIMN(a)..')' end
function M.LENGTH(a) return 'GREATEST(1, '..M.LENGTHN(a)..')' end
function M.LENGTHC(a,node)
  local width=node.resolved_signature and node.resolved_signature.length
  return width and tostring(width) or 'GREATEST(1, OCTET_LENGTH('..text(a[1])..'))'
end
M.LENGTHM=M.LENGTHC
function M.QTR(a)
  local v=num(a[1])
  return "QUARTER(DATE_ADD(DATE '1960-01-01', CASE WHEN "..v..
    " BETWEEN -1000000000 AND 1000000000 THEN CAST("..v.." AS INT) END))"
end
local function choose(a,convert)
  return 'CASE WHEN '..a[1]..' IS NULL THEN '..convert(a[4] or a[3])..
    ' WHEN '..a[1]..' <> 0 THEN '..convert(a[2])..' ELSE '..convert(a[3])..' END'
end
function M.IFC(a) return choose(a,text) end
function M.IFN(a) return choose(a,num) end

for name,fn in pairs{CEIL='CEIL',FLOOR='FLOOR',CEILZ='CEIL',FLOORZ='FLOOR',INTZ='FLOOR'} do
  M[name]=function(a)
    local v=num(a[1])
    local expr=name=='INTZ' and 'SIGNUM('..v..') * FLOOR(ABS('..v..'))' or fn..'('..v..')'
    local fuzz=name==fn and ' WHEN ABS('..v..' - ROUND('..v..')) <= 1E-12D THEN ROUND('..v..')' or ''
    return 'CASE WHEN ABS('..v..') >= 4503599627370496D THEN '..v..fuzz..' ELSE '..expr..' END'
  end
end

-- Bind the quotient once. ROUNDZ uses unfuzzed half-even ties.
local function even(a,fuzzy)
  local input="NAMED_STRUCT('amount', "..num(a[1])..", 'unit', "..num(a[2] or '1')..")"
  local unit,v='r.unit','r.amount'
  local magnitude='BROUND(q) * '..unit
  if fuzzy then
    local rounded='(CASE WHEN ABS(q - FLOOR(q) - 0.5D) <= LEAST(1E-6D, q * 1E-12D) '..
      'THEN FLOOR(q) + PMOD(FLOOR(q), 2D) ELSE ROUND(q) END)'
    local inv='TRY_DIVIDE(1D, '..unit..')'
    magnitude='(CASE WHEN '..inv..' BETWEEN 1 AND 9007199254740991D AND ABS('..inv..
      ' - ROUND('..inv..')) <= '..inv..' * 1.7763568394002505E-15D THEN TRY_DIVIDE('..
      rounded..', ROUND('..inv..')) ELSE '..rounded..' * '..unit..' END)'
  end
  return 'ELEMENT_AT(TRANSFORM(ARRAY('..input..'), r -> CASE WHEN '..unit..' > 0 THEN ELEMENT_AT(TRANSFORM(ARRAY(TRY_DIVIDE(ABS('..v..'), '..
    unit..')), q -> CASE WHEN q >= 9007199254740992D THEN '..v..' ELSE SIGNUM('..v..') * '..magnitude..' END), 1) END), 1)'
end
function M.ROUNDE(a) return even(a,true) end
function M.ROUNDZ(a) return even(a,false) end
-- SUBSTR positions are bytes. Drop incomplete UTF-8 code points at either edge.
local function decode_slice(bytes)
  local edges='^([89AB].)+|([CD].|E.([89AB].)?|F.([89AB].){0,2})$'
  return "DECODE(UNHEX(REGEXP_REPLACE(HEX("..bytes.."), '"..edges.."', '')), 'UTF-8')"
end
function M.SUBSTR(a)
  local src=text(a[1])
  local start='TRY_CAST('..a[2]..' AS INT)'
  local len=a[3] and 'TRY_CAST('..a[3]..' AS INT)'
  local count=len and 'CASE WHEN '..len..' > 0 THEN '..len..' ELSE OCTET_LENGTH('..src..') END'
    or 'OCTET_LENGTH('..src..')'
  local function slice(v) return 'SUBSTRING('..v..', '..start..', '..count..')' end
  return 'CASE WHEN '..start.." IS NULL OR "..start.." < 1 THEN '' WHEN LENGTH("..src..') = OCTET_LENGTH('..
    src..') THEN '..slice(src)..' ELSE '..decode_slice(slice('CAST('..src..' AS BINARY)'))..' END'
end
function M.SAS_CHAR_FIT(a)
  return 'CASE WHEN OCTET_LENGTH('..a[1]..') <= '..a[2]..' THEN '..a[1].." ELSE '' END"
end
function M.SAS_CHAR_PAD(a)
  local v=text(a[1])
  local clipped=decode_slice('SUBSTRING(CAST('..v..' AS BINARY), 1, CAST('..a[2]..' AS INT))')
  local fit='CASE WHEN OCTET_LENGTH('..v..') <= '..a[2]..' THEN '..v..' ELSE '..clipped..' END'
  return 'ELEMENT_AT(TRANSFORM(ARRAY('..fit..'), t -> CONCAT(t, SPACE(CAST('..a[2]..
    ' AS INT) - OCTET_LENGTH(t)))), 1)'
end
function M.TRANWRD(a)
  return 'REPLACE('..text(a[1])..', '..text(a[2])..", COALESCE(NULLIF("..a[3]..", ''), ' '))"
end
function M.TRANSTRN(a)
  return 'REPLACE('..text(a[1])..', '..text(a[2])..', '..text(a[3])..')'
end
for name,fn in pairs{ARCOS='ACOS',ARSIN='ASIN',ATAN='ATAN',ATAN2='ATAN2',COS='COS',
    COSH='COSH',SIN='SIN',SINH='SINH',TAN='TAN',TANH='TANH'} do
  M[name]=function(a)
    local expr=fn..'('..table.concat(a,', ')..')'
    if name=='ARCOS' or name=='ARSIN' then
      return 'CASE WHEN ABS('..num(a[1])..') <= 1 THEN '..expr..' END'
    elseif name=='COSH' or name=='SINH' then
      return 'CASE WHEN ABS('..expr..') <= 1.7976931348623157E308 THEN '..expr..' END'
    end
    return expr
  end
end
function M.SAS_UNIFORM() return 'RAND()' end
function M.SAS_NORMAL() return 'RANDN()' end
function M.SAS_UUID_BINARY() return "UNHEX(REPLACE(UUID(), '-', ''))" end
function M.UUIDGEN() return 'UUID()' end

function M.SAS_PUT_LIST(a,node)
  local fields={}
  for i,arg in ipairs(a) do
    fields[i]=node.args[i].type.kind=='numeric' and
      'TRIM('..M.SAS_BEST({arg},{resolved_signature={width=12}})..')' or 'TRIM('..text(arg)..')'
  end
  return "CONCAT_WS(' ', "..table.concat(fields,', ')..')'
end

function M.SAS_VARYING(a)
  local w='CAST('..a[3]..' AS INT)'
  local size="CAST(LEAST("..w..", GREATEST(0, "..a[2]..")) AS INT)"
  return "DECODE(SUBSTRING(ENCODE(RPAD("..text(a[1])..", "..w..", ' '), 'UTF-8'), 1, "..size.."), 'UTF-8')"
end

function M.SAS_SORTC(a)
  local index=table.remove(a)
  for i,v in ipairs(a) do a[i]='RTRIM('..text(v)..')' end
  return 'GET(SORT_ARRAY(ARRAY('..table.concat(a,', ')..')), CAST('..index..' AS INT))'
end

-- Render numeric text once for BEST and numeric CAT arguments.
local function compact(value,width,integral)
  local x=num(value)
  local p=math.min(width,15)
  local raw="FORMAT_STRING('%."..p.."G', "..x..")"
  local short="REGEXP_REPLACE("..raw..", '([.][0-9]*?[1-9])0+(?=E|$)|[.]0+(?=E|$)', '$1')"
  local plain='CAST('..x..' AS STRING)'
  return "CASE WHEN "..x.." IS NULL THEN '.' WHEN ABS("..x..") < 1E"..p..
    (integral and '' or ' AND '..x..' = RINT('..x..')')..
    ' THEN CAST(CAST('..x..' AS BIGINT) AS STRING) WHEN LENGTH('..plain..') <= '..p..
    " AND INSTR("..plain..", 'E')=0 THEN "..plain.." ELSE "..short.." END"
end

function M.SAS_CAT_NUMBER(a,node)
  return M.SAS_BEST(a,{resolved_signature={width=12, integral=node and (node.type or node.value_type).integral}})
end

local calendar_parts={YEAR=true,MONTH=true,DAY=true,WEEKDAY=true,HOUR=true,MINUTE=true}
function M.SAS_BEST(a,node)
  local w=node.resolved_signature.width
  -- Calendar components always fit BEST12. Avoid repeating a nested date
  -- expression in every decimal and scientific notation branch.
  local input=node.args and node.args[1]
  if w==12 and input and input.kind=='call' and calendar_parts[input.function_id or input.name] then
    return "COALESCE(CAST(CAST("..a[1].." AS BIGINT) AS STRING), '.')"
  end
  local x=num(a[1])
  local places="GREATEST(0, "..(w-1).." - LENGTH(CAST(TRY_CAST("..x.." AS BIGINT) AS STRING)) - IF("..x.." BETWEEN -1D AND 0D AND "..x.." <> -1D AND "..x.." <> 0D,1,0))"
  local fixed="REGEXP_REPLACE(FORMAT_STRING(CONCAT('%.', CAST("..places.." AS STRING), 'f'), "..x..
    "), '([.][0-9]*?[1-9])0+$|[.]0+$', '$1')"
  local function scientific(n)
    return "REGEXP_REPLACE(FORMAT_STRING('%."..math.max(0,w-n).."E', "..x.."), 'E[+]?(-?)0*', 'E$1')"
  end
  local sci,fallback=scientific(5),scientific(7)
  local short=compact(a[1],w,node.resolved_signature.integral)
  local integer=x..' < 1E'..math.min(w,15)..' AND '..x..' > -1E'..math.min(w-1,15)..
    (node.resolved_signature.integral and '' or ' AND '..x..'=RINT('..x..')')
  return 'CASE WHEN '..integer..' THEN CAST(CAST('..x..' AS BIGINT) AS STRING)'..
    ' WHEN LENGTH('..short..') <= '..w..' THEN '..short..
    ' WHEN ABS('..x..') >= 0.001D AND ABS('..x..') < 1E16 AND LENGTH('..fixed..') <= '..w..' AND CAST('..fixed..' AS DOUBLE) <> 0 THEN '..fixed..
    ' WHEN LENGTH('..sci..') <= '..w..' THEN '..sci..' WHEN LENGTH('..fallback..') <= '..w..
    " THEN "..fallback.." ELSE REPEAT('*',"..w..") END"
end

for _,name in ipairs{'MOD','MODZ'} do
  M[name]=function(args,node)
    local a,b=num(args[1]),num(args[2])
    local r='('..a..' % '..b..')'
    local valid=b..' <> 0 AND ABS('..a..') <= 1.7976931348623157E308 AND ABS('..b..') <= 1.7976931348623157E308'
    if node.resolved_signature and node.resolved_signature.exact_integer then
      return 'CASE WHEN '..valid..' THEN '..r..' END'
    end
    local whole='ABS('..a..') <= 9007199254740992D AND ABS('..b..') <= 9007199254740992D AND '..
      a..'=RINT('..a..') AND '..b..'=RINT('..b..')'
    local adj=r
    if name=='MOD' then
      local e='FLOOR(LOG2(ABS('..a..')))'
      local ulp='POW(2D, GREATEST(-1074, '..e..' - 52 - IF(POW(2D,'..e..') > ABS('..a..'),1,0)))'
      adj='CASE WHEN LEAST(ABS('..r..'),ABS('..b..')-ABS('..r..')) <= 4D*'..ulp..' THEN 0D ELSE '..r..' END'
    end
    return 'CASE WHEN '..valid..' THEN CASE WHEN '..whole..' THEN '..r..
      ' WHEN ABS(TRY_DIVIDE('..a..','..b..')) < 8796093022208D THEN '..adj..' END END'
  end
end

return M
