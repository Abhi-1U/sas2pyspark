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

function M.SAS_SORTC(a)
  local index=table.remove(a)
  for i,v in ipairs(a) do a[i]='RTRIM('..text(v)..')' end
  return 'GET(SORT_ARRAY(ARRAY('..table.concat(a,', ')..')), CAST('..index..' AS INT))'
end

return M
