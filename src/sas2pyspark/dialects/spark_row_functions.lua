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

--- Resolve and render row-wise SAS functions for both Spark targets.
local M={functions={}}
local numeric={kind='numeric'}
local coalescec_length=200

local function numeric_values(args)
  local values={}
  for i,arg in ipairs(args) do values[i]='CAST('..arg..' AS DOUBLE)' end
  return values
end

local function call(name,args)
  if #args==1 then return args[1] end
  return name..'('..table.concat(args,', ')..')'
end

local function missing(arg,typ)
  if typ.kind=='character' then return "COALESCE(RTRIM("..arg.."), '') = ''" end
  return arg..' IS NULL'
end

function M.functions.MIN(args)
  return call('LEAST',numeric_values(args))
end

function M.functions.MAX(args)
  return call('GREATEST',numeric_values(args))
end

function M.functions.COALESCE(args,node)
  if node.type.kind=='character' then return M.functions.COALESCEC(args,node) end
  return call('COALESCE',numeric_values(args))
end

function M.functions.COALESCEC(args,node)
  local values={}
  for i,arg in ipairs(args) do
    values[i]=#args==1 and arg or "CASE WHEN RTRIM("..arg..") <> '' THEN "..arg.." END"
  end
  values[#values+1]="''"
  local sql=call('COALESCE',values)
  if node.resolved_signature.sql_buffer then return 'SUBSTRING('..sql..', 1, '..coalescec_length..')' end
  return sql
end

local function finite(value)
  return 'CASE WHEN ABS('..value..') <= 1.7976931348623157E308 THEN '..value..' END'
end

function M.finite_summary(fn,value)
  if fn=='SUM' or fn=='AVG' then return finite(value) end
  return value
end

function M.functions.SUM(args)
  local values=numeric_values(args)
  if #values==1 then return values[1] end
  return 'AGGREGATE(ARRAY('..table.concat(values,', ')..'), CAST(NULL AS DOUBLE), '..
    '(s, v) -> CASE WHEN v IS NULL THEN s ELSE COALESCE(s, 0D) + v END, s -> '..finite('s')..')'
end

function M.functions.MEAN(args)
  local values=numeric_values(args)
  if #values==1 then return values[1] end
  return 'AGGREGATE(ARRAY('..table.concat(values,', ').."), NAMED_STRUCT('total', 0D, 'n', 0), "..
    "(s, v) -> CASE WHEN v IS NULL THEN s ELSE NAMED_STRUCT('total', s.total + v, 'n', s.n + 1) END, "..
    's -> TRY_DIVIDE('..finite('s.total')..', s.n))'
end

local function count(args,node,yes,no)
  local terms={}
  for i,arg in ipairs(args) do
    terms[i]='(CASE WHEN '..missing(arg,node.args[i].type)..' THEN '..yes..' ELSE '..no..' END)'
  end
  return '('..table.concat(terms,' + ')..')'
end

function M.functions.N(args,node) return count(args,node,0,1) end
function M.functions.NMISS(args,node) return count(args,node,1,0) end
M.functions.CMISS=M.functions.NMISS

function M.functions.RANGE(args)
  local values=numeric_values(args)
  return 'ELEMENT_AT(TRANSFORM(ARRAY('..call('GREATEST',values)..' - '..call('LEAST',values)..
    '), delta -> '..finite('delta')..'), 1)'
end

local function observed(args,first)
  local values={}
  for i=first or 1,#args do values[#values+1]='CAST('..args[i]..' AS DOUBLE)' end
  return 'ARRAY_COMPACT(ARRAY('..table.concat(values,', ')..'))'
end

function M.functions.CHOOSEN(a)
  local k='TRY_CAST('..a[1]..' AS INT)'
  return 'CASE WHEN '..k..' <> 0 THEN TRY_ELEMENT_AT(ARRAY('..
    table.concat(numeric_values(a),', ',2)..'), '..k..') END'
end
function M.functions.ORDINAL(a)
  local k='TRY_CAST('..a[1]..' AS INT)'
  return 'CASE WHEN '..k..' > 0 THEN GET(SORT_ARRAY(ARRAY('..
    table.concat(numeric_values(a),', ',2)..')), '..k..' - 1) END'
end
for _,name in ipairs{'WHICHC','WHICHN'} do
  M.functions[name]=function(a)
    local v=numeric_values(a)
    if name=='WHICHC' then
      for i,x in ipairs(a) do v[i]="NULLIF(RTRIM("..x.."), '')" end
    end
    return 'ARRAY_POSITION(ARRAY('..table.concat(v,', ',2)..'), '..v[1]..')'
  end
end

local function quantile(p)
  -- SAS definition 5 averages adjacent values at interior integer ranks.
  return 'ELEMENT_AT(TRANSFORM(ARRAY(('..p..') * SIZE(v) / 100D), h -> CASE '..
    'WHEN h = 0 THEN GET(v, 0) WHEN h = SIZE(v) THEN GET(v, SIZE(v)-1) '..
    'WHEN h = FLOOR(h) THEN GET(v, INT(h)-1)/2D + GET(v, INT(h))/2D '..
    'ELSE GET(v, INT(h)) END), 1)'
end
local function on_values(values,expr)
  return 'ELEMENT_AT(TRANSFORM(ARRAY('..values..'), v -> CASE WHEN SIZE(v)>0 THEN '..expr..' END), 1)'
end
function M.functions.PCTL(a)
  return 'CASE WHEN '..a[1]..' BETWEEN 0 AND 100 THEN '..
    on_values('ARRAY_SORT('..observed(a,2)..')',quantile(a[1]))..' END'
end
function M.functions.IQR(a)
  return on_values('ARRAY_SORT('..observed(a)..')',quantile('75D')..' - '..quantile('25D'))
end
function M.functions.USS(a)
  return on_values(observed(a),'AGGREGATE(v, 0D, (s,x) -> s+x*x)')
end
for name,expr in pairs{GEOMEAN='EXP(AGGREGATE(v, 0D, (s,x) -> s+LN(x))/SIZE(v))',
    HARMEAN='SIZE(v)/AGGREGATE(v, 0D, (s,x) -> s+1D/x)'} do
  M.functions[name]=function(a)
    return on_values(observed(a),'CASE WHEN ARRAY_MIN(v)<0 THEN NULL WHEN ARRAY_MIN(v)=0 THEN 0D ELSE '..expr..' END')
  end
end

local function moment(args,finish)
  -- Welford's sample variance avoids subtracting two large sums of squares.
  return 'AGGREGATE('..observed(args)..", NAMED_STRUCT('n', 0, 'avg', 0D, 'm2', 0D), "..
    "(s, x) -> NAMED_STRUCT('n', s.n + 1, 'avg', s.avg + (x - s.avg) / (s.n + 1), "..
    "'m2', s.m2 + (x - s.avg) * (x - (s.avg + (x - s.avg) / (s.n + 1)))), "..
    's -> '..finish..')'
end
function M.functions.VAR(args)
  return moment(args,'CASE WHEN s.n > 1 THEN s.m2 / (s.n - 1) END')
end
function M.functions.CSS(args)
  return moment(args,'CASE WHEN s.n > 0 THEN s.m2 END')
end
function M.functions.CV(args)
  return moment(args,'CASE WHEN s.n > 1 AND s.avg <> 0 THEN 100D * SQRT(s.m2 / (s.n - 1)) / s.avg END')
end
function M.functions.STD(args) return 'SQRT('..M.functions.VAR(args)..')' end

function M.functions.MEDIAN(args)
  local lo='GET(v, (SIZE(v) - 1) DIV 2)'
  local hi='GET(v, SIZE(v) DIV 2)'
  return 'ELEMENT_AT(TRANSFORM(ARRAY(ARRAY_SORT('..observed(args)..')), v -> CASE WHEN '..
    lo..' = '..hi..' THEN '..lo..' ELSE '..lo..' / 2D + '..hi..' / 2D END), 1)'
end

for name,asc in pairs{LARGEST='FALSE',SMALLEST='TRUE'} do
  M.functions[name]=function(args)
    local k='CAST('..args[1]..' AS DOUBLE)'
    return 'CASE WHEN '..k..' BETWEEN 1 AND '..(#args-1)..' AND '..k..' = FLOOR('..k..
      ') THEN GET(SORT_ARRAY('..observed(args,2)..', '..asc..'), CAST('..k..' AS INT) - 1) END'
  end
end

local function numeric_result(name,args)
  if name=='MIN' or name=='MAX' or name=='COALESCE' then
    local semantic_kind
    for _,arg in ipairs(args) do
      if arg.kind~='missing' then
        local candidate=arg.type.semantic_kind
        if not candidate or semantic_kind and semantic_kind~=candidate then return numeric end
        semantic_kind=candidate
      end
    end
    if semantic_kind then return {kind='numeric',semantic_kind=semantic_kind,representation='sas'} end
  end
  return numeric
end

function M.resolve(node,name,arguments,resolve,reject,in_sql)
  if ({SMALLEST=true,LARGEST=true,CHOOSEN=true,ORDINAL=true,WHICHC=true,WHICHN=true,PCTL=true})[name] and #arguments<2 then
    reject(node,'FUNC-ARITY',name..' requires a selector and at least one value')
  end
  if #arguments==0 then
    local code=not in_sql and name=='NMISS' and 'FUNC-ROWWISE' or 'FUNC-ARITY'
    reject(node,code,name..' requires at least one argument')
  end
  if node.distinct then reject(node,'FUNC-QUANTIFIER','DISTINCT requires a PROC SQL aggregate') end
  local args={}
  local required=(name=='COALESCEC' or name=='WHICHC') and 'character' or 'numeric'
  local infer=in_sql and name=='COALESCE'
  local inferred
  for i,argument in ipairs(arguments) do
    if argument.kind=='Star' then reject(argument,'FUNC-ARITY',name..' requires value arguments') end
    if argument.kind~='NullLiteral' then
      args[i]=resolve(argument)
      inferred=inferred or args[i].type.kind
    end
  end
  if infer and inferred then required=inferred end
  local width=1
  for i,argument in ipairs(arguments) do
    local arg=args[i]
    if not arg then
      local typ=required=='character' and {kind='character',length=1} or numeric
      arg={kind='missing',type=typ,missing_kind='.',span=argument.span,null_represents_ordinary_missing=true}
      args[i]=arg
    end
    local kind=arg.type.kind
    if (kind~='character' and kind~='numeric') or (name~='CMISS' and kind~=required) then
      local expected=name=='CMISS' and 'numeric or character arguments' or ('SAS '..required..' arguments')
      if infer then expected='arguments of the same SAS numeric or character type' end
      reject(argument,'FUNC-TYPE',name..' requires '..expected)
    end
    width=math.max(width,arg.type.length or 1)
  end
  local typ=numeric_result(name,args)
  if name~='WHICHC' and name~='CMISS' and required=='character' then
    typ={kind='character',length=name=='COALESCEC' and coalescec_length or width}
  end
  return {kind='call',function_id=name,args=args,type=typ,span=node.span,function_kind='rowwise',
    resolved_signature={sql_buffer=in_sql and name=='COALESCEC'},semantics={replay_safe=true}}
end

return M
