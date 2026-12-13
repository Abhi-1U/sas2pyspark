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

--- SQL-neutral SAS storage types, semantic refinements and expression inference.
--- AST adapter: kind/tag/node_type; children: left/right, operand, args,
--- test/condition + then_expr/else_expr (or consequent/alternate).
--- env: normalized-name -> Type or {type=Type}; opts.functions[name] can
--- provide a function returning (type, conversions, diagnostics), or
--- {resolve=function(args, node, opts) ... end}.
--- Annotations are indexed by original AST table identities, never written on AST.
local T = {}

local function freeze(t)
  return setmetatable(t, {
    __newindex = function() error('SAS Type is immutable', 2) end,
    __metatable = 'sas2pyspark.type'
  })
end
-- Canonical scalar constants. Fields are read-only by convention; Lua's
-- __newindex only protects new keys, so consumers must not mutate fields.
local function typ(kind, attrs)
  local data = { kind = kind, storage = (kind == 'character' and 'character'
    or kind == 'unknown' and 'unknown' or 'numeric') }
  for k, v in pairs(attrs or {}) do data[k] = v end
  return freeze(data)
end
T.NUMERIC = typ('numeric')
T.CHARACTER = typ('character')
T.DATE = typ('date')
T.TIME = typ('time')
T.DATETIME = typ('datetime')
T.BOOLEANISH = typ('booleanish')
T.UNKNOWN = typ('unknown')

local function kind(t)
  if type(t) == 'string' then return t:lower() end
  return type(t) == 'table' and (t.kind or t.storage) or 'unknown'
end
local function attrs_copy(t)
  local a = {}
  if type(t) == 'table' then
    for k,v in pairs(t) do if k ~= 'kind' and k ~= 'storage' then a[k] = v end end
  end
  return a
end
function T.character(length, attrs)
  if length ~= nil then assert(type(length) == 'number' and length > 0
    and length % 1 == 0, 'character length must be a positive integer') end
  local a = attrs_copy(attrs)
  a.length = length or a.length
  if a.fixed_length == nil then a.fixed_length = true end
  if a.blank_padded == nil then a.blank_padded = true end
  return typ('character', a)
end
function T.is_numeric(t)
  local k = kind(t)
  return k == 'numeric' or k == 'date' or k == 'time'
    or k == 'datetime' or k == 'booleanish'
end
function T.is_character(t) return kind(t) == 'character' end
local function is_unknown(t) return kind(t) == 'unknown' end
local function diag(code, message, node, severity)
  return {code = code, severity = severity or 'error', message = message,
    span = type(node) == 'table' and node.span or nil, notes = {}, hints = {}}
end
local function join(dst, src)
  for _, d in ipairs(src or {}) do dst[#dst+1] = d end
end
local function ktype(k)
  return ({numeric=T.NUMERIC, character=T.CHARACTER,
    date=T.DATE, time=T.TIME, datetime=T.DATETIME,
    booleanish=T.BOOLEANISH, unknown=T.UNKNOWN})[k] or T.UNKNOWN
end
function T.to_string(t)
  local k = kind(t)
  if k == 'character' and type(t) == 'table' and t.length then
    return 'character(' .. tostring(t.length) .. ')'
  end
  return k
end
--- Merge compatible branch types; no implicit cross-storage casts.
function T.unify(a, b, context)
  local ds = {}
  local ka, kb = kind(a), kind(b)
  if is_unknown(a) then return b or T.UNKNOWN, ds end
  if is_unknown(b) then return a or T.UNKNOWN, ds end
  if ka == 'character' and kb == 'character' then
    local la, lb = type(a) == 'table' and a.length, type(b) == 'table' and b.length
    local len = la and lb and math.max(la, lb) or nil
    return T.character(len, { fixed_length = true, blank_padded = true }), ds
  end
  if T.is_numeric(a) and T.is_numeric(b) then
    if ka == kb then return a, ds end
    if ka == 'numeric' or kb == 'numeric' or ka == 'booleanish' or kb == 'booleanish' then
      return T.NUMERIC, ds
    end
    ds[1] = diag('SEM-103', 'Incompatible date/time semantic refinements: '
      .. ka .. ' and ' .. kb, context)
    return T.UNKNOWN, ds
  end
  ds[1] = diag('SEM-101', 'Incompatible SAS storage types: '
    .. ka .. ' and ' .. kb, context)
  return T.UNKNOWN, ds
end

local function format_name(spec)
  if type(spec) == 'table' then spec = spec.name or spec.format or spec.raw end
  if type(spec) ~= 'string' then return nil end
  return spec:upper():gsub('^%s+', ''):gsub('%s+$', '')
end
function T.apply_format_hint(t, spec)
  if not T.is_numeric(t) then return t or T.UNKNOWN end
  local fmt = format_name(spec)
  if not fmt then return t end
  -- Explicit whitelist: formatting a number does not establish its epoch or
  -- unit unless the SAS format is recognizably date/time-oriented.
  local k
  if fmt:match('^DATETIME%d*%.') or fmt:match('^E8601DT') or fmt:match('^B8601DT')
     or fmt:match('^ANYDTDTM') or fmt:match('^NLDATM') then k = 'datetime'
  elseif fmt:match('^TIME%d*%.') or fmt:match('^TOD%d*%.')
     or fmt:match('^HHMM%d*%.') or fmt:match('^E8601TM') or fmt:match('^B8601TM') then k = 'time'
  elseif fmt:match('^DATE%d*%.') or fmt:match('^YYMMDD') or fmt:match('^MMDDYY')
     or fmt:match('^DDMMYY') or fmt:match('^MONYY') or fmt:match('^WORDDATE')
     or fmt:match('^E8601DA') or fmt:match('^B8601DA') or fmt:match('^ANYDTDTE') then k = 'date'
  end
  if not k then return t end
  local a = attrs_copy(t)
  a.format = spec
  a.refinement_source = 'format'
  return typ(k, a)
end

local function norm(s)
  if type(s) == 'table' then s = s.key or s.raw or s.name end
  return type(s) == 'string' and s:lower() or ''
end
local function nodekind(n) return norm(n.kind or n.tag or n.node_type) end
local function opnorm(v) return type(v) == 'string' and v:upper() or '' end
local function type_of_literal(n)
  local k = nodekind(n)
  local ltype = norm(n.literal_type or n.value_type or n.sas_type)
  if k == 'date_literal' or ltype == 'date' then return T.DATE end
  if k == 'time_literal' or ltype == 'time' then return T.TIME end
  if k == 'datetime_literal' or ltype == 'datetime' then return T.DATETIME end
  if k == 'missing' or k == 'missing_literal' then
    return (n.missing_kind == 'character' or n.storage == 'character')
      and T.CHARACTER or T.NUMERIC
  end
  if ltype == 'character' or ltype == 'string' or k == 'string' or k == 'string_literal'
    or k == 'character_literal' then return T.character(type(n.value) == 'string' and #n.value or nil) end
  if ltype == 'numeric' or ltype == 'number' or k == 'number' or k == 'numeric_literal' then return T.NUMERIC end
  if type(n.value) == 'number' then return T.NUMERIC end
  if type(n.value) == 'string' and (k == 'literal') then return T.character(#n.value) end
  return T.UNKNOWN
end
local function resolve_env(env, name)
  local entry = env[norm(name)]
  if not entry and env.resolve then entry = env:resolve(name) end
  if type(entry) == 'table' and entry.type then entry = entry.type end
  if type(entry) == 'string' then entry = ktype(entry:lower()) end
  return entry or T.UNKNOWN
end
local function expr_list(n) return n.args or n.arguments or {} end

function T.infer_expr(expr, env, opts)
  env, opts = env or {}, opts or {}
  local annotations, diagnostics = {}, {}
  local visiting = {}
  local function report(code, msg, n, severity)
    diagnostics[#diagnostics+1] = diag(code, msg, n, severity)
  end
  local infer
  local function conversion(n, direction, reason)
    local a = annotations[n]
    if not a then a = { type = T.UNKNOWN, conversions = {} }; annotations[n] = a end
    a.conversions[#a.conversions+1] = {to = direction, reason = reason, explicit = false}
    report('SEM-201', 'Implicit SAS conversion to ' .. direction .. ': ' .. reason, n, 'warning')
  end
  local function numeric_arg(child, t, context)
    if is_unknown(t) then return true end
    if T.is_numeric(t) then return true end
    if T.is_character(t) and opts.implicit_numeric_conversion ~= false then
      conversion(child, 'numeric', context)
      return true
    end
    report('SEM-102', 'Numeric argument required for ' .. context, child)
    return false
  end
  local function call(n)
    local args = expr_list(n)
    local at = {}
    for i, a in ipairs(args) do at[i] = infer(a) end
    local name = norm(n.name or n.function_name or n.identifier)
    local registry = opts.functions or opts.function_registry or {}
    local resolver = registry[name] or registry[name:upper()]
    if type(resolver) == 'table' then resolver = resolver.resolve end
    if not resolver and type(opts.function_resolver) == 'function' then
      resolver = function(types) return opts.function_resolver(name, types, n, opts) end
    end
    if resolver then
      local ok, r, extra, ds = pcall(resolver, at, n, opts)
      if not ok then
        report('SEM-302', 'Function resolver failed for ' .. name .. ': ' .. tostring(r), n)
        return T.UNKNOWN
      end
      join(diagnostics, ds)
      if type(extra) == 'table' then annotations[n].function_annotations = extra end
      return r or T.UNKNOWN
    end
    if name == 'sum' or name == 'mean' or name == 'min' or name == 'max' then
      for i, t in ipairs(at) do numeric_arg(args[i], t, name:upper()) end
      return T.NUMERIC
    elseif name == 'strip' or name == 'trim' or name == 'left' then
      if not T.is_character(at[1]) and not is_unknown(at[1]) then
        report('SEM-102', 'Character argument required for ' .. name:upper(), args[1] or n)
      end
      -- STRIP returns character; its declared maximum length follows input.
      return T.character(type(at[1]) == 'table' and at[1].length or nil)
    elseif name == 'date' or name == 'today' or name == 'mdy' or name == 'datepart' then
      return T.DATE
    elseif name == 'time' or name == 'timepart' or name == 'hms' then
      return T.TIME
    elseif name == 'datetime' or name == 'dhms' then
      return T.DATETIME
    elseif name == 'intck' then return T.NUMERIC
    elseif name == 'intnx' then
      -- INTNX can return datetime/time based on interval; otherwise do not guess.
      local interval = args[1] and args[1].value
      if type(interval) == 'string' then
        local x = interval:lower()
        if x:match('^dt') then return T.DATETIME end
        if x:match('^time') or x:match('^hour') or x:match('^minute') or x:match('^second') then
          return kind(at[2]) == 'datetime' and T.DATETIME or T.TIME
        end
        return T.DATE
      end
      report('SEM-303', 'Cannot infer INTNX result without a literal interval', n)
      return T.UNKNOWN
    end
    report('SEM-301', 'Unknown function signature: ' .. name, n)
    return T.UNKNOWN
  end
  infer = function(n)
    if type(n) ~= 'table' then return T.UNKNOWN end
    if annotations[n] and not visiting[n] then return annotations[n].type end
    if visiting[n] then
      report('SEM-399', 'Cyclic expression AST', n)
      return T.UNKNOWN
    end
    visiting[n] = true
    annotations[n] = {type = T.UNKNOWN, conversions = {}}
    local k = nodekind(n)
    local result = T.UNKNOWN
    if k == 'identifier' or k == 'variable' or k == 'variable_ref' or k == 'name' then
      result = resolve_env(env, n.name or n.identifier or n.key or n.value)
    elseif k == 'literal' or k:find('literal', 1, true) or k == 'number' or k == 'string'
      or k == 'missing' then
      result = type_of_literal(n)
      if k == 'missing' or k == 'missing_literal' then
        annotations[n].missing = {storage = result.storage, special = n.special or n.code}
      end
    elseif k == 'call' or k == 'function_call' or k == 'function' then
      result = call(n)
    elseif k == 'unary' or k == 'unary_expression' then
      local arg = n.operand or n.expr or n.argument
      local at = infer(arg)
      local op = opnorm(n.op or n.operator)
      if op == 'NOT' or op == '^' or op == '~' then result = T.BOOLEANISH
      elseif op == '+' or op == '-' then
        if numeric_arg(arg, at, 'unary ' .. op) then result = T.NUMERIC end
      else report('SEM-304', 'Unsupported unary operator: ' .. op, n) end
    elseif k == 'binary' or k == 'binary_expression' or k == 'binary_op' then
      local a, b = n.left, n.right
      local ta, tb = infer(a), infer(b)
      local op = opnorm(n.op or n.operator)
      if op == '||' or op == '!!' then
        if (T.is_character(ta) or is_unknown(ta))
           and (T.is_character(tb) or is_unknown(tb)) then
          local la, lb = ta.length, tb.length
          result = T.character(la and lb and la + lb or nil)
        else report('SEM-102', 'Concatenation requires character operands', n) end
      elseif op == '+' or op == '-' or op == '*' or op == '/' or op == '**' or op == '^' then
        local ok1, ok2 = numeric_arg(a, ta, op), numeric_arg(b, tb, op)
        if ok1 and ok2 then
          if is_unknown(ta) or is_unknown(tb) then result = T.UNKNOWN
          elseif (op == '+' or op == '-') and ((kind(ta) == 'date' and kind(tb) == 'numeric')
            or (op == '+' and kind(tb) == 'date' and kind(ta) == 'numeric')) then
            result = T.DATE
          elseif op == '-' and kind(ta) == 'date' and kind(tb) == 'date' then
            result = T.NUMERIC
          elseif (op == '+' or op == '-') and kind(ta) == 'datetime' and kind(tb) == 'numeric' then
            result = T.DATETIME
          else result = T.NUMERIC end
        end
      elseif op == '=' or op == '==' or op == 'EQ' or op == 'NE' or op == '^=' or op == '~='
        or op == '<>' or op == '<' or op == '>' or op == '<=' or op == '>='
        or op == 'LT' or op == 'GT' or op == 'LE' or op == 'GE' then
        if not (is_unknown(ta) or is_unknown(tb)) and
          (T.is_character(ta) ~= T.is_character(tb)) then
          if opts.implicit_comparison_conversion then
            conversion(T.is_character(ta) and a or b, 'numeric', 'mixed comparison')
          else report('SEM-104', 'Mixed character/numeric comparison requires explicit conversion policy', n) end
        end
        result = T.BOOLEANISH
      elseif op == 'AND' or op == 'OR' or op == '&' or op == '|' then
        numeric_arg(a, ta, op); numeric_arg(b, tb, op)
        result = T.BOOLEANISH
      else report('SEM-304', 'Unsupported binary operator: ' .. op, n) end
    elseif k == 'conditional' or k == 'if_expression' or k == 'case' or k == 'case_expression' then
      if n.test or n.condition then infer(n.test or n.condition) end
      local x = n.then_expr or n.consequent or n.if_true or n.then_branch
      local y = n.else_expr or n.alternate or n.if_false or n.else_branch
      local tx, ty = infer(x), infer(y)
      local ds
      result, ds = T.unify(tx, ty, n)
      join(diagnostics, ds)
    else report('SEM-305', 'Unsupported expression node: ' .. k, n) end
    annotations[n].type = result
    visiting[n] = nil
    return result
  end
  local result = infer(expr)
  return result, annotations, diagnostics
end
return T
