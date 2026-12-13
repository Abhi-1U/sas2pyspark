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

--- Snowflake SQL surface adapter. Input fragments originate only from a validated IR emitter.
--- This adapter never interprets SAS source or decides whether native rewrites are equivalent.
--- @module sas2pyspark.dialects.snowflake
local Base = require('sas2pyspark.dialects.base')
local Snowflake = Base.extend('snowflake')

local function invalid(op, reason)
  return nil, Base.diagnostic('DIA-002', op, reason)
end
local function not_safe(op, reason)
  return nil, Base.diagnostic('DIA-004', op, reason)
end
local function fragment(s, op)
  if type(s) ~= 'string' or s == '' then
    return nil, Base.diagnostic('DIA-002', op, 'expected a nonempty IR SQL fragment')
  end
  return s
end
local function nonnegative_int(n, op)
  if type(n) ~= 'number' or n ~= math.floor(n) or n < 0 or n == math.huge then
    return nil, Base.diagnostic('DIA-002', op, 'expected a nonnegative integer')
  end
  return n
end
local function positive_int(n, op)
  local _, err = nonnegative_int(n, op)
  if err then return nil, err end
  if n == 0 then return invalid(op, 'expected a positive integer') end
  return n
end

local CAPABILITIES = {
  full_outer_join = true, native_pivot = true, qualify = true,
  nulls_first_last = true, ctas_form = 'create_table_as', recursive_cte = true,
  regex = true, regex_flavor = 'snowflake', string_search = 'position',
  string_concat = 'ansi_operator', date_arithmetic = 'dateadd',
  date_diff = 'datediff', pagination = 'limit_offset', limit_top = 'limit',
  empty_string_is_null = false, safe_empty_string_roundtrip = true,
  sql_nulls_order = 'unknown', -- DEFAULT_NULL_ORDERING is session-dependent
  supported_functions = {
    'CURRENT_DATE', 'CURRENT_TIMESTAMP', 'DATEADD', 'DATEDIFF',
    'SUBSTR', 'POSITION', 'CONCAT', 'ROW_NUMBER', 'RANK', 'DENSE_RANK',
  },
  hazards = {
    'Unquoted names fold to uppercase; quoted names preserve case.',
    'NULL default ordering depends on Snowflake session parameters.',
    'DATEDIFF counts date-part boundaries; it does not implement SAS INTCK automatically.',
    'DATEADD month and sub-day units can affect returned type; semantic validation required.',
    'Dynamic PIVOT columns are not statically predictable.',
    'Native QUALIFY and PIVOT require compiler-proven IR equivalence.',
  },
}
local NOTES = {
  'SAS numeric is usually an IEEE floating-point quantity; use FLOAT only with an explicit semantic mapping.',
  'NUMBER(p,s) is an exact decimal with precision <= 38 and scale <= 37; never infer decimal from an unannotated SAS numeric.',
  'VARCHAR(n) is a maximum length, not SAS blank-padded fixed-width character semantics.',
  'DATE is a calendar date, TIME is time-of-day; TIMESTAMP_NTZ stores wall-clock timestamp without a zone.',
  'TIMESTAMP_LTZ/TZ should be selected explicitly when timezone semantics are known.',
  'SAS special numeric missings and character blanks need upstream semantic representations.',
}

--- @param opts? table {identifier_policy='always'|'safe_unquoted',
---   enable_native_qualify=false, enable_native_pivot=false}
function Snowflake.new(opts)
  opts = opts or {}
  local self = Base.new({name='snowflake', capabilities=CAPABILITIES, notes=NOTES})
  setmetatable(self, Snowflake)
  -- Keep flags independent of *availability* of the Snowflake feature.
  self.enable_native_qualify = opts.enable_native_qualify == true
  self.enable_native_pivot = opts.enable_native_pivot == true
  self.identifier_policy = opts.identifier_policy or 'always'
  return self
end

--- Accepts an Identifier or a final SQL name string. Identifiers are one-part
--- names: qualified paths must be quoted one component at a time by the emitter.
--- For Identifier tables, source quoted=true uses raw spelling; otherwise use
--- IR-resolved raw/key as given, never silently uppercase a quoted name.
function Snowflake:quote_ident(name)
  if type(name) == 'table' then
    name = name.quoted and name.raw or (name.raw or name.key)
  end
  if type(name) ~= 'string' or name == '' or name:find('\0', 1, true) then
    return invalid('quote_ident', 'expected nonempty name without NUL')
  end
  if self.identifier_policy == 'safe_unquoted' then
    -- Deliberately conservative: no keyword list is assumed complete.
    -- Only generated alphanumeric uppercase identifiers beginning with a letter
    -- are eligible; the emitter must prove they are not reserved before opting in.
    -- In particular, ALL natural/source names still use double quotes by default.
    if self.allow_unquoted_generated == true and name:match('^[A-Z][A-Z0-9_]*$') then
      return name
    end
  elseif self.identifier_policy ~= 'always' then
    return invalid('quote_ident', 'unsupported identifier_policy')
  end
  return '"' .. name:gsub('"', '""') .. '"'
end

--- Quote a multipart schema/table reference without treating dots as name characters.
--- Caller must supply already-separated components, never split raw SAS names on '.'.
function Snowflake:quote_path(parts)
  if type(parts) ~= 'table' or #parts == 0 then
    return invalid('quote_path', 'expected a nonempty array of identifier components')
  end
  local rendered = {}
  for i, part in ipairs(parts) do
    local value, err = self:quote_ident(part)
    if err then return nil, err end
    rendered[i] = value
  end
  return table.concat(rendered, '.')
end

function Snowflake:render_type(t)
  if type(t) ~= 'table' then return invalid('render_type', 'expected semantic type descriptor') end
  local k = t.kind
  if k == 'sas_numeric' or k == 'numeric' then
    -- Explicit floating-point interpretation only. Do not silently turn SAS
    -- doubles into exact NUMBER(38,0) values.
    if t.representation == 'float64' then return 'FLOAT' end
    return not_safe('render_type', 'SAS numeric needs representation=float64 or an explicit exact numeric type')
  end
  if k == 'float' or k == 'double' or k == 'float64' then return 'FLOAT' end
  if k == 'integer' then return 'NUMBER(38,0)' end
  if k == 'boolean' then return 'BOOLEAN' end
  if k == 'date' then return 'DATE' end
  if k == 'time' then return 'TIME' end
  if k == 'timestamp' or k == 'datetime' then
    local zone = t.timezone or 'none'
    if zone == 'none' then return 'TIMESTAMP_NTZ' end
    if zone == 'local' then return 'TIMESTAMP_LTZ' end
    if zone == 'offset' then return 'TIMESTAMP_TZ' end
    return invalid('render_type', 'timezone must be none, local, or offset')
  end
  if k == 'character' or k == 'varchar' or k == 'text' then
    if t.length == nil then
      if k == 'text' then return 'VARCHAR' end
      return not_safe('render_type', 'character length requires an explicit source attribute')
    end
    local n, err = positive_int(t.length, 'render_type.length')
    if err then return nil, err end
    if n > 16777216 then return invalid('render_type', 'VARCHAR length exceeds Snowflake maximum') end
    return ('VARCHAR(%d)'):format(n)
  end
  if k == 'decimal' or k == 'number' then
    local p, err = positive_int(t.precision, 'render_type.precision')
    if err then return nil, err end
    local s = t.scale or 0
    _, err = nonnegative_int(s, 'render_type.scale')
    if err then return nil, err end
    if p > 38 or s > 37 or s > p then
      return invalid('render_type', 'NUMBER requires precision <= 38, scale <= 37 and scale <= precision')
    end
    return ('NUMBER(%d,%d)'):format(p, s)
  end
  return Base.render_type(self, t)
end

function Snowflake:current_date() return 'CURRENT_DATE()' end
function Snowflake:current_timestamp() return 'CURRENT_TIMESTAMP()' end

local UNIT = {
  year='year', years='year', quarter='quarter', quarters='quarter',
  month='month', months='month', week='week', weeks='week',
  day='day', days='day', hour='hour', hours='hour',
  minute='minute', minutes='minute', second='second', seconds='second',
  millisecond='millisecond', milliseconds='millisecond',
  microsecond='microsecond', microseconds='microsecond',
  nanosecond='nanosecond', nanoseconds='nanosecond',
}
local function unit(u, op)
  if type(u) ~= 'string' or not UNIT[u:lower()] then
    return invalid(op, 'unsupported Snowflake date/time part (must come from semantic IR)')
  end
  return UNIT[u:lower()]
end
function Snowflake:date_add(part, amount_sql, date_sql)
  local u, err = unit(part, 'date_add')
  if err then return nil, err end
  _, err = fragment(amount_sql, 'date_add.amount')
  if err then return nil, err end
  _, err = fragment(date_sql, 'date_add.date')
  if err then return nil, err end
  return ('DATEADD(%s, %s, %s)'):format(u, amount_sql, date_sql)
end
function Snowflake:date_diff(part, start_sql, end_sql)
  local u, err = unit(part, 'date_diff')
  if err then return nil, err end
  _, err = fragment(start_sql, 'date_diff.start')
  if err then return nil, err end
  _, err = fragment(end_sql, 'date_diff.end')
  if err then return nil, err end
  return ('DATEDIFF(%s, %s, %s)'):format(u, start_sql, end_sql)
end
function Snowflake:substring(str, start, len)
  local _, err = fragment(str, 'substring.str')
  if err then return nil, err end
  _, err = fragment(start, 'substring.start')
  if err then return nil, err end
  if len ~= nil then
    local _, err = fragment(len, 'substring.len')
    if err then return nil, err end
  end
  return 'SUBSTR(' .. str .. ', ' .. start .. (len and ', ' .. len or '') .. ')'
end

--- SQL || propagates NULL: the IR must handle SAS CAT/CATS/CATT/CATX rules separately.
function Snowflake:concat(args)
  return Base.concat(self, args)
end

--- target: trusted qualified identifier SQL from quote_path/quote_ident.
--- opts: {temporary=true | transient=true, or_replace=true | if_not_exists=true}
--- Exactly one statement per base dialect contract.
function Snowflake:ctas(target, query, opts)
  opts = opts or {}
  if type(opts) ~= 'table' then return invalid('ctas', 'opts must be a table') end
  local _, err = fragment(target, 'ctas.target')
  if err then return nil, err end
  _, err = fragment(query, 'ctas.query')
  if err then return nil, err end
  if opts.temporary and opts.transient then return invalid('ctas', 'temporary and transient are mutually exclusive') end
  if opts.or_replace and opts.if_not_exists then return invalid('ctas', 'OR REPLACE and IF NOT EXISTS are mutually exclusive') end
  local sql = 'CREATE ' .. (opts.or_replace and 'OR REPLACE ' or '')
    .. (opts.temporary and 'TEMPORARY ' or opts.transient and 'TRANSIENT ' or '')
    .. 'TABLE ' .. (opts.if_not_exists and 'IF NOT EXISTS ' or '')
    .. target .. ' AS ' .. query
  return {sql}
end
function Snowflake:limit_clause(n, offset)
  local _, err = nonnegative_int(n, 'limit_clause.limit')
  if err then return nil, err end
  if offset ~= nil then
    _, err = nonnegative_int(offset, 'limit_clause.offset')
    if err then return nil, err end
  end
  return 'LIMIT ' .. n .. (offset and (' OFFSET ' .. offset) or '')
end

--- Return only a clause suffix. Never choose SQL NULL ordering from SAS rule
--- unless semantic IR explicitly proves the collapsed SQL-NULL mapping.
function Snowflake:nulls_order(direction, rule)
  return Base.nulls_order(self, direction, rule)
end

--- Optional surface rewrite. Caller attaches this clause to an appropriate
--- SELECT query only after it proves window/CTE rewrite equivalence.
function Snowflake:qualify(predicate_sql)
  if not self.enable_native_qualify then
    return not_safe('qualify', 'native QUALIFY is opt-in; prefer portable CTE output')
  end
  local _, err = fragment(predicate_sql, 'qualify.predicate')
  if err then return nil, err end
  return 'QUALIFY ' .. predicate_sql
end

--- Native PIVOT is deliberately static: an explicit value list with compiler-
--- resolved aliases is needed for stable output columns. Input is pre-rendered
--- SQL fragments, not raw SAS values. No dynamic ANY/subquery pivot support.
--- pivot({source_sql, aggregate='SUM'|'COUNT'|'MIN'|'MAX'|'AVG',
---   value_sql, pivot_column_sql, values={{sql="'A'", alias='A'}, ...},
---   aggregate_alias?, default_on_null_sql?})
--- Returns a FROM-table expression, suitable for `FROM <result>`.
local AGGREGATES = { SUM=true, COUNT=true, MIN=true, MAX=true, AVG=true }
function Snowflake:pivot(spec)
  if not self.enable_native_pivot then
    return not_safe('pivot', 'native PIVOT is opt-in; prefer conditional aggregation')
  end
  if type(spec) ~= 'table' then return invalid('pivot', 'expected a static pivot descriptor') end
  local agg = type(spec.aggregate) == 'string' and spec.aggregate:upper() or ''
  if not AGGREGATES[agg] then return not_safe('pivot', 'aggregate not supported by native Snowflake PIVOT') end
  for _, key in ipairs({'source_sql', 'value_sql', 'pivot_column_sql'}) do
    local _, err = fragment(spec[key], 'pivot.' .. key)
    if err then return nil, err end
  end
  if type(spec.values) ~= 'table' or #spec.values == 0 then
    return not_safe('pivot', 'requires known static pivot values/columns')
  end
  local values, seen = {}, {}
  for i, v in ipairs(spec.values) do
    if type(v) ~= 'table' then return invalid('pivot', 'pivot value must be a descriptor') end
    local _, err = fragment(v.sql, 'pivot.values[' .. i .. '].sql')
    if err then return nil, err end
    if type(v.alias) ~= 'string' or v.alias == '' then
      return not_safe('pivot', 'every pivot value requires a compiler-resolved output alias')
    end
    if seen[v.alias] then return invalid('pivot', 'duplicate pivot output alias') end
    seen[v.alias] = true
    local quoted
    quoted, err = self:quote_ident(v.alias)
    if err then return nil, err end
    values[#values+1] = v.sql .. ' AS ' .. quoted
  end
  local suffix = ''
  if spec.aggregate_alias ~= nil then
    local quoted, err = self:quote_ident(spec.aggregate_alias)
    if err then return nil, err end
    suffix = ' AS ' .. quoted
  end
  local default = ''
  if spec.default_on_null_sql ~= nil then
    local _, err = fragment(spec.default_on_null_sql, 'pivot.default_on_null_sql')
    if err then return nil, err end
    default = ' DEFAULT ON NULL (' .. spec.default_on_null_sql .. ')'
  end
  return spec.source_sql .. ' PIVOT (' .. agg .. '(' .. spec.value_sql .. ')' .. suffix
    .. ' FOR ' .. spec.pivot_column_sql .. ' IN (' .. table.concat(values, ', ') .. ')'
    .. default .. ')'
end

return Snowflake
