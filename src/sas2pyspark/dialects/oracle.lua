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

--- Oracle SQL surface adapter for the sas2pyspark SQL-neutral IR.
--- Does not infer SAS semantics; semantic validation must inspect capabilities.
--- @module sas2pyspark.dialects.oracle
local Base = require('sas2pyspark.dialects.base')
local Oracle = Base.extend('oracle')

local function fail(operation, reason, code)
  return nil, Base.diagnostic(code or 'DIA-001', operation, reason)
end
local function fragment(value, label)
  if type(value) ~= 'string' or value == '' or value:find('\0', 1, true) then
    return fail(label, 'expected a nonempty, NUL-free SQL fragment supplied by the IR emitter', 'DIA-002')
  end
  return value
end
local function whole(value, label, min)
  if type(value) ~= 'number' or value ~= value or value == math.huge
    or value == -math.huge or value ~= math.floor(value) or value < min then
    return fail(label, 'expected integer >= ' .. tostring(min), 'DIA-002')
  end
  return value
end
local function version(value)
  if value == nil then return 19, 0 end -- conservative supported default: Oracle 19c
  if type(value) == 'number' then
    if value ~= math.floor(value) or value < 1 then return nil end
    return value, 0
  end
  if type(value) ~= 'string' then return nil end
  local major, minor = value:match('^(%d+)%.(%d+)')
  if not major then major = value:match('^(%d+)%s*[cCgG]?$'); minor = '0' end
  if not major or tonumber(major) < 1 then return nil end
  return tonumber(major), tonumber(minor)
end
local function check_parts(parts, operation)
  if type(parts) ~= 'table' or #parts == 0 then
    return fail(operation, 'expected a nonempty array', 'DIA-002')
  end
  for i, item in ipairs(parts) do
    local _, err = fragment(item, operation .. '[' .. i .. ']')
    if err then return nil, err end
  end
  return parts
end

--- @param opts? table { version? = '19c'|'12.1'|19|..., capabilities? = table }
--- @return SQLDialect|nil, Diagnostic|nil
function Oracle.new(opts)
  opts = opts or {}
  local major, minor = version(opts.version or opts.oracle_version)
  if not major then return fail('new', 'invalid Oracle version', 'DIA-002') end
  local fetch = major > 12 or (major == 12 and minor >= 1)
  local boolean = major >= 23
  local defaults = {
    full_outer_join = true,
    native_pivot = true, -- fixed IN list only; NOT dynamic pivot
    dynamic_pivot = false,
    qualify = major >= 23,
    nulls_first_last = true,
    ctas_form = 'create_table_as',
    recursive_cte = false, -- Oracle recursive subquery factoring differs from WITH RECURSIVE
    regex = true,
    regex_flavor = 'oracle',
    string_search = 'instr',
    string_concat = 'ansi_operator',
    date_arithmetic = 'oracle_date',
    date_diff = 'oracle_date_subtraction',
    pagination = fetch and 'offset_fetch' or 'unsupported',
    limit_top = fetch and 'fetch_first' or 'unsupported',
    offset_fetch = fetch,
    boolean_column = boolean,
    empty_string_is_null = true,
    safe_empty_string_roundtrip = false,
    sql_nulls_order = 'high',
    supported_functions = { ADD_MONTHS = true, MONTHS_BETWEEN = true,
      NVL = true, COALESCE = true, INSTR = true, SUBSTR = true },
    hazards = {
      empty_string = 'Oracle SQL converts zero-length character strings to NULL; SAS character missing/blank semantics require explicit validation',
      date = 'Oracle DATE contains a time component; DATE subtraction returns fractional days; ADD_MONTHS has end-of-month rules',
      boolean = boolean and 'Oracle BOOLEAN columns are version-specific; SAS truthiness still requires explicit predicates'
        or 'SQL BOOLEAN columns unavailable; emit predicates rather than BOOLEAN-valued expressions',
      pivot = 'Native PIVOT requires statically enumerated output values/columns',
    },
  }
  local merged = {}
  for k, v in pairs(opts) do merged[k] = v end
  merged.name = 'oracle'
  merged.identifier_quote = '"'
  merged.identifier_quote_end = '"'
  merged.capabilities = defaults
  -- Overrides can disable facilities, but must not erase fundamental Oracle hazards.
  for k, v in pairs(opts.capabilities or {}) do
    if k ~= 'empty_string_is_null' and k ~= 'safe_empty_string_roundtrip'
      and k ~= 'dynamic_pivot' and k ~= 'hazards' and k ~= 'boolean_column'
      and k ~= 'offset_fetch' then
      defaults[k] = v
    end
  end
  if not fetch then
    defaults.pagination, defaults.limit_top, defaults.offset_fetch = 'unsupported', 'unsupported', false
  end
  merged.notes = {
    'Oracle SQL treats empty strings as NULL; validation must check SAS character and blank semantics.',
    'DATE arithmetic assumes DATE operands; timestamp and SAS INTCK/INTNX semantics require separate lowering.',
    'PIVOT supports only a fixed, explicit IN list.',
  }
  local obj = Base.new(merged)
  return setmetatable(obj, Oracle)
end

function Oracle:render_type(t)
  if type(t) ~= 'table' then return fail('render_type', 'expected semantic type descriptor', 'DIA-002') end
  local k = t.kind
  if k == 'double' then return 'BINARY_DOUBLE' end
  if k == 'integer' then return 'NUMBER(10,0)' end
  if k == 'date' then return 'DATE' end
  if k == 'datetime' or k == 'timestamp' then return 'TIMESTAMP' end
  if k == 'time' then return fail('render_type', 'Oracle has no standalone TIME SQL type; specify a policy for time-of-day values') end
  if k == 'boolean' then
    if self:capability('boolean_column') then return 'BOOLEAN' end
    return fail('render_type', 'BOOLEAN columns require Oracle 23c or later')
  end
  if k == 'character' or k == 'varchar' then
    local n, err = whole(t.length, 'render_type.length', 1)
    if err then return nil, err end
    if n > 4000 then return fail('render_type', 'VARCHAR2 length > 4000 needs explicit MAX_STRING_SIZE/byte semantics') end
    return 'VARCHAR2(' .. n .. ' CHAR)'
  end
  if k == 'decimal' then
    local p, err = whole(t.precision, 'render_type.precision', 1)
    if err then return nil, err end
    local s; s, err = whole(t.scale or 0, 'render_type.scale', 0)
    if err then return nil, err end
    if p > 38 or s > p then return fail('render_type', 'Oracle NUMBER precision must be <= 38 and scale <= precision') end
    return ('NUMBER(%d,%d)'):format(p, s)
  end
  return fail('render_type', 'unsupported Oracle semantic type: ' .. tostring(k))
end

function Oracle:substring(str, start, len)
  local _, err = fragment(str, 'substring.str'); if err then return nil, err end
  _, err = fragment(start, 'substring.start'); if err then return nil, err end
  if len ~= nil then
    _, err = fragment(len, 'substring.len'); if err then return nil, err end
  end
  return 'SUBSTR(' .. str .. ', ' .. start .. (len and ', ' .. len or '') .. ')'
end
function Oracle:position(substr, str)
  local _, err = fragment(substr, 'position.substr'); if err then return nil, err end
  _, err = fragment(str, 'position.str'); if err then return nil, err end
  return 'INSTR(' .. str .. ', ' .. substr .. ')'
end
function Oracle:least(args)
  local _, err = check_parts(args, 'least'); if err then return nil, err end
  return 'LEAST(' .. table.concat(args, ', ') .. ')'
end
function Oracle:greatest(args)
  local _, err = check_parts(args, 'greatest'); if err then return nil, err end
  return 'GREATEST(' .. table.concat(args, ', ') .. ')'
end

--- Oracle DATE operands only. Month/year boundary semantics are not SAS INTNX.
function Oracle:date_add(unit, amount_sql, date_sql)
  local _, err = fragment(amount_sql, 'date_add.amount'); if err then return nil, err end
  _, err = fragment(date_sql, 'date_add.date'); if err then return nil, err end
  unit = type(unit) == 'string' and unit:lower() or unit
  if unit == 'month' then return 'ADD_MONTHS(' .. date_sql .. ', ' .. amount_sql .. ')' end
  if unit == 'year' then return 'ADD_MONTHS(' .. date_sql .. ', (12 * (' .. amount_sql .. ')))' end
  if unit == 'day' then return '(' .. date_sql .. ' + (' .. amount_sql .. '))' end
  return fail('date_add', 'unit ' .. tostring(unit) .. ' requires timestamp/interval metadata or SAS interval lowering')
end

--- DATE - DATE yields elapsed days, potentially fractional. Not SAS INTCK boundaries.
function Oracle:date_diff(unit, start_sql, end_sql)
  local _, err = fragment(start_sql, 'date_diff.start'); if err then return nil, err end
  _, err = fragment(end_sql, 'date_diff.end'); if err then return nil, err end
  unit = type(unit) == 'string' and unit:lower() or unit
  if unit == 'day' then return '(' .. end_sql .. ' - ' .. start_sql .. ')' end
  return fail('date_diff', 'unit ' .. tostring(unit) .. ' cannot promise SAS INTCK or elapsed calendar semantics without an explicit policy')
end

-- Input target is a trusted IR table name path, NOT a raw SAS identifier.
-- target may be a quoted SQL name string or {schema=..., name=...}.
function Oracle:ctas(target, query, opts)
  local q, err = fragment(query, 'ctas.query'); if err then return nil, err end
  local name
  if type(target) == 'table' then
    name, err = self:quote_ident(target.name)
    if err then return nil, err end
    if target.schema ~= nil then
      local schema; schema, err = self:quote_ident(target.schema)
      if err then return nil, err end
      name = schema .. '.' .. name
    end
  else
    name, err = fragment(target, 'ctas.target'); if err then return nil, err end
  end
  if opts and opts.if_not_exists then
    return fail('ctas', 'CREATE TABLE IF NOT EXISTS is not portable to supported Oracle versions')
  end
  return { 'CREATE TABLE ' .. name .. ' AS ' .. q }
end

--- Clause appended to SELECT after ORDER BY; versions <12.1 require a query rewrite.
function Oracle:limit_clause(n, offset)
  local _, err = whole(n, 'limit_clause.n', 0); if err then return nil, err end
  if offset ~= nil then
    _, err = whole(offset, 'limit_clause.offset', 0); if err then return nil, err end
  end
  if not self:capability('offset_fetch') then
    return fail('limit_clause', 'Oracle < 12.1 requires ROWNUM/ROW_NUMBER query restructuring; a suffix clause is unsafe')
  end
  if offset and offset > 0 then
    return ('OFFSET %d ROWS FETCH NEXT %d ROWS ONLY'):format(offset, n)
  end
  return ('FETCH FIRST %d ROWS ONLY'):format(n)
end

--- Expects IR-emitted trusted SQL fragments, never SAS source fragments.
--- spec = {source='...', aggregates={'SUM("X") AS "TOTAL"'},
---         for_column='"CATEGORY"', in_values={"'A' AS \"A\"", ...}}
--- Native static PIVOT only; dynamic column discovery is a semantic-layer task.
function Oracle:pivot(spec)
  if type(spec) ~= 'table' then return fail('pivot', 'expected structured static pivot descriptor', 'DIA-002') end
  if spec.dynamic then return fail('pivot', 'dynamic pivot columns cannot be resolved by this adapter') end
  local _, err = fragment(spec.source, 'pivot.source'); if err then return nil, err end
  _, err = fragment(spec.for_column, 'pivot.for_column'); if err then return nil, err end
  _, err = check_parts(spec.aggregates, 'pivot.aggregates'); if err then return nil, err end
  _, err = check_parts(spec.in_values, 'pivot.in_values'); if err then return nil, err end
  return spec.source .. ' PIVOT (' .. table.concat(spec.aggregates, ', ')
    .. ' FOR ' .. spec.for_column .. ' IN (' .. table.concat(spec.in_values, ', ') .. '))'
end

return Oracle
