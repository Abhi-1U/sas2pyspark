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

--- PostgreSQL SQL-surface adapter for sas2pyspark.
--- PostgreSQL 12+ is assumed (make_interval, FILTER, window functions).
--- Date arithmetic is a primitive: INTNX alignment, INTCK interval variants,
--- SAS epoch values and missing semantics remain in upstream semantic layers.
--- @module sas2pyspark.dialects.postgres
local Base = require('sas2pyspark.dialects.base')

local DEFAULTS = {
  full_outer_join = true,
  native_pivot = false, -- use conditional aggregation in lowering
  qualify = false,
  nulls_first_last = true,
  ctas_form = 'create_table_as',
  recursive_cte = true,
  regex = true,
  regex_flavor = 'postgres_posix',
  string_search = 'position',
  string_concat = 'ansi_operator',
  date_arithmetic = 'make_interval',
  date_diff = 'calendar_boundaries',
  pagination = 'limit_offset',
  limit_top = 'limit',
  empty_string_is_null = false,
  safe_empty_string_roundtrip = true,
  sql_nulls_order = 'high', -- PostgreSQL ASC defaults NULLS LAST
  supported_functions = {
    least = true, greatest = true, position = true, substring = true,
    make_interval = true, date_trunc = true, extract = true,
    filter = true, coalesce = true, nullif = true,
  },
  hazards = {
    ctas_order_not_persistent = true,
    sas_missing_not_sql_null = true,
    concat_null_propagates = true,
    least_greatest_ignore_nulls = true,
    sas_character_padding_requires_wrapper = true,
    timezone_affects_timestamptz_arithmetic = true,
  },
}

local Postgres = Base.extend('postgresql')

local function invalid(op, detail)
  return nil, Base.diagnostic('DIA-002', op, detail)
end

local function unsupported(op, detail)
  return nil, Base.diagnostic('DIA-001', op, detail)
end

local function valid_fragment(x, op)
  if type(x) ~= 'string' or x:match('^%s*$') then
    return nil, Base.diagnostic('DIA-002', op, 'expected nonempty SQL fragment from IR')
  end
  return true
end

local function valid_args(args, op)
  if type(args) ~= 'table' or #args == 0 then
    return nil, Base.diagnostic('DIA-002', op, 'expected nonempty array of SQL fragments')
  end
  for i, arg in ipairs(args) do
    local _, err = valid_fragment(arg, op .. '[' .. i .. ']')
    if err then return nil, err end
  end
  return true
end

local function integer(value, op, minimum)
  if type(value) ~= 'number' or value ~= math.floor(value)
    or value == math.huge or value == -math.huge or value < minimum then
    return nil, Base.diagnostic('DIA-002', op, 'expected integer >= ' .. minimum)
  end
  return true
end

--- @param opts? table
--- @return SQLDialect
function Postgres.new(opts)
  opts = opts or {}
  local merged = {}
  for k, v in pairs(opts) do merged[k] = v end
  merged.name = 'postgresql'
  merged.identifier_quote = '"'
  merged.identifier_quote_end = '"'
  merged.capabilities = {}
  for k, v in pairs(DEFAULTS) do merged.capabilities[k] = v end
  -- The advertised capabilities must reflect implemented SQL, not caller guesses.
  -- Unknown extension flags can still be supplied by embedding applications.
  for k, v in pairs(opts.capabilities or {}) do
    if DEFAULTS[k] == nil then merged.capabilities[k] = v end
  end
  merged.notes = {
    'PostgreSQL 12+; requires no extensions.',
    'CTAS ORDER BY does not guarantee subsequent scan order: persist an explicit sequence key.',
    'date_add returns SQL date/timestamp + interval; caller chooses final cast.',
    'date_diff counts calendar DATE boundaries for day/month/quarter/year (INTCK discrete-like); not elapsed durations.',
    'SAS INTNX alignment, week boundaries, timezone policy, NULL/missing, and concat wrappers belong upstream.',
    'PostgreSQL LEAST/GREATEST ignore NULL operands, unlike strict NULL propagation.',
  }
  for _, note in ipairs(opts.notes or {}) do merged.notes[#merged.notes + 1] = note end
  return setmetatable(Base.new(merged), Postgres)
end

function Postgres:render_type(t)
  if type(t) ~= 'table' then return invalid('render_type', 'expected semantic type descriptor') end
  local kind = t.kind
  if kind == 'numeric' or kind == 'float' or kind == 'double' then
    return 'DOUBLE PRECISION' -- standard SAS numeric representation
  elseif kind == 'text' then
    return 'TEXT'
  elseif kind == 'boolean' then
    return 'BOOLEAN'
  elseif kind == 'decimal' then
    local ok, err = integer(t.precision, 'render_type.precision', 1)
    if not ok then return nil, err end
    if t.precision > 1000 then return invalid('render_type', 'PostgreSQL numeric precision cannot exceed 1000') end
    local scale = t.scale or 0
    ok, err = integer(scale, 'render_type.scale', 0)
    if not ok then return nil, err end
    if scale > t.precision then return invalid('render_type', 'scale cannot exceed precision') end
    return ('NUMERIC(%d,%d)'):format(t.precision, scale)
  end
  return Base.render_type(self, t)
end

function Postgres:least(args)
  local ok, err = valid_args(args, 'least')
  if not ok then return nil, err end
  return 'LEAST(' .. table.concat(args, ', ') .. ')'
end

function Postgres:greatest(args)
  local ok, err = valid_args(args, 'greatest')
  if not ok then return nil, err end
  return 'GREATEST(' .. table.concat(args, ', ') .. ')'
end

local ADD_UNITS = {
  day = 'days', week = 'weeks', month = 'months', quarter = 'months',
  year = 'years', hour = 'hours', minute = 'mins', second = 'secs',
}

--- A PostgreSQL interval expression, not a complete SAS INTNX translation.
--- The IR must supply numeric amount SQL; month/quarter/year amounts must be
--- integral and validation upstream must enforce that when not statically known.
function Postgres:date_add(unit, amount_sql, date_sql)
  local field = ADD_UNITS[unit]
  if not field then return unsupported('date_add', 'unsupported interval unit ' .. tostring(unit)) end
  local ok, err = valid_fragment(amount_sql, 'date_add.amount')
  if not ok then return nil, err end
  ok, err = valid_fragment(date_sql, 'date_add.date')
  if not ok then return nil, err end
  local amount = '(' .. amount_sql .. ')'
  if unit == 'quarter' then amount = '(' .. amount_sql .. ') * 3' end
  -- Integral calendar units; fractional seconds may be passed for seconds.
  local typed = field == 'secs' and '(' .. amount .. ')::double precision'
    or '(' .. amount .. ')::integer'
  return '((' .. date_sql .. ') + make_interval(' .. field .. ' => ' .. typed .. '))'
end

--- Count calendar boundaries using DATE components, not elapsed seconds.
--- Week/INTCK continuous semantics are deliberately not inferred here.
function Postgres:date_diff(unit, start_sql, end_sql)
  local supported = { day = true, month = true, quarter = true, year = true }
  if not supported[unit] then
    return unsupported('date_diff', 'unit ' .. tostring(unit) .. ' requires SAS interval semantics or an explicit strategy')
  end
  local ok, err = valid_fragment(start_sql, 'date_diff.start')
  if not ok then return nil, err end
  ok, err = valid_fragment(end_sql, 'date_diff.end')
  if not ok then return nil, err end
  local a, b = '(' .. start_sql .. ')::date', '(' .. end_sql .. ')::date'
  if unit == 'day' then return '(' .. b .. ' - ' .. a .. ')' end
  local function yr(x) return '(EXTRACT(YEAR FROM ' .. x .. ')::integer)' end
  local function mo(x) return '(EXTRACT(MONTH FROM ' .. x .. ')::integer)' end
  if unit == 'year' then return '(' .. yr(b) .. ' - ' .. yr(a) .. ')' end
  if unit == 'month' then
    return '((' .. yr(b) .. ' - ' .. yr(a) .. ') * 12 + (' .. mo(b) .. ' - ' .. mo(a) .. '))'
  end
  local function q(x) return '(((' .. mo(x) .. ' - 1) / 3)::integer)' end
  return '((' .. yr(b) .. ' - ' .. yr(a) .. ') * 4 + (' .. q(b) .. ' - ' .. q(a) .. '))'
end

--- `target` is an IR-rendered, quoted (possibly schema-qualified) identifier.
--- `query` is an IR-rendered SELECT/WITH query, not raw SAS source.
function Postgres:ctas(target, query, opts)
  if opts ~= nil and type(opts) ~= 'table' then
    return invalid('ctas.opts', 'expected options table')
  end
  opts = opts or {}
  local ok, err = valid_fragment(target, 'ctas.target')
  if not ok then return nil, err end
  ok, err = valid_fragment(query, 'ctas.query')
  if not ok then return nil, err end
  if opts.temporary and opts.unlogged then
    return invalid('ctas', 'TEMPORARY and UNLOGGED cannot both be requested')
  end
  if opts.if_not_exists or opts.replace then
    return unsupported('ctas', 'IF NOT EXISTS / OR REPLACE are not supported by PostgreSQL CTAS')
  end
  local prefix = opts.temporary and 'CREATE TEMPORARY TABLE '
    or opts.unlogged and 'CREATE UNLOGGED TABLE ' or 'CREATE TABLE '
  local tail = opts.with_no_data and ' WITH NO DATA' or ''
  return { prefix .. target .. ' AS ' .. query .. tail }
end

function Postgres:limit_clause(n, offset)
  local ok, err = integer(n, 'limit_clause.limit', 0)
  if not ok then return nil, err end
  if offset ~= nil then
    ok, err = integer(offset, 'limit_clause.offset', 0)
    if not ok then return nil, err end
  end
  return 'LIMIT ' .. tostring(n) .. (offset and ' OFFSET ' .. tostring(offset) or '')
end

-- Native pivot deliberately unimplemented; Base:pivot supplies DIA-001.
-- Base:concat preserves native NULL propagation; callers handle SAS blank/nulls.
-- Base:nulls_order accepts only an IR-verified ordinary SQL NULL policy.

-- Allow both project spelling (`postgres`) and registry spelling (`postgresql`).
Base.register('postgres', Postgres.new)
Base.register('postgresql', Postgres.new)

return Postgres
