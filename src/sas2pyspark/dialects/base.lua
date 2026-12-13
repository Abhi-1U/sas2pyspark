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

--- SQL surface contract for sas2pyspark. This module never interprets SAS source.
--- Methods return (sql, nil) on success or (nil, Diagnostic) on failure.
--- ctas() returns an array of SQL statements on success, including for one statement.
--- @module sas2pyspark.dialects.base
local Base = {}
Base.__index = Base

local unpack_ = table.unpack or unpack
local function copy(t)
  local out = {}
  for k, v in pairs(t or {}) do out[k] = type(v) == 'table' and copy(v) or v end
  return out
end

local DEFAULT_CAPABILITIES = {
  full_outer_join = false,
  native_pivot = false,
  qualify = false,
  nulls_first_last = false,
  ctas_form = 'unsupported', -- 'create_table_as' | 'select_into' | 'unsupported'
  recursive_cte = false,
  regex = false,
  regex_flavor = 'none',
  string_search = 'position',
  string_concat = 'ansi_operator',
  date_arithmetic = 'unsupported',
  date_diff = 'unsupported',
  pagination = 'unsupported',
  limit_top = 'unsupported',
  empty_string_is_null = false,
  safe_empty_string_roundtrip = true,
  sql_nulls_order = 'unknown', -- 'low' | 'high' | 'unknown'
  supported_functions = {},
  hazards = {},
}
Base.DEFAULT_CAPABILITIES = DEFAULT_CAPABILITIES

local function diagnostic(code, operation, explanation)
  return {
    code = code or 'DIA-001', severity = 'error',
    message = 'Dialect operation ' .. tostring(operation) .. ': ' .. tostring(explanation),
    notes = {}, hints = {},
  }
end
Base.diagnostic = diagnostic

local function unsupported(operation, reason)
  return nil, diagnostic('DIA-001', operation, reason or 'not supported by this dialect')
end

local function validate_sql_fragment(value, label)
  if type(value) ~= 'string' or value == '' then
    return nil, diagnostic('DIA-002', label, 'expected a nonempty SQL fragment from the IR emitter')
  end
  return value
end

local function fragments(args, label, minimum)
  if type(args) ~= 'table' or #args < (minimum or 1) then
    return nil, diagnostic('DIA-002', label, 'expected an array of SQL fragments')
  end
  for i, v in ipairs(args) do
    local _, err = validate_sql_fragment(v, label .. '[' .. i .. ']')
    if err then return nil, err end
  end
  return args
end

local function integer(value, label, min)
  if type(value) ~= 'number' or value ~= math.floor(value)
    or value == math.huge or value == -math.huge or value < min then
    return nil, diagnostic('DIA-002', label, 'expected an integer >= ' .. min)
  end
  return value
end

--- @class SQLDialect
--- @field name string
--- @field capabilities table
--- @field notes string[]
--- @field identifier_quote string
--- @field identifier_quote_end string

--- @param opts? table
--- @return SQLDialect
function Base.new(opts)
  opts = opts or {}
  local self = setmetatable({}, Base)
  self.name = opts.name or 'base'
  self.capabilities = copy(DEFAULT_CAPABILITIES)
  for k, v in pairs(opts.capabilities or {}) do
    self.capabilities[k] = type(v) == 'table' and copy(v) or v
  end
  self.notes = copy(opts.notes or {})
  self.identifier_quote = opts.identifier_quote or '"'
  self.identifier_quote_end = opts.identifier_quote_end or self.identifier_quote
  return self
end

--- Capability lookup is the only interface semantic analysis should need.
--- Unknown capabilities are false rather than inferred from dialect name.
function Base:has_capability(key)
  return self.capabilities[key] or false
end

--- Capability values may be booleans or enums; callers can compare enum values.
function Base:capability(key)
  return self.capabilities[key]
end

function Base:quote_ident(name)
  if type(name) ~= 'string' or name == '' or name:find('\0', 1, true) then
    return nil, diagnostic('DIA-002', 'quote_ident', 'expected nonempty identifier without NUL')
  end
  local open_quote, close_quote = self.identifier_quote, self.identifier_quote_end
  if type(open_quote) ~= 'string' or open_quote == ''
    or type(close_quote) ~= 'string' or close_quote == '' then
    return nil, diagnostic('DIA-002', 'quote_ident', 'invalid identifier quote configuration')
  end
  return open_quote .. name:gsub(close_quote, close_quote .. close_quote) .. close_quote
end

function Base:string_literal(value)
  if type(value) ~= 'string' then
    return nil, diagnostic('DIA-002', 'string_literal', 'expected semantic string value')
  end
  if value:find('\0', 1, true) then
    return unsupported('string_literal', 'NUL encoding is dialect-specific')
  end
  if value == '' and self.capabilities.empty_string_is_null then
    return unsupported('string_literal', 'empty string would change meaning to NULL')
  end
  return "'" .. value:gsub("'", "''") .. "'"
end

--- Only explicitly typed, standard scalar types have defaults. In particular,
--- unannotated SAS numeric data must not be silently coerced into an SQL type.
function Base:render_type(semantic_type)
  if type(semantic_type) ~= 'table' then
    return nil, diagnostic('DIA-002', 'render_type', 'expected a semantic type descriptor')
  end
  local kind = semantic_type.kind
  if kind == 'integer' then return 'INTEGER' end
  if kind == 'date' then return 'DATE' end
  if kind == 'time' then return 'TIME' end
  if kind == 'datetime' or kind == 'timestamp' then return 'TIMESTAMP' end
  if kind == 'character' or kind == 'varchar' then
    local length, err = integer(semantic_type.length, 'render_type.length', 1)
    if err then return nil, err end
    return 'VARCHAR(' .. length .. ')'
  end
  if kind == 'decimal' then
    local precision, err = integer(semantic_type.precision, 'render_type.precision', 1)
    if err then return nil, err end
    local scale = semantic_type.scale or 0
    local _, serr = integer(scale, 'render_type.scale', 0)
    if serr then return nil, serr end
    if scale > precision then
      return nil, diagnostic('DIA-002', 'render_type', 'scale cannot exceed precision')
    end
    return ('DECIMAL(%d,%d)'):format(precision, scale)
  end
  return unsupported('render_type', 'type ' .. tostring(kind) .. ' requires dialect mapping')
end

function Base:concat(args)
  local a, err = fragments(args, 'concat', 1)
  if err then return nil, err end
  if self.capabilities.string_concat ~= 'ansi_operator' then
    return unsupported('concat', 'ANSI concatenation operator not declared')
  end
  return '(' .. table.concat(a, ' || ') .. ')'
end

function Base:current_date() return 'CURRENT_DATE' end
function Base:current_timestamp() return 'CURRENT_TIMESTAMP' end

function Base:date_add(unit, amount_sql, date_sql)
  return unsupported('date_add', 'calendar interval arithmetic must be implemented by a concrete dialect')
end
function Base:date_diff(unit, start_sql, end_sql)
  return unsupported('date_diff', 'date boundary semantics must be implemented by a concrete dialect')
end

function Base:substring(str, start, len)
  local _, err = validate_sql_fragment(str, 'substring.str')
  if err then return nil, err end
  _, err = validate_sql_fragment(start, 'substring.start')
  if err then return nil, err end
  if len ~= nil then
    _, err = validate_sql_fragment(len, 'substring.len')
    if err then return nil, err end
  end
  return 'SUBSTRING(' .. str .. ' FROM ' .. start .. (len and ' FOR ' .. len or '') .. ')'
end

function Base:position(substr, str)
  local _, err = validate_sql_fragment(substr, 'position.substr')
  if err then return nil, err end
  _, err = validate_sql_fragment(str, 'position.str')
  if err then return nil, err end
  if self.capabilities.string_search ~= 'position' then
    return unsupported('position', 'POSITION syntax not declared')
  end
  return 'POSITION(' .. substr .. ' IN ' .. str .. ')'
end

function Base:least(args)
  return unsupported('least', 'LEAST is not portable across all supported targets')
end
function Base:greatest(args)
  return unsupported('greatest', 'GREATEST is not portable across all supported targets')
end

function Base:cast(expr, sql_type)
  local _, err = validate_sql_fragment(expr, 'cast.expr')
  if err then return nil, err end
  -- sql_type is a *trusted rendered type*, not raw SAS input.
  _, err = validate_sql_fragment(sql_type, 'cast.sql_type')
  if err then return nil, err end
  return 'CAST(' .. expr .. ' AS ' .. sql_type .. ')'
end

--- Explicit API for dialects that use CTAS, SELECT INTO, or multi-step DDL.
--- Return a dense array of complete statements, never an unmarked string.
function Base:ctas(target, query, opts)
  return unsupported('ctas', 'CTAS/SELECT INTO syntax is not universally portable')
end

function Base:limit_clause(n, offset)
  return unsupported('limit_clause', 'LIMIT, TOP and OFFSET/FETCH are dialect-specific')
end

--- sas_missing_rule is an IR-derived descriptor (not inferred SAS semantics).
--- Only a verified mapping for ordinary NULL may use native NULLS FIRST/LAST.
function Base:nulls_order(direction, sas_missing_rule)
  if not self.capabilities.nulls_first_last then
    return unsupported('nulls_order', 'native NULLS FIRST/LAST unavailable')
  end
  if direction ~= 'ASC' and direction ~= 'DESC' then
    return nil, diagnostic('DIA-002', 'nulls_order', 'direction must be ASC or DESC')
  end
  if type(sas_missing_rule) ~= 'table' or sas_missing_rule.mode ~= 'sql_null'
    or (sas_missing_rule.nulls ~= 'first' and sas_missing_rule.nulls ~= 'last') then
    return unsupported('nulls_order', 'special/character SAS missing ordering needs a semantic sort-key transformation')
  end
  return sas_missing_rule.nulls == 'first' and 'NULLS FIRST' or 'NULLS LAST'
end

function Base:pivot(...)
  return unsupported('pivot', 'native pivot syntax must be supplied by a concrete dialect')
end

--- Convenient composition/subclass helper. Overrides are methods on the class;
--- each instance receives an independent capabilities table.
function Base.extend(name, overrides)
  local cls = {}
  for k, v in pairs(overrides or {}) do cls[k] = v end
  cls.__index = cls
  setmetatable(cls, { __index = Base })
  function cls.new(opts)
    opts = opts or {}
    local merged = copy(opts)
    merged.name = opts.name or name
    local obj = Base.new(merged)
    return setmetatable(obj, cls)
  end
  return cls
end

--- Registry is intentionally lazy: concrete modules can register themselves, or
--- be installed as lazy module names without requiring incomplete adapters.
local registry = {}
local builtin_modules = {
  postgres = 'sas2pyspark.dialects.postgres',
  postgresql = 'sas2pyspark.dialects.postgresql',
  sqlserver = 'sas2pyspark.dialects.sqlserver',
  oracle = 'sas2pyspark.dialects.oracle',
  snowflake = 'sas2pyspark.dialects.snowflake',
  pyspark = 'sas2pyspark.dialects.pyspark',
  spark = 'sas2pyspark.dialects.pyspark',
}

function Base.register(name, factory)
  if type(name) ~= 'string' or name == '' or type(factory) ~= 'function' then
    return nil, diagnostic('DIA-002', 'register', 'expected name and factory function')
  end
  registry[name] = factory
  return true
end

function Base.register_module(name, module_path)
  if type(name) ~= 'string' or name == '' or type(module_path) ~= 'string' or module_path == '' then
    return nil, diagnostic('DIA-002', 'register_module', 'expected name and Lua module path')
  end
  builtin_modules[name] = module_path
  return true
end

function Base.available()
  local names = {}
  local seen = {}
  for name in pairs(builtin_modules) do seen[name] = true end
  for name in pairs(registry) do seen[name] = true end
  for name in pairs(seen) do names[#names + 1] = name end
  table.sort(names)
  return names
end

function Base.create(name, opts)
  if name == nil or name == 'base' then return Base.new(opts) end
  local factory = registry[name]
  if not factory then
    local module_path = builtin_modules[name]
    if not module_path then
      return nil, diagnostic('DIA-003', 'create', 'unknown dialect ' .. tostring(name))
    end
    local ok, module = pcall(require, module_path)
    if not ok then
      return nil, diagnostic('DIA-003', 'create', 'dialect module ' .. module_path .. ' unavailable: ' .. tostring(module))
    end
    if type(module) ~= 'table' or type(module.new) ~= 'function' then
      return nil, diagnostic('DIA-003', 'create', 'dialect module must export new(opts)')
    end
    factory = function(options) return module.new(options) end
    registry[name] = factory
  end
  local result, err = factory(opts or {})
  if not result then return nil, err or diagnostic('DIA-003', 'create', 'factory returned no dialect') end
  return result
end

return Base
