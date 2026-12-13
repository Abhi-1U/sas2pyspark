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

--- Microsoft SQL Server SQL-surface adapter for already analyzed SQL-neutral IR.
--- No SAS syntax or interval alignment is inferred here.
--- @module sas2pyspark.dialects.sqlserver
local Base = require('sas2pyspark.dialects.base')

local SqlServer = Base.extend('sqlserver')

local function failure(code, op, reason)
  return nil, Base.diagnostic(code, op, reason)
end

local function fragment(x, label)
  if type(x) ~= 'string' or x:match('^%s*$') then
    return failure('DIA-002', label, 'expected a nonempty trusted SQL fragment')
  end
  return x
end

local function integer(x, label, minimum)
  if type(x) ~= 'number' or x ~= x or x == math.huge or x == -math.huge
     or x ~= math.floor(x) or x < minimum then
    return failure('DIA-002', label, 'expected integer >= ' .. minimum)
  end
  return x
end

local units = {
  year = 'year', yy = 'year', yyyy = 'year',
  quarter = 'quarter', qq = 'quarter', q = 'quarter',
  month = 'month', mm = 'month', m = 'month',
  day = 'day', dd = 'day', d = 'day', dayofyear = 'dayofyear', dy = 'dayofyear',
  week = 'week', wk = 'week', ww = 'week',
  hour = 'hour', hh = 'hour', minute = 'minute', mi = 'minute', n = 'minute',
  second = 'second', ss = 'second', s = 'second',
  millisecond = 'millisecond', ms = 'millisecond',
  microsecond = 'microsecond', mcs = 'microsecond',
  nanosecond = 'nanosecond', ns = 'nanosecond',
}

--- SqlServer uses [brackets], independent of QUOTED_IDENTIFIER session settings.
--- Escaping ] is inherited from Base.quote_ident, which doubles the closing delimiter.
function SqlServer.new(opts)
  opts = opts or {}
  local obj = Base.new({
    name = 'sqlserver', identifier_quote = '[', identifier_quote_end = ']',
    notes = {
      'Use bracket quoting; schema-qualified names are quoted component-by-component.',
      'DATEADD and DATEDIFF are SQL Server primitives, not SAS INTNX/INTCK conversions.',
      'DATEDIFF counts datepart boundaries, not elapsed whole intervals.',
      'SELECT INTO may infer unsuitable types/nullability; use explicit schema when required.',
      'ORDER BY must be rendered by the IR emitter before OFFSET/FETCH.',
      'String inputs and their null/blank behavior must be resolved by the character layer.',
      'PIVOT requires a pre-aggregated, typed source and explicit output columns.',
    },
    capabilities = {
      full_outer_join = true, native_pivot = true, qualify = false,
      nulls_first_last = false, ctas_form = 'select_into', recursive_cte = true,
      regex = false, regex_flavor = 'none', string_search = 'charindex',
      string_concat = 'explicit', date_arithmetic = 'dateadd', date_diff = 'datediff_boundary',
      pagination = 'offset_fetch', limit_top = 'top',
      empty_string_is_null = false, safe_empty_string_roundtrip = true,
      sql_nulls_order = 'low',
      supported_functions = { 'DATEADD', 'DATEDIFF', 'GETDATE', 'CURRENT_TIMESTAMP',
        'CONCAT', 'SUBSTRING', 'CHARINDEX', 'ROW_NUMBER', 'PIVOT' },
      hazards = { 'datediff_boundary_crossings', 'concat_null_coercion',
        'select_into_inferred_schema', 'offset_requires_order_by', 'nonportable_null_ordering' },
    },
  })
  -- Capabilities are not made mutable by caller-provided overrides: they reflect the server.
  return setmetatable(obj, SqlServer)
end

--- Split a logical multipart name, NOT a SQL fragment; each component is quoted.
--- Structured {schema='dbo',name='target'} is preferred. Supports database too.
function SqlServer:quote_table(target)
  local parts = {}
  if type(target) == 'string' then
    if target == '' or target:find('[%[%]"\'%;%s]') or target:find('%.%.') then
      return failure('DIA-002', 'quote_table', 'use an unquoted dotted logical name or structured target')
    end
    for piece in target:gmatch('[^.]+') do parts[#parts + 1] = piece end
    if #parts < 1 or #parts > 3 or target:sub(-1) == '.' then
      return failure('DIA-002', 'quote_table', 'expected one to three name components')
    end
  elseif type(target) == 'table' then
    if target.database ~= nil then parts[#parts + 1] = target.database end
    if target.schema ~= nil then parts[#parts + 1] = target.schema end
    parts[#parts + 1] = target.name
  else
    return failure('DIA-002', 'quote_table', 'expected logical table name or descriptor')
  end
  local quoted = {}
  for i, part in ipairs(parts) do
    local q, err = self:quote_ident(part)
    if err then return nil, err end
    quoted[i] = q
  end
  return table.concat(quoted, '.')
end

function SqlServer:current_date()
  return 'CONVERT(date, GETDATE())'
end

function SqlServer:current_timestamp()
  return 'CURRENT_TIMESTAMP'
end

function SqlServer:date_add(unit, amount_sql, date_sql)
  local u = type(unit) == 'string' and units[unit:lower()] or nil
  if not u then return failure('DIA-001', 'date_add', 'unsupported SQL Server datepart') end
  local _, err = fragment(amount_sql, 'date_add.amount')
  if err then return nil, err end
  _, err = fragment(date_sql, 'date_add.date')
  if err then return nil, err end
  return ('DATEADD(%s, %s, %s)'):format(u, amount_sql, date_sql)
end

function SqlServer:date_diff(unit, start_sql, end_sql)
  local u = type(unit) == 'string' and units[unit:lower()] or nil
  if not u then return failure('DIA-001', 'date_diff', 'unsupported SQL Server datepart') end
  local _, err = fragment(start_sql, 'date_diff.start')
  if err then return nil, err end
  _, err = fragment(end_sql, 'date_diff.end')
  if err then return nil, err end
  return ('DATEDIFF(%s, %s, %s)'):format(u, start_sql, end_sql)
end

function SqlServer:render_type(typ)
  if type(typ) ~= 'table' then return failure('DIA-002', 'render_type', 'expected type descriptor') end
  local kind = typ.kind
  if kind == 'datetime' or kind == 'timestamp' then return 'DATETIME2(7)' end
  if kind == 'boolean' then return 'BIT' end
  if kind == 'integer' then return 'INT' end
  if kind == 'float' or kind == 'double' then return 'FLOAT(53)' end
  if kind == 'character' or kind == 'varchar' then
    local n, err = integer(typ.length, 'render_type.length', 1)
    if err then return nil, err end
    if n > 8000 then return failure('DIA-001', 'render_type', 'VARCHAR length > 8000 needs an explicit MAX policy') end
    return ('VARCHAR(%d)'):format(n)
  end
  if kind == 'nvarchar' then
    local n, err = integer(typ.length, 'render_type.length', 1)
    if err then return nil, err end
    if n > 4000 then return failure('DIA-001', 'render_type', 'NVARCHAR length > 4000 needs an explicit MAX policy') end
    return ('NVARCHAR(%d)'):format(n)
  end
  if kind == 'decimal' and type(typ.precision) == 'number' and typ.precision > 38 then
    return failure('DIA-001', 'render_type', 'SQL Server DECIMAL precision exceeds 38')
  end
  return Base.render_type(self, typ)
end

--- opts.null_policy must be 'propagate' or 'empty'; operands_are_strings must
--- be proven by semantic analysis to prevent SQL Server CONCAT implicit coercion.
--- CONCAT converts SQL NULL to empty string; CASE restores NULL propagation.
function SqlServer:concat(args, opts)
  if type(args) ~= 'table' or #args == 0 then
    return failure('DIA-002', 'concat', 'expected nonempty array of SQL expressions')
  end
  for i, arg in ipairs(args) do
    local _, err = fragment(arg, 'concat[' .. i .. ']')
    if err then return nil, err end
  end
  if type(opts) ~= 'table' or opts.operands_are_strings ~= true
     or (opts.null_policy ~= 'empty' and opts.null_policy ~= 'propagate') then
    return failure('DIA-001', 'concat', 'character layer must prove string operands and choose null_policy')
  end
  local expr = 'CONCAT(' .. table.concat(args, ', ') .. ')'
  if opts.null_policy == 'empty' then return expr end
  local conditions = {}
  for _, arg in ipairs(args) do conditions[#conditions + 1] = '(' .. arg .. ') IS NULL' end
  return '(CASE WHEN ' .. table.concat(conditions, ' OR ') .. ' THEN NULL ELSE ' .. expr .. ' END)'
end

function SqlServer:substring(str, start, len)
  for label, value in pairs({str = str, start = start}) do
    local _, err = fragment(value, 'substring.' .. label)
    if err then return nil, err end
  end
  if len == nil then
    return failure('DIA-001', 'substring', 'SQL Server SUBSTRING requires a length; semantic layer must provide one')
  end
  local _, err = fragment(len, 'substring.len')
  if err then return nil, err end
  return ('SUBSTRING(%s, %s, %s)'):format(str, start, len)
end

function SqlServer:position(substr, str)
  local _, err = fragment(substr, 'position.substr')
  if err then return nil, err end
  _, err = fragment(str, 'position.str')
  if err then return nil, err end
  return ('CHARINDEX(%s, %s)'):format(substr, str)
end

--- Scan only structural SQL tokens produced by the trusted SQL emitter.
--- SQL string scanning is intentionally NOT a general T-SQL parser.
local function top_tokens(sql)
  local out, depth, i, n = {}, 0, 1, #sql
  while i <= n do
    local c, nextc = sql:sub(i, i), sql:sub(i + 1, i + 1)
    if c == "'" or c == '"' or c == '[' then
      local closing = (c == '[') and ']' or c
      i = i + 1
      local closed = false
      while i <= n do
        if sql:sub(i, i) == closing then
          if sql:sub(i + 1, i + 1) == closing then i = i + 2
          else i = i + 1; closed = true; break end
        else i = i + 1 end
      end
      if not closed then return nil, 'unterminated SQL quote' end
    elseif c == '-' and nextc == '-' then
      i = i + 2
      while i <= n and sql:sub(i, i) ~= '\n' do i = i + 1 end
    elseif c == '/' and nextc == '*' then
      i = i + 2
      local nesting = 1
      while i <= n and nesting > 0 do
        local a, b = sql:sub(i, i), sql:sub(i + 1, i + 1)
        if a == '/' and b == '*' then nesting = nesting + 1; i = i + 2
        elseif a == '*' and b == '/' then nesting = nesting - 1; i = i + 2
        else i = i + 1 end
      end
      if nesting > 0 then return nil, 'unterminated SQL comment' end
    elseif c == '(' then depth = depth + 1; i = i + 1
    elseif c == ')' then
      depth = depth - 1
      if depth < 0 then return nil, 'unbalanced SQL parentheses' end
      i = i + 1
    elseif c == ';' and depth == 0 then
      out[#out + 1] = { word = ';', first = i, last = i }
      i = i + 1
    elseif c:match('[%a_]') then
      local j = i + 1
      while j <= n and sql:sub(j, j):match('[%w_@$#]') do j = j + 1 end
      if depth == 0 then
        out[#out + 1] = {word = sql:sub(i, j - 1):upper(), first = i, last = j - 1}
      end
      i = j
    else i = i + 1 end
  end
  if depth ~= 0 then return nil, 'unbalanced SQL parentheses' end
  return out
end

--- SQL Server needs SELECT ... INTO target FROM ..., not CTAS wrapping.
--- query is a complete SQL SELECT emitted from structured IR, not SAS input.
--- opts.columns = {{name='x',type={kind='integer'},nullable=false}, ...}
--- uses explicit CREATE TABLE + INSERT to enforce a schema.
function SqlServer:ctas(target, query, opts)
  local quoted, err = self:quote_table(target)
  if err then return nil, err end
  return self:ctas_quoted(quoted, query, opts)
end

function SqlServer:ctas_quoted(q, query, opts)
  opts = opts or {}
  local _, err = fragment(query, 'ctas.query')
  if err then return nil, err end
  local tokens, scan_err = top_tokens(query)
  if not tokens then return failure('DIA-002', 'ctas', scan_err) end
  -- A trailing semicolon is acceptable; multiple statements are not.
  local trailing = tokens[#tokens]
  if trailing and trailing.word == ';' then
    query = query:sub(1, trailing.first - 1) .. query:sub(trailing.last + 1)
    tokens[#tokens] = nil
  end
  for _, token in ipairs(tokens) do
    if token.word == ';' then return failure('DIA-001', 'ctas', 'query must be one SELECT statement') end
  end
  local select_token, from_token
  for _, token in ipairs(tokens) do
    if not select_token and token.word == 'SELECT' then select_token = token
    elseif select_token then
      if token.word == 'INTO' then
        return failure('DIA-001', 'ctas', 'source SELECT already contains INTO')
      elseif token.word == 'UNION' or token.word == 'EXCEPT' or token.word == 'INTERSECT' then
        return failure('DIA-001', 'ctas', 'set operation requires an explicit schema/IR rewrite')
      elseif token.word == 'FROM' and not from_token then from_token = token end
    end
  end
  if not select_token or not tokens[1] or (tokens[1].word ~= 'SELECT' and (tokens[1].word ~= 'WITH' or opts.columns)) then
    return failure('DIA-001', 'ctas', 'SELECT INTO only supports a top-level SELECT; materialize CTEs separately')
  end
  if opts.columns ~= nil then
    if type(opts.columns) ~= 'table' or #opts.columns == 0 then
      return failure('DIA-002', 'ctas.columns', 'expected nonempty column descriptors')
    end
    local defs, names = {}, {}
    for i, col in ipairs(opts.columns) do
      if type(col) ~= 'table' then return failure('DIA-002', 'ctas.columns', 'invalid column descriptor') end
      local name, e = self:quote_ident(col.name)
      if e then return nil, e end
      local dtype
      dtype, e = self:render_type(col.type)
      if e then return nil, e end
      if col.nullable ~= nil and type(col.nullable) ~= 'boolean' then
        return failure('DIA-002', 'ctas.columns', 'nullable must be boolean when specified')
      end
      defs[i] = name .. ' ' .. dtype .. (col.nullable == false and ' NOT NULL' or ' NULL')
      names[i] = name
    end
    return {
      'CREATE TABLE ' .. q .. ' (' .. table.concat(defs, ', ') .. ')',
      'INSERT INTO ' .. q .. ' (' .. table.concat(names, ', ') .. ') ' .. query,
    }
  end
  local insert_at = from_token and from_token.first or (#query + 1)
  local prefix, suffix = query:sub(1, insert_at - 1), query:sub(insert_at)
  if not from_token and prefix:match('%s+$') == nil then prefix = prefix .. ' ' end
  return {prefix .. 'INTO ' .. q .. (from_token and ' ' or '') .. suffix}
end

--- Returns a placement descriptor, not an unmarked suffix string.
--- With offset omitted, TOP goes immediately after SELECT [ALL|DISTINCT].
--- With offset present, OFFSET/FETCH goes after an explicitly emitted ORDER BY.
function SqlServer:limit_clause(n, offset)
  if n == nil and offset == nil then return failure('DIA-002', 'limit_clause', 'limit and offset both absent') end
  if n ~= nil then
    local _, err = integer(n, 'limit_clause.limit', 0)
    if err then return nil, err end
  end
  if offset ~= nil then
    local _, err = integer(offset, 'limit_clause.offset', 0)
    if err then return nil, err end
    local clause = ('OFFSET %d ROWS'):format(offset)
    if n ~= nil then clause = clause .. (' FETCH NEXT %d ROWS ONLY'):format(n) end
    return { placement = 'after_order_by', sql = clause, requires_order_by = true }
  end
  return { placement = 'after_select', sql = ('TOP (%d)'):format(n), requires_order_by = false }
end

--- SQL Server NULL sorts low (ASC first, DESC last). Any other SQL-NULL
--- ordering must be implemented through a CASE sort key, not NULLS FIRST/LAST.
--- Special SAS missing classes are not represented by this helper.
function SqlServer:order_by_nulls(expr, direction, rule)
  local _, err = fragment(expr, 'order_by_nulls.expr')
  if err then return nil, err end
  if direction ~= 'ASC' and direction ~= 'DESC' then
    return failure('DIA-002', 'order_by_nulls', 'direction must be ASC or DESC')
  end
  if type(rule) ~= 'table' or rule.mode ~= 'sql_null'
     or (rule.nulls ~= 'first' and rule.nulls ~= 'last') then
    return failure('DIA-001', 'order_by_nulls', 'requires proven ordinary SQL NULL ordering')
  end
  local null_rank = rule.nulls == 'first' and 0 or 1
  local other_rank = 1 - null_rank
  return ('CASE WHEN %s IS NULL THEN %d ELSE %d END ASC, %s %s')
    :format(expr, null_rank, other_rank, expr, direction)
end

--- PIVOT source has been emitted and checked by IR; pivot column identifiers
--- correspond to values in the source, as required by T-SQL IN ([x],[y]).
--- {source_sql, aggregate='SUM', value_sql, for_sql, columns={'A','B'}, alias='p'}.
function SqlServer:pivot(spec)
  if type(spec) ~= 'table' then return failure('DIA-002', 'pivot', 'expected pivot descriptor') end
  for _, key in ipairs({'source_sql', 'value_sql', 'for_sql'}) do
    local _, err = fragment(spec[key], 'pivot.' .. key)
    if err then return nil, err end
  end
  local allowed = {SUM=true, COUNT=true, AVG=true, MIN=true, MAX=true}
  local agg = type(spec.aggregate) == 'string' and spec.aggregate:upper() or ''
  if not allowed[agg] then return failure('DIA-001', 'pivot', 'aggregate not supported by native PIVOT') end
  if type(spec.columns) ~= 'table' or #spec.columns == 0 then
    return failure('DIA-002', 'pivot', 'expected explicit nonempty pivot column names')
  end
  local columns = {}
  for i, name in ipairs(spec.columns) do
    local quoted, err = self:quote_ident(name)
    if err then return nil, err end
    columns[i] = quoted
  end
  local alias, err = self:quote_ident(spec.alias or 'pivot_result')
  if err then return nil, err end
  local source_alias, e = self:quote_ident(spec.source_alias or 'pivot_source')
  if e then return nil, e end
  return ('(%s) AS %s PIVOT (%s(%s) FOR %s IN (%s)) AS %s')
    :format(spec.source_sql, source_alias, agg, spec.value_sql,
      spec.for_sql, table.concat(columns, ', '), alias)
end

return SqlServer
