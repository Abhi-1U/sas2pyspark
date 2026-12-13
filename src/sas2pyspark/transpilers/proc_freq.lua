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

-- PROC FREQ SQL emitter. Input is a validated, SQL-neutral frequency IR, never SAS text.
-- Only dense (observed categories), unweighted one-/two-way tables are supported.
local F = {}

local function diagnostic(code, message, span)
  return {code=code, severity='error', message=message, span=span, notes={}, hints={}}
end
local function reject(ds, code, message, span)
  ds[#ds+1] = diagnostic(code, message, span)
end
local function name(v)
  if type(v) == 'string' then return v end
  if type(v) == 'table' then return v.raw or v.name end
end
local function identifier(v, ctx)
  local n = name(v)
  if type(n) ~= 'string' or n == '' then return nil, 'Expected an identifier' end
  local ok, q = pcall(ctx.dialect.quote_identifier, n)
  if not ok or type(q) ~= 'string' or q == '' then return nil, 'Dialect could not quote identifier' end
  return q
end
local function source_table(source, ctx)
  if type(source) ~= 'table' then return nil, 'source must be a table' end
  local n, err = identifier(source.name, ctx)
  if not n then return nil, err end
  if type(ctx.dialect.quote_table) == 'function' then
    local ok, q = pcall(ctx.dialect.quote_table, source)
    if not ok or type(q) ~= 'string' or q == '' then return nil, 'Dialect could not quote source table' end
    return q
  end
  if source.schema ~= nil then
    local schema, e = identifier(source.schema, ctx)
    if not schema then return nil, e end
    return schema .. '.' .. n
  end
  return n
end
local function column_from_dimension(dim, ctx)
  -- A normalized column can represent SAS blanks or special missing categories only
  -- after semantic analysis has certified the chosen missing policy.
  if type(dim) ~= 'table' or dim.validated ~= true then
    return nil, 'Every category dimension must be validated'
  end
  if dim.expression ~= nil then
    -- Formatting / complex SAS missing classes must be emitted by a dialect hook
    -- accepting structured IR, not by pasting untrusted SQL strings.
    if type(ctx.dialect.emit_category) ~= 'function' then
      return nil, 'Structured category expression requires dialect.emit_category'
    end
    local ok, sql = pcall(ctx.dialect.emit_category, dim.expression)
    if not ok or type(sql) ~= 'string' or sql == '' then
      return nil, 'Dialect could not emit validated category expression'
    end
    return sql
  end
  return identifier(dim.column, ctx)
end
local function order_clause(order, key, ds, span)
  if type(order) ~= 'table' or order.kind ~= 'category' or
     order.validated ~= true or order.semantics_verified ~= true or
     (order.direction ~= 'asc' and order.direction ~= 'desc') or
     (order.nulls ~= 'first' and order.nulls ~= 'last') then
    reject(ds, 'SEM-FREQ-030', 'Cumulative output requires a validated, SAS-equivalent category order with direction and NULL placement', span)
    return nil
  end
  -- CASE is portable across PostgreSQL, SQL Server, Oracle and Snowflake.
  local null_rank = order.nulls == 'first' and '0' or '1'
  local value_rank = order.nulls == 'first' and '1' or '0'
  return 'CASE WHEN ' .. key .. ' IS NULL THEN ' .. null_rank .. ' ELSE ' .. value_rank ..
         ' END ASC, ' .. key .. ' ' .. order.direction:upper()
end
local supported_measures = {frequency=true, percent=true, row_percent=true,
                            column_percent=true, cumulative_frequency=true,
                            cumulative_percent=true}
local forbidden_fields = {
  'weight','weights','freq','freq_variable','sparse','sparse_combinations',
  'chisq','chi_square','fisher','exact','tests','statistics','test',
  'format','formats','multilabel','by','where','strata','expected',
  'cell_statistics','outpct','outcum','list','crosslist','nopercent',
  'norow','nocol','order_option','order_by_frequency','zero_cells'
}
local function validate(ir, ctx, ds)
  if type(ir) ~= 'table' or type(ctx) ~= 'table' then
    reject(ds, 'SQL-FREQ-001', 'Frequency IR and context must be tables')
    return
  end
  local span = ir.span
  if ir.kind ~= 'Frequency' or ir.procedure ~= 'FREQ' then
    reject(ds, 'SQL-FREQ-002', 'Expected Frequency IR for PROC FREQ', span)
  end
  if type(ctx.dialect) ~= 'table' or type(ctx.dialect.quote_identifier) ~= 'function' then
    reject(ds, 'DIA-FREQ-003', 'Dialect must implement quote_identifier', span)
    return
  end
  if ir.validated ~= true then
    reject(ds, 'SEM-FREQ-004', 'Frequency IR must pass semantic validation', span)
  end
  if ctx.missing_policy ~= 'collapse' or ir.missing_normalized ~= true then
    reject(ds, 'SEM-FREQ-005', 'Only explicitly validated collapse-to-NULL category semantics are supported', span)
  end
  if ir.unsupported_features == nil or type(ir.unsupported_features) ~= 'table' then
    reject(ds, 'SEM-FREQ-006', 'unsupported_features must be an explicit list', span)
  else
    for _, feature in ipairs(ir.unsupported_features) do
      reject(ds, 'SEM-FREQ-007', 'Unsupported PROC FREQ feature: ' .. tostring(feature), span)
    end
  end
  for _, field in ipairs(forbidden_fields) do
    if ir[field] ~= nil and ir[field] ~= false then
      reject(ds, 'SEM-FREQ-008', 'Unsupported PROC FREQ option/feature: ' .. field, span)
    end
  end
  if type(ir.tables) ~= 'table' or #ir.tables == 0 then
    reject(ds, 'SQL-FREQ-009', 'At least one TABLES specification is required', span)
  end
  if ir.output ~= nil then
    if type(ir.output) ~= 'table' or ir.output.materialized ~= true then
      reject(ds, 'SEM-FREQ-010', 'Output dataset requires validated executor-side materialization', span)
    end
    -- Multi-table OUT= semantics must be resolved upstream; no implicit output table.
    if type(ir.tables) == 'table' and #ir.tables ~= 1 then
      reject(ds, 'SEM-FREQ-011', 'Output destination with multiple tables is ambiguous', span)
    end
  end
end

local function compile_spec(spec, ir, ctx)
  local ds = {}
  local span = type(spec) == 'table' and spec.span or ir.span
  if type(spec) ~= 'table' then
    reject(ds, 'SQL-FREQ-020', 'Frequency table specification must be a table', span)
    return nil, ds
  end
  local dims = spec.dimensions
  if type(dims) ~= 'table' or (#dims ~= 1 and #dims ~= 2) then
    reject(ds, 'SEM-FREQ-021', 'Only one-way and two-way TABLES dimensions are supported', span)
    return nil, ds
  end
  if spec.validated ~= true or spec.observed_only ~= true then
    reject(ds, 'SEM-FREQ-022', 'Table must be validated and use observed-only categories (no SPARSE)', span)
  end
  if spec.missing ~= 'include' and spec.missing ~= 'exclude' then
    reject(ds, 'SEM-FREQ-023', 'Explicit include/exclude policy for SAS missing categories required', span)
  end
  local measures = spec.measures
  if type(measures) ~= 'table' or next(measures) == nil then
    reject(ds, 'SEM-FREQ-024', 'An explicit nonempty measures map is required', span)
    return nil, ds
  end
  for key, value in pairs(measures) do
    if not supported_measures[key] or value ~= true then
      reject(ds, 'SEM-FREQ-025', 'Unsupported or invalid frequency measure: ' .. tostring(key), span)
    end
  end
  if #dims == 1 and (measures.row_percent or measures.column_percent) then
    reject(ds, 'SEM-FREQ-026', 'Row and column percentages require a two-way table', span)
  end
  if #dims == 2 and (measures.cumulative_frequency or measures.cumulative_percent) then
    reject(ds, 'SEM-FREQ-027', 'Cumulative measures are supported only for one-way tables', span)
  end
  if spec.order ~= nil and #dims == 2 then
    reject(ds, 'SEM-FREQ-028', 'Cross-tab ordering is not supported', span)
  end
  for _, field in ipairs(forbidden_fields) do
    if spec[field] ~= nil and spec[field] ~= false then
      reject(ds, 'SEM-FREQ-038', 'Unsupported table option/feature: ' .. field, span)
    end
  end
  if spec.output ~= nil then
    reject(ds, 'SEM-FREQ-029', 'Per-table output layout is not supported; use validated IR output', span)
  end
  local cols, aliases, seen = {}, {}, {}
  for i, dim in ipairs(dims) do
    local sql, err = column_from_dimension(dim, ctx)
    if not sql then
      reject(ds, 'SQL-FREQ-031', err, span)
    else
      local alias = name(dim.alias) or name(dim.column)
      if not alias or alias == '' or seen[alias:lower()] then
        reject(ds, 'SQL-FREQ-032', 'Category aliases must be present and distinct', span)
      else
        seen[alias:lower()] = true
        cols[i] = sql
        aliases[i] = alias
      end
    end
  end
  local output_aliases = spec.aliases or {}
  if type(output_aliases) ~= 'table' then
    reject(ds, 'SQL-FREQ-033', 'Output aliases must be a map', span)
    output_aliases = {}
  end
  local default_alias = {frequency='frequency', percent='percent',
    row_percent='row_percent', column_percent='column_percent',
    cumulative_frequency='cumulative_frequency', cumulative_percent='cumulative_percent'}
  local q_aliases = {}
  for _, key in ipairs({'frequency','percent','row_percent','column_percent',
                         'cumulative_frequency','cumulative_percent'}) do
    if measures[key] then
      local alias = output_aliases[key] or default_alias[key]
      if type(alias) ~= 'string' or alias == '' or seen[alias:lower()] then
        reject(ds, 'SQL-FREQ-034', 'Invalid or duplicate output alias for ' .. key, span)
      else
        seen[alias:lower()] = true
        local q, err = identifier(alias, ctx)
        if not q then reject(ds, 'SQL-FREQ-035', err, span) else q_aliases[key] = q end
      end
    end
  end
  for k in pairs(output_aliases) do
    if not measures[k] then reject(ds, 'SQL-FREQ-036', 'Unused output alias: ' .. tostring(k), span) end
  end
  local order
  if measures.cumulative_frequency or measures.cumulative_percent then
    order = order_clause(spec.order, 'g.' .. (aliases[1] and identifier(aliases[1], ctx) or 'invalid'), ds, span)
  elseif spec.order ~= nil then
    -- Output ordering is not a guarantee of SAS ordering unless verified.
    order = order_clause(spec.order, 'g.' .. (aliases[1] and identifier(aliases[1], ctx) or 'invalid'), ds, span)
  end
  if #ds > 0 then return nil, ds end
  local source, err = source_table(ir.source, ctx)
  if not source then
    reject(ds, 'SQL-FREQ-037', err, span)
    return nil, ds
  end
  local qkeys, base_projections, filters = {}, {}, {}
  for i, sql in ipairs(cols) do
    local qa = assert(identifier(aliases[i], ctx))
    qkeys[i] = qa
    base_projections[#base_projections+1] = sql .. ' AS ' .. qa
    if spec.missing == 'exclude' then filters[#filters+1] = '(' .. sql .. ') IS NOT NULL' end
  end
  base_projections[#base_projections+1] = 'COUNT(*) AS ' .. assert(identifier('__freq_count', ctx))
  local base = 'SELECT ' .. table.concat(base_projections, ', ') .. '\nFROM ' .. source
  if #filters > 0 then base = base .. '\nWHERE ' .. table.concat(filters, ' AND ') end
  base = base .. '\nGROUP BY ' .. table.concat(cols, ', ')

  local count = 'g.' .. assert(identifier('__freq_count', ctx))
  local total = 'SUM(' .. count .. ') OVER ()'
  local projections = {}
  for _, qa in ipairs(qkeys) do projections[#projections+1] = 'g.' .. qa end
  local function add(key, expr)
    if measures[key] then projections[#projections+1] = expr .. ' AS ' .. q_aliases[key] end
  end
  local function pct(numerator, denominator)
    return '(100.0 * ' .. numerator .. ' / NULLIF(' .. denominator .. ', 0))'
  end
  add('frequency', count)
  add('percent', pct(count, total))
  if #dims == 2 then
    local row_total = 'SUM(' .. count .. ') OVER (PARTITION BY g.' .. qkeys[1] .. ')'
    local col_total = 'SUM(' .. count .. ') OVER (PARTITION BY g.' .. qkeys[2] .. ')'
    add('row_percent', pct(count, row_total))
    add('column_percent', pct(count, col_total))
  end
  if #dims == 1 and order then
    local cumulative = 'SUM(' .. count .. ') OVER (ORDER BY ' .. order ..
                       ' ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)'
    add('cumulative_frequency', cumulative)
    add('cumulative_percent', pct(cumulative, total))
  end
  local sql = 'WITH ' .. assert(identifier('__freq_grouped', ctx)) .. ' AS (\n' ..
              base .. '\n)\nSELECT ' .. table.concat(projections, ', ') ..
              '\nFROM ' .. assert(identifier('__freq_grouped', ctx)) .. ' AS g'
  if order then sql = sql .. '\nORDER BY ' .. order end
  return sql, ds
end

--- Frequency IR v1:
--- {kind='Frequency', procedure='FREQ', validated=true, missing_normalized=true,
---  source={schema=?,name=...}, unsupported_features={},
---  tables={{validated=true, observed_only=true, missing='include'|'exclude',
---    dimensions={{column=Identifier|string, alias=string?, validated=true}, ...},
---    measures={frequency=true, percent=true, row_percent=true,
---              column_percent=true, cumulative_frequency=true, cumulative_percent=true},
---    aliases={frequency='custom_name',...},
---    order={kind='category',validated=true,semantics_verified=true,
---           direction='asc'|'desc',nulls='first'|'last'}?}},
---  output={materialized=true, name='...'}?}
--- Caller must prove SAS formats/collation, missing handling and ORDER semantics.
--- @return table|nil SqlBundle
--- @return table Diagnostic[]
function F.emit(ir, ctx)
  local ds = {}
  validate(ir, ctx, ds)
  if #ds > 0 then return nil, ds end
  local sqls = {}
  for _, spec in ipairs(ir.tables) do
    local sql, problems = compile_spec(spec, ir, ctx)
    for _, d in ipairs(problems) do ds[#ds+1] = d end
    if sql then sqls[#sqls+1] = sql end
  end
  if #ds > 0 then return nil, ds end
  local statements = {}
  for _, sql in ipairs(sqls) do statements[#statements+1] = {sql=sql, kind='query'} end
  return {kind='SqlBundle', statements=statements, sql=#sqls == 1 and sqls[1] or nil,
          authoritative=true, output=ir.output}, ds
end

local function individual(spec, ctx, n)
  local ir = {kind='Frequency', procedure='FREQ', validated=true,
    missing_normalized=type(ctx) == 'table' and ctx.missing_normalized == true,
    unsupported_features={}, source=type(ctx) == 'table' and ctx.source,
    tables={spec}}
  if type(spec) ~= 'table' or type(spec.dimensions) ~= 'table' or #spec.dimensions ~= n then
    return nil, {diagnostic('SQL-FREQ-040', 'Expected a ' .. n .. '-dimension frequency table', type(spec) == 'table' and spec.span)}
  end
  local bundle, ds = F.emit(ir, ctx)
  return bundle and bundle.sql or nil, ds
end
function F.emit_one_way(spec, ctx) return individual(spec, ctx, 1) end
function F.emit_cross_tab(spec, ctx) return individual(spec, ctx, 2) end
return F
