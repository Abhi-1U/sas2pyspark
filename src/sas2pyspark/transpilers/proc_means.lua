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

-- PROC MEANS/PROC SUMMARY: a deliberately narrow, semantics-guarded Aggregate IR emitter.
-- No SAS source is parsed here. Upstream lowering must supply validated identifiers and flags.
local statistical = require('sas2pyspark.functions.statistical')
local M = {}

local allowed = { N=true, NMISS=true, SUM=true, MEAN=true, MIN=true, MAX=true, STD=true, VAR=true }
local function diag(code, message, span, severity)
  return {code=code, severity=severity or 'error', message=message,
          span=span, notes={}, hints={}}
end
local function has_errors(ds)
  for _, d in ipairs(ds) do if d.severity == 'error' then return true end end
  return false
end
local function as_name(value)
  if type(value) == 'string' then return value end
  if type(value) == 'table' then return value.raw or value.name end
  return nil
end
local function quote(value, ctx)
  local name = as_name(value)
  if not name or name == '' or not ctx.dialect or type(ctx.dialect.quote_identifier) ~= 'function' then
    return nil, 'A named identifier and dialect.quote_identifier are required'
  end
  -- Never interpolate a SAS identifier directly into SQL.
  return ctx.dialect.quote_identifier(name)
end
local function table_name(source, ctx)
  if type(source) ~= 'table' or not source.name then return nil, 'Aggregate IR requires source.name' end
  if type(ctx.dialect.quote_table) == 'function' then
    return ctx.dialect.quote_table(source)
  end
  local n, e = quote(source.name, ctx)
  if not n then return nil, e end
  if source.schema then
    local s, se = quote(source.schema, ctx)
    if not s then return nil, se end
    return s .. '.' .. n
  end
  return n
end

--- Emit one validated statistic. SQL expressions are returned only for supported specifications.
--- @param stat_spec table {stat='N', variable='amount', alias='amount_n', span=Span}
--- @param ctx table {dialect, dialect_name, missing_policy, missing_normalized, ...}
--- @return string|nil sql_expr
--- @return string|nil alias (unquoted, to be passed through dialect.quote_identifier)
--- @return table|nil diagnostic
function M.emit_stat(stat_spec, ctx)
  if type(stat_spec) ~= 'table' or type(ctx) ~= 'table' then
    return nil, nil, diag('SQL-MEANS-001', 'Statistic and context must be tables')
  end
  local stat = type(stat_spec.stat) == 'string' and stat_spec.stat:upper() or nil
  if not allowed[stat] then
    return nil, nil, diag('SQL-MEANS-002', 'Unsupported PROC MEANS statistic: ' .. tostring(stat), stat_spec.span)
  end
  if not stat_spec.variable then
    return nil, nil, diag('SQL-MEANS-003', 'Statistic requires an explicit analysis variable', stat_spec.span)
  end
  local x, e = quote(stat_spec.variable, ctx)
  if not x then return nil, nil, diag('SQL-MEANS-004', e, stat_spec.span) end
  if type(stat_spec.alias) ~= 'string' or stat_spec.alias == '' then
    return nil, nil, diag('SQL-MEANS-005', 'An explicit deterministic OUTPUT alias is required', stat_spec.span)
  end
  local mapped, reason = statistical.emit_aggregate(stat, x, ctx)
  if not mapped then return nil, nil, diag('DIA-MEANS-006', reason, stat_spec.span) end
  return mapped, stat_spec.alias
end

--- Emit one SQL statement in an SqlBundle.
---
--- Aggregate IR (v1):
--- {kind='Aggregate', procedure='MEANS'|'SUMMARY', source={schema=?,name=...},
---  grouping={kind='global'|'class'|'by',keys={...}, validated=true,
---            sorted_input_verified=true (BY only), class_missing='exclude'|'include'},
---  statistics={{stat='MEAN',variable=Identifier|string,alias='...'}},
---  missing_normalized=true, unsupported_features={}, span=Span,
---  output={name=...} (not emitted: table materialization belongs to SqlBundle executor)}
--- ctx={dialect={quote_identifier=fn,quote_table=fn?},dialect_name='postgresql',
---      missing_policy='collapse', validated_dispersion=false}
--- @return table|nil SqlBundle
--- @return table Diagnostic[]
function M.emit(proc_ir, ctx)
  local ds = {}
  if type(proc_ir) ~= 'table' or type(ctx) ~= 'table' then
    return nil, {diag('SQL-MEANS-010', 'Aggregate IR and emission context must be tables')}
  end
  local span = proc_ir.span
  if proc_ir.kind ~= 'Aggregate' or (proc_ir.procedure ~= 'MEANS' and proc_ir.procedure ~= 'SUMMARY') then
    ds[#ds+1] = diag('SQL-MEANS-011', 'Expected PROC MEANS/SUMMARY Aggregate IR', span)
  end
  if not ctx.dialect or type(ctx.dialect.quote_identifier) ~= 'function' then
    ds[#ds+1] = diag('DIA-MEANS-012', 'Dialect must implement quote_identifier', span)
    return nil, ds
  end
  if ctx.missing_policy ~= 'collapse' or proc_ir.missing_normalized ~= true then
    ds[#ds+1] = diag('SEM-MEANS-013',
      'This emitter requires explicitly approved collapse-to-NULL policy and normalized analysis/class missing values', span)
  end
  if proc_ir.validated ~= true then
    ds[#ds+1] = diag('SEM-MEANS-014', 'Aggregate IR must pass upstream semantic validation', span)
  end
  -- An empty feature list is required; unmodeled WEIGHT, FREQ, OUTPUT layouts,
  -- _TYPE_, _FREQ_, multilabel formats and class combinations must never be ignored.
  if proc_ir.unsupported_features == nil then
    ds[#ds+1] = diag('SEM-MEANS-015', 'IR must supply explicit unsupported_features list', span)
  elseif type(proc_ir.unsupported_features) ~= 'table' then
    ds[#ds+1] = diag('SEM-MEANS-015', 'unsupported_features must be a list', span)
  else
    for _, feature in ipairs(proc_ir.unsupported_features) do
      ds[#ds+1] = diag('SEM-MEANS-016', 'Unsupported PROC MEANS option/feature: '..tostring(feature), span)
    end
  end
  -- Explicit gates for common unsafe options, even when upstream validation is flawed.
  for _, key in ipairs({'weight','freq','types','ways','id','class_levels','multilabel','type_column','freq_column','complex_output'}) do
    if proc_ir[key] ~= nil and proc_ir[key] ~= false then
      ds[#ds+1] = diag('SEM-MEANS-017', 'Unsupported aggregate IR field: '..key, span)
    end
  end
  local grouping = proc_ir.grouping
  local keys = {}
  if type(grouping) ~= 'table' or
     (grouping.kind ~= 'global' and grouping.kind ~= 'class' and grouping.kind ~= 'by') then
    ds[#ds+1] = diag('SQL-MEANS-018', 'Explicit global, class or by grouping is required', span)
  else
    if grouping.validated ~= true then
      ds[#ds+1] = diag('SEM-MEANS-019', 'Grouping must be marked validated', span)
    end
    if type(grouping.keys) ~= 'table' then
      ds[#ds+1] = diag('SQL-MEANS-020', 'Grouping keys must be an ordered list', span)
    else
      keys = grouping.keys
      if grouping.kind == 'global' and #keys ~= 0 then
        ds[#ds+1] = diag('SEM-MEANS-021', 'Global aggregate cannot have grouping keys', span)
      elseif grouping.kind ~= 'global' and #keys == 0 then
        ds[#ds+1] = diag('SEM-MEANS-022', 'CLASS/BY requires grouping keys', span)
      end
    end
    if grouping.kind == 'by' and (grouping.sorted_input_verified ~= true or grouping.notsorted == true) then
      ds[#ds+1] = diag('SEM-MEANS-023', 'BY requires verified grouping/order semantics; NOTSORTED is unsupported', span)
    end
    if grouping.kind == 'class' and grouping.class_missing ~= 'exclude' and grouping.class_missing ~= 'include' then
      ds[#ds+1] = diag('SEM-MEANS-024', 'CLASS requires explicit missing-class include/exclude policy', span)
    end
    if grouping.kind == 'class' and grouping.exact_product ~= true then
      ds[#ds+1] = diag('SEM-MEANS-025', 'Only explicitly validated exact CLASS product grouping is supported', span)
    end
    if grouping.kind == 'by' and grouping.class_missing ~= nil then
      ds[#ds+1] = diag('SEM-MEANS-026', 'BY must not carry CLASS missing-value policy', span)
    end
  end
  if type(proc_ir.statistics) ~= 'table' or #proc_ir.statistics == 0 then
    ds[#ds+1] = diag('SQL-MEANS-027', 'Aggregate requires at least one statistic', span)
  end
  if proc_ir.output and (proc_ir.output.name or proc_ir.output.table) and proc_ir.output.materialized ~= true then
    ds[#ds+1] = diag('SEM-MEANS-028', 'Output table materialization must be handled by a validated executor', span)
  end
  if has_errors(ds) then return nil, ds end

  local source, source_err = table_name(proc_ir.source, ctx)
  if not source then ds[#ds+1] = diag('SQL-MEANS-029', source_err, span) end
  local projections, quoted_keys, conditions, alias_set, key_set = {}, {}, {}, {}, {}
  for _, key in ipairs(keys) do
    local q, err = quote(key, ctx)
    if not q then
      ds[#ds+1] = diag('SQL-MEANS-030', err, span)
    elseif key_set[q] then
      ds[#ds+1] = diag('SQL-MEANS-031', 'Duplicate GROUP BY key: '..q, span)
    else
      key_set[q] = true
      quoted_keys[#quoted_keys+1] = q
      projections[#projections+1] = q
      local name = as_name(key)
      alias_set[name:lower()] = true
      if grouping.kind == 'class' and grouping.class_missing == 'exclude' then
        conditions[#conditions+1] = q .. ' IS NOT NULL'
      end
    end
  end
  for _, spec in ipairs(proc_ir.statistics) do
    local expression, alias, d = M.emit_stat(spec, ctx)
    if d then ds[#ds+1] = d
    elseif alias_set[alias:lower()] then
      ds[#ds+1] = diag('SQL-MEANS-032', 'Duplicate output alias: '..alias, spec.span)
    else
      local qalias, err = quote(alias, ctx)
      if not qalias then ds[#ds+1] = diag('SQL-MEANS-033', err, spec.span)
      else
        alias_set[alias:lower()] = true
        projections[#projections+1] = expression .. ' AS ' .. qalias
      end
    end
  end
  if has_errors(ds) then return nil, ds end
  local sql = 'SELECT ' .. table.concat(projections, ', ') .. '\nFROM ' .. source
  if #conditions > 0 then sql = sql .. '\nWHERE ' .. table.concat(conditions, ' AND ') end
  if #quoted_keys > 0 then sql = sql .. '\nGROUP BY ' .. table.concat(quoted_keys, ', ') end
  return {statements={{sql=sql, kind='query'}}, sql=sql, authoritative=true,
          output=proc_ir.output, kind='SqlBundle'}, ds
end
return M