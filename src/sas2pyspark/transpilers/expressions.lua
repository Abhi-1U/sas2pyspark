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

--- SQL expression emitter for typed, missing-aware sas2pyspark IR.
-- This module does not parse SAS or generate SELECT statements.
--
-- Compatible with sas2pyspark.ir.nodes (Column, Literal, Missing, Call, etc.).
-- Expression extension fields for not-yet-constructed IR nodes:
-- Binary {op,left,right,semantics}; Unary {op,operand};
-- Cast {operand,target_type}; Case {branches,else_expr};
-- MissingPredicate {operand,negated}; fields carry source span via origin.span.
-- Column resolution: ctx.columns[version_id] = decoded identifier or
-- { identifier=..., qualifier=... }; unresolved versions are errors.
-- Dialect and function modules do not yet exist: pass ctx.dialect and
-- ctx.functions explicitly. No SQL dialect is silently assumed.
--
-- Required ctx.dialect methods:
--   quote_identifier(name), render_literal(value, type, node),
--   render_null(type, code, node), render_cast(sql, type, node).
-- Optional: render_special_missing(code, type, node),
--   render_date_literal(value, type, node),
--   render_character_operand(sql, node), render_character_comparison(a,b,op,node),
--   render_function(name,args,node,ctx), functions[name].emit(args,node,ctx),
--   render_boolean(value), render_numeric_truth(sql,node),
--   render_rowwise_function(name,args,node,ctx).
-- Function registry: ctx.functions or ctx.function_registry (table indexed by
-- uppercase SAS function name); each entry has emit(sql_args,node,ctx).
-- The registry owns SAS-to-SQL function semantics. A built-in subset handles
-- rowwise SUM/MEAN/MIN/MAX; all other calls must resolve via a registry.
--
-- Return shape: sql_string|nil, Diagnostic[]. Never emit partial SQL on error.

local E = {}

local function diag(code, message, node, hint)
  return {
    code = code, severity = 'error', support_level = 3,
    message = message, span = node and (node.span or (node.origin and node.origin.span)),
    notes = {}, hints = hint and { hint } or {},
  }
end

local function ctx_ok(ctx)
  return type(ctx) == 'table' and type(ctx.dialect) == 'table'
end

local function append(into, from)
  for _, d in ipairs(from or {}) do into[#into + 1] = d end
end

local function invoke(fn, ...)
  -- Dialect functions use a uniform dot-call signature: method(value,...),
  -- not the colon-call convention. Fail closed on absent adapters.
  if type(fn) ~= 'function' then return nil end
  return fn(...)
end

local function primitive(ctx, method, node, ...)
  local d = ctx.dialect
  local fn = d and d[method]
  if type(fn) ~= 'function' then
    return nil, { diag('DIA-001', 'Dialect lacks required primitive: ' .. method, node) }
  end
  local result = invoke(fn, ...)
  if type(result) ~= 'string' or result == '' then
    return nil, { diag('DIA-002', 'Dialect primitive returned no SQL: ' .. method, node) }
  end
  return result, {}
end

local function wrap(s) return '(' .. s .. ')' end
local function canonical_kind(node)
  if type(node) ~= 'table' then return nil end
  return ({literal='Literal',missing='Missing',identifier='Column',binary='Binary',unary='Unary',call='Call',cast='Cast',case='Case',conditional='Conditional',between='Between',in_list='InList',is_missing='MissingPredicate',predicate='Predicate',variable='Column'})[node.kind or node.tag] or node.kind or node.tag
end

local function identifier_name(id)
  if type(id) == 'string' then return id end
  if type(id) ~= 'table' then return nil end
  -- raw for name literals is the already decoded identifier, NOT raw SAS text.
  return id.name or id.raw or id.key
end

function E.emit_identifier(id, ctx)
  if not ctx_ok(ctx) then return nil, { diag('SQL-001', 'Missing dialect context', id) } end
  local name = identifier_name(id)
  if type(name) ~= 'string' or name == '' then
    return nil, { diag('SQL-002', 'Invalid resolved identifier', id) }
  end
  if type(id) == 'table' and id.quoted and name:match("^[\"'].*[\"']n$") then
    -- Name literals must be decoded by the lexer/IR. Do not guess escaping.
    return nil, { diag('SQL-003', 'Undecoded SAS name literal', id) }
  end
  return primitive(ctx, 'quote_identifier', id, name)
end

function E.emit_literal(node, ctx)
  if not ctx_ok(ctx) then return nil, { diag('SQL-001', 'Missing dialect context', node) } end
  if type(node) ~= 'table' then
    return nil, { diag('SQL-004', 'Literal must be a typed IR node', node) }
  end
  local kind = canonical_kind(node)
  local typ = node.value_type or node.type
  if kind == 'Missing' or node.is_missing == true then
    local code = node.missing_kind or node.code or node.missing_code or '.'
    local policy = (ctx.options and ctx.options.missing_policy) or ctx.missing_policy
    if policy ~= 'collapse' and policy ~= 'preserve' then
      return nil, { diag('SEM-101', 'Missing-value policy must be explicitly set', node) }
    end
    if policy == 'collapse' or code == '.' or code == nil then
      -- In preserve mode ordinary missing can be NULL only when the semantic
      -- representation explicitly authorizes that representation.
      if policy == 'preserve' and not (node.null_represents_ordinary_missing or
          (ctx.options and ctx.options.null_represents_ordinary_missing)) then
        return nil, { diag('DIA-011', 'Preserve policy requires an ordinary-missing representation', node) }
      end
      local sql, ds = primitive(ctx, 'render_null', node, typ, code, node)
      if policy == 'collapse' and code ~= '.' and code ~= '' then
        ds[#ds+1] = {code='SEM-110',severity='warning',support_level=2,
          message='Special SAS missing '..tostring(code)..' collapsed to SQL NULL',
          span=node.span or (node.origin and node.origin.span),notes={},hints={}}
      end
      return sql, ds
    end
    if type(ctx.dialect.render_special_missing) ~= 'function' then
      return nil, { diag('DIA-012', 'Preserve policy requires dialect special-missing adapter', node) }
    end
    return primitive(ctx, 'render_special_missing', node, code, typ, node)
  end
  if kind ~= 'Literal' then
    return nil, { diag('SQL-005', 'Expected typed literal IR node', node) }
  end
  if node.value == nil then
    return nil, { diag('SQL-006', 'NULL must be represented as an explicit missing node', node) }
  end
  local type_kind = type(typ) == 'table' and (typ.kind or typ.name or typ.semantic_kind) or typ
  if type_kind == 'date' or type_kind == 'datetime' or type_kind == 'time' then
    return primitive(ctx, 'render_date_literal', node, node.value, typ, node)
  end
  return primitive(ctx, 'render_literal', node, node.value, typ, node)
end

local comparisons = { ['=']='=', ['==']='=', ['eq']='=', ['^=']='<>', ['~=']='<>',
  ['ne']='<>', ['<>']='<>', ['<']='<', ['<=']='<=', ['>']='>', ['>=']='>=' }
local arithmetic = { ['+']=true, ['-']=true, ['*']=true, ['/']=true, ['%']=true, ['**']=true }
local function normop(op) return type(op)=='string' and op:lower() or nil end

local emit_node -- forward declaration

local function emit_parts(nodes, ctx, diagnostics)
  local parts = {}
  for _, node in ipairs(nodes or {}) do
    local out, ds = emit_node(node, ctx)
    append(diagnostics, ds)
    parts[#parts + 1] = out or false
  end
  for _, x in ipairs(parts) do if x == false then return nil end end
  return parts
end

local function compare_sas(a, b, op, node, ctx)
  local policy = (ctx.options and ctx.options.missing_policy) or ctx.missing_policy
  if policy == 'preserve' then
    if type(ctx.dialect.render_sas_comparison) ~= 'function' then
      return nil, { diag('DIA-013', 'Exact SAS missing ordering requires a dialect comparison adapter', node) }
    end
    return primitive(ctx, 'render_sas_comparison', node, a, b, op, node)
  end
  if policy ~= 'collapse' then
    return nil, { diag('SEM-101', 'Missing-value policy must be explicitly set', node) }
  end
  -- Collapse policy: all numeric missing codes map to NULL, with info loss
  -- independently diagnosed by semantic analysis. SAS orders missing below
  -- any nonmissing numeric value, and compares two missings as equal.
  if ctx.dialect.render_sas_comparison then
    return primitive(ctx, 'render_sas_comparison', node, a, b, op, node)
  end
  local both = '(' .. a .. ' IS NULL AND ' .. b .. ' IS NULL)'
  local a_missing = '(' .. a .. ' IS NULL AND ' .. b .. ' IS NOT NULL)'
  local b_missing = '(' .. a .. ' IS NOT NULL AND ' .. b .. ' IS NULL)'
  local ordinary = '(' .. a .. ' ' .. op .. ' ' .. b .. ')'
  local on_both, on_a, on_b
  if op == '=' then on_both, on_a, on_b = true, false, false
  elseif op == '<>' then on_both, on_a, on_b = false, true, true
  elseif op == '<' then on_both, on_a, on_b = false, true, false
  elseif op == '<=' then on_both, on_a, on_b = true, true, false
  elseif op == '>' then on_both, on_a, on_b = false, false, true
  elseif op == '>=' then on_both, on_a, on_b = true, false, true end
  -- Use a predicate disjunction, not CASE returning a BOOLEAN scalar:
  -- SQL Server has no general scalar BOOLEAN type. The nonmissing guard
  -- also prevents UNKNOWN from escaping into SAS-style truth conditions.
  local terms = {}
  if on_both then terms[#terms + 1] = both end
  if on_a then terms[#terms + 1] = a_missing end
  if on_b then terms[#terms + 1] = b_missing end
  terms[#terms + 1] = '(' .. a .. ' IS NOT NULL AND ' .. b ..
    ' IS NOT NULL AND ' .. ordinary .. ')'
  return '(' .. table.concat(terms, ' OR ') .. ')', {}
end

local function compare(a, b, op, node, ctx)
  local s = node.semantics or {}
  local mode = s.comparison or node.comparison_semantics or node.comparison_mode
  if mode ~= 'sas' and mode ~= 'sql' then
    return nil, { diag('SEM-102', 'Comparison requires explicit SAS/SQL semantics annotation', node) }
  end
  if mode == 'sql' then return wrap(a .. ' ' .. op .. ' ' .. b), {} end
  if s.character_mode or s.character_length or node.character_mode or node.character_length then
    if type(ctx.dialect.render_character_comparison) ~= 'function' then
      return nil, { diag('DIA-014', 'Annotated SAS character comparison needs dialect adapter', node) }
    end
    return primitive(ctx, 'render_character_comparison', node, a, b, op, node)
  end
  local operand_type = s.operand_type or node.operand_type or node.comparison_type
  if type(operand_type) == 'table' then operand_type = operand_type.kind end
  if operand_type == 'character' then
    return nil, { diag('SEM-103', 'Character comparison requires length/padding annotations', node) }
  end
  if operand_type ~= 'numeric' and operand_type ~= 'date' and
      operand_type ~= 'datetime' and operand_type ~= 'time' then
    return nil, { diag('SEM-104', 'SAS comparison requires typed operand annotations', node) }
  end
  return compare_sas(a, b, op, node, ctx)
end

local function rowwise_sum(args, name, ctx)
  if #args == 0 then return nil end
  local clauses, total = {}, {}
  for _, a in ipairs(args) do
    clauses[#clauses + 1] = a .. ' IS NULL'
    total[#total + 1] = 'COALESCE(' .. a .. ', 0)'
  end
  local sum = table.concat(total, ' + ')
  if name == 'MEAN' then
    local counts = {}
    for _, a in ipairs(args) do
      counts[#counts + 1] = '(CASE WHEN ' .. a .. ' IS NULL THEN 0 ELSE 1 END)'
    end
    -- Cast the denominator through dialect to avoid integer division in
    -- SQL Server/PostgreSQL; dialect owns the appropriate floating type.
    local denom = '(' .. table.concat(counts, ' + ') .. ')'
    if type(ctx.dialect.render_mean_division) ~= 'function' then return nil end
    sum = ctx.dialect.render_mean_division('('..sum..')',denom)
  end
  return '(CASE WHEN ' .. table.concat(clauses, ' AND ') ..
    ' THEN NULL ELSE ' .. sum .. ' END)'
end

local function rowwise_extrema(args, name)
  if #args == 0 then return nil end
  local acc = args[1]
  for i = 2, #args do
    local b = args[i]
    local op = name == 'MIN' and '<=' or '>='
    acc = '(CASE WHEN ' .. acc .. ' IS NULL THEN ' .. b ..
      ' WHEN ' .. b .. ' IS NULL THEN ' .. acc ..
      ' WHEN ' .. acc .. ' ' .. op .. ' ' .. b .. ' THEN ' .. acc ..
      ' ELSE ' .. b .. ' END)'
  end
  return acc
end

local function emit_call(node, ctx)
  local args, ds = {}, {}
  if type(node.args) ~= 'table' then return nil,{diag('FUNC-006','Call requires argument list',node)} end
  args = emit_parts(node.args, ctx, ds)
  if not args then return nil, ds end
  local resolved_name = node.function_id or node.name
  local name = type(resolved_name)=='string' and resolved_name:upper()
  if not name or not name:match('^[A-Z][A-Z0-9_]*$') then
    ds[#ds + 1] = diag('FUNC-001', 'Invalid resolved SAS function name', node)
    return nil, ds
  end
  -- Registry precedence permits dialect/semantic adapters to override built-ins.
  local registry = ctx.functions or ctx.function_registry or ctx.dialect.functions or {}
  local entry = registry[name] or registry[resolved_name]
  if entry then
    local emitter = type(entry) == 'function' and entry or entry.emit
    if type(emitter) ~= 'function' then
      ds[#ds + 1] = diag('FUNC-002', 'Function registry entry lacks emit: ' .. name, node)
      return nil, ds
    end
    local sql, more = emitter(args, node, ctx)
    append(ds, more)
    if type(sql) ~= 'string' then
      if #ds == 0 then ds[#ds+1]=diag('FUNC-007','Registered function emitter returned no SQL',node) end
      return nil, ds
    end
    return wrap(sql), ds
  end
  if name == 'SUM' or name == 'MEAN' or name == 'MIN' or name == 'MAX' or name == 'NMISS' then
    local semantics = node.semantics or {}
    if (semantics.function_kind or node.function_kind) ~= 'rowwise' then
      ds[#ds + 1] = diag('FUNC-003', 'Row-wise function requires function_kind=rowwise', node)
      return nil, ds
    end
    if #args < 1 then
      ds[#ds + 1] = diag('FUNC-004', name .. ' requires at least one argument', node)
      return nil, ds
    end
    local policy=(ctx.options and ctx.options.missing_policy) or ctx.missing_policy
    if name=='NMISS' and (node.null_represents_ordinary_missing or policy=='collapse') then
      local terms={}
      for i,arg in ipairs(args) do terms[i]='(CASE WHEN '..arg..' IS NULL THEN 1 ELSE 0 END)' end
      return wrap(table.concat(terms,' + ')),ds
    end
    if policy ~= 'collapse' then
      ds[#ds + 1] = diag('FUNC-005', 'Row-wise function requires a preserve-aware registry under this missing policy', node)
      return nil, ds
    end
    if name == 'MEAN' and type(ctx.dialect.render_mean_division) ~= 'function' then
      ds[#ds+1] = diag('DIA-019','MEAN needs a dialect-aware non-integer division adapter',node)
      return nil,ds
    end
    if name == 'SUM' or name == 'MEAN' then return rowwise_sum(args, name, ctx), ds end
    return rowwise_extrema(args, name), ds
  end
  ds[#ds + 1] = diag('FUNC-404', 'No semantic SQL emitter registered for SAS function ' .. name, node)
  return nil, ds
end

local function emit_predicate_internal(node, ctx)
  local kind = canonical_kind(node)
  if kind == 'Predicate' then return emit_predicate_internal(node.operand, ctx) end
  local s = node and node.semantics or {}
  if s.predicate_type == nil and node and node.predicate_type then s = {predicate_type=node.predicate_type} end
  if (s and s.predicate_type == 'boolean') or kind == 'MissingPredicate' or kind == 'Between' or kind == 'InList' or (kind == 'Binary' and (comparisons[normop(node.operator or node.op)] or normop(node.operator or node.op) == 'and' or normop(node.operator or node.op) == 'or')) or (kind == 'Unary' and normop(node.operator or node.op) == 'not') then return emit_node(node, ctx) end
  if s and s.predicate_type == 'numeric' then
    local value, ds = emit_node(node, ctx)
    if not value then return nil, ds end
    local policy = (ctx.options and ctx.options.missing_policy) or ctx.missing_policy
    if policy == 'preserve' then
      if type(ctx.dialect.render_numeric_truth) ~= 'function' then
        return nil, { diag('DIA-015', 'Preserved missing numeric truth requires dialect adapter', node) }
      end
      return primitive(ctx, 'render_numeric_truth', node, value, node)
    end
    if policy ~= 'collapse' then
      return nil, { diag('SEM-101', 'Missing-value policy must be explicitly set', node) }
    end
    if ctx.dialect.compact_data_step then
      return primitive(ctx, 'render_numeric_truth', node, value, node)
    end
    return '(' .. value .. ' IS NOT NULL AND ' .. value .. ' <> 0)', ds
  end
  return nil, { diag('SEM-105', 'Predicate requires explicit boolean/numeric semantic annotation', node) }
end

local function emit_value(node, ctx)
  if not ctx_ok(ctx) then return nil, { diag('SQL-001', 'Missing dialect context', node) } end
  local kind = canonical_kind(node)
  if kind == 'Literal' or kind == 'Missing' then return E.emit_literal(node, ctx) end
  if kind == 'Column' then
    local binding = (ctx.columns or ctx.column_bindings or {})[node.version_id]
    if not binding and node.identifier then binding = node.identifier end
    if not binding and ctx.resolve_column then binding = ctx.resolve_column(node.version_id, node, ctx) end
    if not binding then
      return nil, { diag('SQL-030', 'Unresolved IR column version: '..tostring(node.version_id), node) }
    end
    if type(binding)=='table' and binding.identifier then
      local col, ds = E.emit_identifier(binding.identifier, ctx)
      if not col then return nil, ds end
      if binding.qualifier then
        local qual, qd = E.emit_identifier(binding.qualifier,ctx)
        append(ds,qd)
        return qual and (qual..'.'..col) or nil,ds
      end
      return col,ds
    end
    return E.emit_identifier(binding,ctx)
  end
  if kind == 'Predicate' then return emit_predicate_internal(node, ctx) end
  if kind == 'Call' then return emit_call(node, ctx) end
  if kind == 'aggregate' then
    local name=node.function_id
    if not ({COUNT=true,NMISS=true,SUM=true,AVG=true,MIN=true,MAX=true,STDDEV_SAMP=true,VAR_SAMP=true,MEDIAN=true})[name] then
      return nil,{diag('FUNC-001','Unsupported aggregate',node)}
    end
    local arg,ds
    if node.star and name=='COUNT' then arg,ds='*',{}
    else arg,ds=emit_node(node.args[1],ctx.ungrouped or ctx) end
    if not arg then return nil,ds end
    if node.sas_character_count then arg="NULLIF(RTRIM("..arg.."), '')" end
    if name=='NMISS' then name,arg='COUNT','CASE WHEN '..arg..' IS NULL THEN 1 END' end
    if node.partition_by then
      local partition={}
      for i,key in ipairs(node.partition_by) do
        local sql,kd=emit_node(key,ctx)
        append(ds,kd)
        if not sql then return nil,ds end
        local normalized,nd=primitive(ctx,'render_partition_key',key,sql,key.type)
        append(ds,nd)
        if not normalized then return nil,ds end
        partition[i]=normalized
      end
      local sql,wd=primitive(ctx,'render_partitioned_summary',node,name,arg,partition,node.distinct)
      append(ds,wd)
      if sql and ctx.dialect.finite_summary then sql=ctx.dialect.finite_summary(name,sql) end
      return sql,ds
    end
    local sql=name..'('..(node.distinct and 'DISTINCT ' or '')..arg..')'
    if ctx.dialect.finite_summary then sql=ctx.dialect.finite_summary(name,sql) end
    return sql,ds
  end
  if kind == 'Cast' then
    local value, ds = emit_node(node.operand, ctx)
    if not value then return nil, ds end
    local target = node.target_type or node.to_type
    if not target then return nil,{diag('SEM-106','Cast requires target_type annotation',node)} end
    local out, ds2 = primitive(ctx, 'render_cast', node, value, target, node)
    append(ds, ds2)
    return out, ds
  end
  if kind == 'MissingPredicate' then
    local value, ds = emit_node(node.operand, ctx)
    if not value then return nil, ds end
    if ((ctx.options and ctx.options.missing_policy) or ctx.missing_policy) ~= 'collapse' then
      return nil, { diag('DIA-016', 'Missing test under preserve policy requires a specialized IR/dialect emitter', node) }
    end
    return wrap(value .. (node.negated and ' IS NOT NULL' or ' IS NULL')), ds
  end
  if kind == 'Unary' then
    local op = normop(node.operator or node.op)
    if op == 'not' then
      local value, ds = emit_predicate_internal(node.operand, ctx)
      return value and '(NOT ' .. value .. ')' or nil, ds
    end
    if op ~= '-' and op ~= '+' then
      return nil, { diag('SQL-010', 'Unsupported unary operator', node) }
    end
    local value, ds = emit_node(node.operand, ctx)
    return value and wrap(op .. value) or nil, ds
  end
  if kind == 'Binary' then
    local op = normop(node.operator or node.op)
    if op == 'and' or op == 'or' then
      local left, ld = emit_predicate_internal(node.left, ctx)
      local right, rd = emit_predicate_internal(node.right, ctx)
      append(ld, rd)
      return (left and right) and wrap(left .. ' ' .. op:upper() .. ' ' .. right) or nil, ld
    end
    local a, ad = emit_node(node.left, ctx)
    local b, bd = emit_node(node.right, ctx)
    append(ad, bd)
    if not a or not b then return nil, ad end
    if comparisons[op] then
      local result, cd = compare(a, b, comparisons[op], node, ctx)
      append(ad, cd)
      return result, ad
    end
    if arithmetic[op] then
      if node.missing_arithmetic == 'sas' or (node.semantics and node.semantics.arithmetic == 'sas') then
        if type(ctx.dialect.render_sas_arithmetic)~='function' then
          ad[#ad+1]=diag('DIA-020','SAS arithmetic requires a missing-aware dialect adapter',node)
          return nil,ad
        end
        local result,rd=primitive(ctx,'render_sas_arithmetic',node,op,a,b,node)
        append(ad,rd)
        return result,ad
      end
      if op == '**' or op == '%' then
        if type(ctx.dialect.render_operator) ~= 'function' then
          ad[#ad + 1] = diag('DIA-017', 'Operator requires dialect adapter: ' .. op, node)
          return nil, ad
        end
        local result, od = primitive(ctx, 'render_operator', node, op, a, b, node)
        append(ad, od)
        return result, ad
      end
      return wrap(a .. ' ' .. op .. ' ' .. b), ad
    end
    ad[#ad + 1] = diag('SQL-011', 'Unsupported binary operator: ' .. tostring(node.operator or node.op), node)
    return nil, ad
  end
  if kind == 'Conditional' then
    if ctx.options and ctx.options.spark_code_style=='clean' and ctx.dialect.name=='pyspark' and
        canonical_kind(node.if_false)=='Conditional' then
      local current,branches=node,{}
      -- Literal branches of the same SAS type have a common Spark SQL type.
      -- Keep evaluation in the same precedence order, including NULL guards.
      while canonical_kind(current)=='Conditional' and canonical_kind(current.if_true)=='Literal' and
          current.if_true.type and node.type and current.if_true.type.kind==node.type.kind do
        branches[#branches+1]={when=current.test,then_expr=current.if_true}
        current=current.if_false
      end
      if #branches>1 and canonical_kind(current)=='Literal' and current.type and current.type.kind==node.type.kind then
        return emit_node({kind='case',branches=branches,else_expr=current,type=node.type},ctx)
      end
    end
    local pred, pd = emit_predicate_internal(node.test,ctx)
    local yes, yd = emit_node(node.if_true,ctx)
    local no, nd = emit_node(node.if_false,ctx)
    append(pd,yd); append(pd,nd)
    if not pred or not yes or not no then return nil,pd end
    return '(CASE WHEN '..pred..' THEN '..yes..' ELSE '..no..' END)',pd
  end
  if kind == 'like' then
    local value,ds=emit_node(node.value,ctx)
    local pattern,pd=emit_node(node.pattern,ctx)
    append(ds,pd)
    if not value or not pattern then return nil,ds end
    local sql,issues=primitive(ctx,'render_like',node,value,pattern,node)
    append(ds,issues)
    return sql,ds
  end
  if kind == 'Between' then
    local v,vd=emit_node(node.value,ctx)
    local lo,ld=emit_node(node.low,ctx)
    local hi,hd=emit_node(node.high,ctx)
    append(vd,ld);append(vd,hd)
    if not v or not lo or not hi then return nil,vd end
    if node.integer_range then
      -- These endpoints are ascending, nonmissing numeric constants.
      return 'COALESCE('..v..' BETWEEN '..lo..' AND '..hi..', FALSE)',vd
    end
    local sem=node.semantics or {}
    local cmp={semantics=sem,comparison_semantics=node.comparison_semantics,comparison_mode=node.comparison_mode,
      operand_type=node.operand_type,character_mode=node.character_mode,origin=node.origin}
    local a,ad=compare(v,lo,'>=',cmp,ctx)
    local b,bd=compare(v,hi,'<=',cmp,ctx)
    local c,cd=compare(v,hi,'>=',cmp,ctx)
    local d,dd=compare(v,lo,'<=',cmp,ctx)
    append(vd,ad);append(vd,bd);append(vd,cd);append(vd,dd)
    if not a or not b or not c or not d then return nil,vd end
    local sql='(('..a..' AND '..b..') OR ('..c..' AND '..d..'))'
    return node.negated and '(NOT '..sql..')' or sql,vd
  end
  if kind == 'InList' then
    local val, ds = emit_node(node.value,ctx)
    if not val then return nil,ds end
    if type(node.values)~='table' or #node.values==0 then return nil,{diag('SEM-107','IN list requires at least one value',node)} end
    local cmp={semantics=node.semantics or {},comparison_semantics=node.comparison_semantics,comparison_mode=node.comparison_mode,
      operand_type=node.operand_type,character_mode=node.character_mode,origin=node.origin}
    local clauses={}
    for _,item in ipairs(node.values) do
      local rhs,rd=emit_node(item,ctx);append(ds,rd)
      if not rhs then return nil,ds end
      local clause,cd=compare(val,rhs,'=',cmp,ctx);append(ds,cd)
      if not clause then return nil,ds end
      clauses[#clauses+1]=clause
    end
    local sql='('..table.concat(clauses,' OR ')..')'
    return node.negated and '(NOT '..sql..')' or sql,ds
  end
  if kind == 'Case' then
    local pieces, ds = { '(CASE' }, {}
    for _, branch in ipairs(node.branches or {}) do
      local pred, pd = emit_predicate_internal(branch.when, ctx)
      local val, vd = emit_node(branch.then_expr, ctx)
      append(ds, pd); append(ds, vd)
      if not pred or not val then return nil, ds end
      pieces[#pieces + 1] = ' WHEN ' .. pred .. ' THEN ' .. val
    end
    if node.else_expr then
      local val, vd = emit_node(node.else_expr, ctx)
      append(ds, vd)
      if not val then return nil, ds end
      pieces[#pieces + 1] = ' ELSE ' .. val
    end
    pieces[#pieces + 1] = ' END)'
    return table.concat(pieces), ds
  end
  return nil, { diag('SQL-404', 'Unsupported IR expression kind: ' .. tostring(kind), node) }
end

-- After grouping, SELECT and HAVING must reference the exact normalized
-- Spark grouping expression. Aggregate arguments still read the source rows.
emit_node = function(node,ctx)
  local sql,ds=emit_value(node,ctx)
  if sql and ctx.group_keys then sql=ctx.group_keys[sql] or sql end
  return sql,ds
end

local function finish(sql, diagnostics, ctx, expr)
  if not sql then return nil, diagnostics end
  local fmt = ctx.options and ctx.options.format or ctx.format
  if fmt == nil or fmt == 'minified' then return sql, diagnostics end
  if fmt ~= 'pretty' then
    diagnostics[#diagnostics + 1] = diag('SQL-020', 'Unknown SQL expression formatting mode', expr)
    return nil, diagnostics
  end
  -- A dialect formatter must tokenize SQL safely so quoted literals are never
  -- rewritten. Absent this adapter, the stable compact representation remains
  -- correct; callers may post-format the full statement in their SQL builder.
  if type(ctx.dialect.format_expression) ~= 'function' then return sql, diagnostics end
  local formatted = ctx.dialect.format_expression(sql, 'pretty')
  if type(formatted) ~= 'string' then
    diagnostics[#diagnostics + 1] = diag('DIA-018', 'Dialect formatter returned no SQL', expr)
    return nil, diagnostics
  end
  return formatted, diagnostics
end

function E.emit(expr, ctx)
  local sql, ds = emit_node(expr, ctx)
  if not ctx_ok(ctx) then return sql, ds end
  return finish(sql, ds, ctx, expr)
end

function E.emit_predicate(expr, ctx)
  if not ctx_ok(ctx) then return nil, { diag('SQL-001', 'Missing dialect context', expr) } end
  local sql, ds = emit_predicate_internal(expr, ctx)
  return finish(sql, ds, ctx, expr)
end

return E
