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

--- Statistical semantics for DATA-step scalar functions and procedure aggregates.
-- No SAS is parsed here, and the new APIs NEVER emit SQL/SELECT strings.
-- These operations require analyzed numeric arguments. Upstream semantic analysis
-- must explicitly normalize SAS ordinary/special numeric missing values to NULL
-- (and report any information loss); preserve-mode missing codes need a richer
-- future adapter and are deliberately rejected.
--
-- Public API:
--   scalar_registry, aggregate_registry
--   resolve_scalar(name, arg_types, ctx) -> descriptor|nil, Diagnostic[]
--   resolve_aggregate(stat, value_type, opts, ctx) -> descriptor|nil, Diagnostic[]
--   lower_scalar(call, ctx) -> IRExpr|nil, Diagnostic[]
--   aggregate_spec(stat, input_expr, ctx) -> AggregateExpr|nil, Diagnostic[]
-- Additional: percentage_spec(numerator, denominator, ctx) -> RatioExpr|nil, Diagnostic[]
-- Compatibility: emit_aggregate(stat, trusted_sql_operand, ctx) -> SQL|nil, reason|nil
--   The last entry point is retained for the pre-existing proc_means.lua emitter.
--   It does NOT accept SAS source and must only receive a quoted SQL expression
--   after PROC MEANS has validated its collapse-to-NULL aggregate IR.
local S = {}

local function diagnostic(code, message, span, hints)
  return {code=code, severity='error', support_level=3, message=message,
          span=span, notes={}, hints=hints or {}}
end
local function failure(code, message, span, hints)
  return nil, {diagnostic(code, message, span, hints)}
end
local function name_of(name)
  if type(name) ~= 'string' then return nil end
  local n = name:upper()
  if n == '' or not n:match('^[A-Z][A-Z0-9_]*$') then return nil end
  return n
end
local function type_family(value)
  local kind = value
  if type(value) == 'table' then
    kind = value.sas_type or value.family or value.semantic_kind or value.kind or value.type
    if type(kind) == 'table' then return type_family(kind) end
  end
  if type(kind) ~= 'string' then return nil end
  kind = kind:lower()
  if kind == 'numeric' or kind == 'number' or kind == 'integer' or
     kind == 'float' or kind == 'double' or kind == 'decimal' then return 'numeric' end
  if kind == 'character' or kind == 'text' or kind == 'string' or
     kind == 'char' or kind == 'varchar' then return 'character' end
  if kind == 'date' or kind == 'datetime' or kind == 'time' then return 'native_temporal' end
  return nil
end
local function dense_array(xs)
  if type(xs) ~= 'table' then return false end
  local count, max_index = 0, 0
  for k in pairs(xs) do
    if type(k) ~= 'number' or k < 1 or k ~= math.floor(k) then return false end
    count = count + 1
    if k > max_index then max_index = k end
  end
  return count == max_index
end
local function context_policy(ctx, opts)
  local policy = (opts and opts.missing_policy) or
    (ctx and (ctx.missing_policy or (ctx.options and ctx.options.missing_policy)))
  local normalized = opts and opts.missing_normalized
  if normalized == nil and ctx then
    normalized = ctx.missing_normalized
    if normalized == nil and ctx.options then normalized = ctx.options.missing_normalized end
  end
  return policy, normalized
end
local function require_normalization(ctx, opts, span)
  local policy, normalized = context_policy(ctx, opts)
  if policy ~= 'collapse' then
    return diagnostic('FUNC-STAT-010',
      'Statistical functions require explicitly approved collapse-to-NULL missing semantics; preserve/unspecified policy is unsupported',
      span, {'Normalize analyzed operands upstream and report the loss of SAS special missing codes.'})
  end
  if normalized ~= true then
    return diagnostic('FUNC-STAT-011',
      'Statistical inputs must be certified missing_normalized=true (including special numeric missing classes)', span)
  end
end
local function source_span(ctx, opts)
  return (opts and opts.span) or (ctx and ctx.span)
end

-- Registry entries describe semantics rather than native SQL function names.
-- Aliases are explicit to retain PROC MEANS/PROC SUMMARY names and conventions.
S.scalar_registry = {
  N     = {operation='count_nonmissing', min_arity=1, result='count'},
  NMISS = {operation='count_missing',    min_arity=1, result='count'},
  SUM   = {operation='row_sum',          min_arity=1, result='numeric'},
  MEAN  = {operation='row_mean',         min_arity=1, result='numeric'},
  MIN   = {operation='row_min',          min_arity=1, result='numeric'},
  MAX   = {operation='row_max',          min_arity=1, result='numeric'},
}
S.aggregate_registry = {
  N      = {canonical='N', operation='count_nonmissing', result='count'},
  COUNT  = {canonical='N', operation='count_nonmissing', result='count'},
  NMISS  = {canonical='NMISS', operation='count_missing', result='count'},
  SUM    = {canonical='SUM', operation='sum', result='numeric'},
  MEAN   = {canonical='MEAN', operation='mean', result='numeric'},
  AVG    = {canonical='MEAN', operation='mean', result='numeric'},
  MIN    = {canonical='MIN', operation='min', result='numeric'},
  MAX    = {canonical='MAX', operation='max', result='numeric'},
  STD    = {canonical='STD', operation='sample_stddev', result='numeric', denominator='n-1', minimum_n=2},
  STDDEV = {canonical='STD', operation='sample_stddev', result='numeric', denominator='n-1', minimum_n=2},
  VAR    = {canonical='VAR', operation='sample_variance', result='numeric', denominator='n-1', minimum_n=2},
}

local function typed_result(entry)
  if entry.result == 'count' then return {kind='integer', width='bigint', nullable=false} end
  return {kind='numeric', representation='floating', nullable=true}
end

--- Resolve a DATA-step row-wise function; COUNT(...) over rows is NOT this N(...).
--- @param name string
--- @param arg_types table ordered semantic types, one per argument
--- @param ctx? table
--- @return table|nil, table Diagnostic[]
function S.resolve_scalar(name, arg_types, ctx)
  local key = name_of(name)
  local span = ctx and ctx.span
  local entry = key and S.scalar_registry[key]
  if not entry then
    return failure('FUNC-STAT-001', 'Unsupported row-wise SAS statistical function: '..tostring(name), span)
  end
  if not dense_array(arg_types) or #arg_types < entry.min_arity then
    return failure('FUNC-STAT-002', key..' requires at least one typed numeric argument', span)
  end
  for i, typ in ipairs(arg_types) do
    if type_family(typ) ~= 'numeric' then
      return failure('FUNC-STAT-003',
        key..' argument '..i..' must be SAS numeric; implicit character coercion and native SQL temporal arithmetic are unsupported', span)
    end
  end
  return {kind='ResolvedStatisticalScalar', name=key, operation=entry.operation,
          function_kind='rowwise', arity=#arg_types, result_type=typed_result(entry),
          missing_rule='skip_numeric_missing', all_missing=(key=='N' or key=='NMISS') and 'zero' or 'missing',
          requires_missing_normalization=true, pure_args_required=true,
          support_level=2, span=span}, {}
end

local supported_opts = {
  span=true, missing_policy=true, missing_normalized=true,
  vardef=true, validated_dispersion=true,
}
local disallowed_opts = {
  weight=true, weights=true, weighted=true, freq=true, frequency=true,
  robust=true, trim=true, winsor=true, quantile=true, percentile=true,
  pctl=true, distinct=true, approximate=true, method=true,
}

--- Resolve one unweighted PROC MEANS/PROC SUMMARY aggregate (not a scalar).
--- `VARDEF=DF` (sample, denominator n-1) is the only STD/VAR convention here.
--- @return table|nil, Diagnostic[]
function S.resolve_aggregate(stat, value_type, opts, ctx)
  opts = opts or {}
  if type(opts) ~= 'table' then
    return failure('FUNC-STAT-021', 'Aggregate options must be a table', ctx and ctx.span)
  end
  local span = source_span(ctx, opts)
  local key = name_of(stat)
  local entry = key and S.aggregate_registry[key]
  if not entry then
    return failure('FUNC-STAT-020', 'Unsupported aggregate statistic '..tostring(stat)..
      ' (weighted, robust, quantile and population statistics are not implemented)', span)
  end
  for option, value in pairs(opts) do
    if disallowed_opts[option] and value ~= false and value ~= nil then
      return failure('FUNC-STAT-022', 'Aggregate option '..option..' is unsupported; never approximate weighted/robust/quantile statistics', span)
    end
    if not supported_opts[option] and not disallowed_opts[option] then
      return failure('FUNC-STAT-023', 'Unknown aggregate option '..tostring(option)..' cannot be silently ignored', span)
    end
  end
  -- Check both call-local options and procedure-level context. A caller may
  -- carry WEIGHT/FREQ at the PROC level rather than on each statistic.
  for option in pairs(disallowed_opts) do
    local value=(ctx and ctx[option])
    if value==nil and ctx and type(ctx.options)=='table' then value=ctx.options[option] end
    if value~=nil and value~=false then
      return failure('FUNC-STAT-022',
        'Aggregate context requests '..option..'; weighted/robust/quantile statistics need a separate implementation', span)
    end
  end
  if type_family(value_type) ~= 'numeric' then
    return failure('FUNC-STAT-024', entry.canonical..' requires a typed numeric analysis variable', span)
  end
  local missing_error = require_normalization(ctx, opts, span)
  if missing_error then return nil, {missing_error} end
  if entry.denominator then
    local vardef = opts.vardef or (ctx and ctx.vardef) or 'DF'
    if type(vardef) ~= 'string' or vardef:upper() ~= 'DF' then
      return failure('FUNC-STAT-025',
        entry.canonical..' supports only SAS VARDEF=DF (sample denominator n-1); '..
        'WDF, WEIGHT, N and other conventions require separate validation', span)
    end
    -- Existing PROC MEANS emitter has a deliberate explicit dispersion gate.
    if opts.validated_dispersion == false or
       (opts.validated_dispersion ~= true and not (ctx and ctx.validated_dispersion == true)) then
      return failure('FUNC-STAT-026',
        'Sample STD/VAR requires validated_dispersion=true for the selected target', span)
    end
  elseif opts.vardef ~= nil then
    return failure('FUNC-STAT-027', 'VARDEF applies only to STD/VAR in this subset', span)
  end
  local result = {
    kind='ResolvedStatisticalAggregate', name=entry.canonical,
    requested_name=key, operation=entry.operation, scope='group',
    result_type=typed_result(entry), missing_rule='ignore_missing_values',
    input_type=value_type, requires_missing_normalization=true,
    weighted=false, support_level=2, span=span,
  }
  if entry.denominator then
    result.variance = {convention='sample', sas_vardef='DF', denominator='n-1',
                       minimum_nonmissing_n=2, n_lt_2='missing'}
  end
  if entry.operation == 'count_missing' then
    result.missing_rule = 'count_missing_observations'
  elseif entry.operation == 'count_nonmissing' then
    result.missing_rule = 'count_nonmissing_observations'
  end
  return result, {}
end

local function expr_node(node)
  return type(node)=='table' and type(node.kind)=='string'
end
-- Repeated use of a volatile Call may not preserve SAS evaluation semantics.
-- Only these side-effect-free analyzed IR trees can be duplicated safely by a
-- CASE-based expansion. Unknown/volatile expressions need a prior binding/CTE.
local function explicitly_volatile(node, seen)
  if type(node)~='table' then return false end
  seen=seen or {}
  if seen[node] then return false end
  seen[node]=true
  if node.volatile==true or node.has_side_effects==true or
     (type(node.semantics)=='table' and node.semantics.volatile==true) then return true end
  for _,key in ipairs({'operand','left','right'}) do
    if explicitly_volatile(node[key],seen) then return true end
  end
  if type(node.args)=='table' then
    for _,arg in ipairs(node.args) do if explicitly_volatile(arg,seen) then return true end end
  end
  return false
end
local function trivially_pure(node, seen)
  if type(node) ~= 'table' then return false end
  if seen[node] then return false end
  seen[node] = true
  local kind = node.kind
  local good = false
  if kind=='Column' or kind=='Literal' or kind=='Missing' then
    good = true
  elseif kind=='Cast' or kind=='Unary' then
    good = trivially_pure(node.operand, seen)
  elseif kind=='Binary' then
    good = trivially_pure(node.left, seen) and trivially_pure(node.right, seen)
  end
  seen[node] = nil
  return good
end
local function literal(number)
  return {kind='Literal', value=number, value_type={kind='numeric'},
          type={kind='numeric'}}
end
local function missing(span)
  return {kind='Missing', code='.', missing_kind='.',
          value_type={kind='numeric'}, null_represents_ordinary_missing=true,
          origin={span=span}}
end
local function arithmetic(op, a, b, span)
  return {kind='Binary', op=op, left=a, right=b, result_type={kind='numeric'},
          semantics={arithmetic='sql'}, origin={span=span}}
end
local function sql_compare(op, a, b, span)
  -- Internal post-normalization comparisons, NOT SAS comparisons of raw values.
  return {kind='Binary', op=op, left=a, right=b,
          comparison_semantics='sql', semantics={comparison='sql'}, origin={span=span}}
end
local function is_missing(x, span)
  return {kind='MissingPredicate', operand=x, origin={span=span}}
end
local function case_of(branches, otherwise, span)
  return {kind='Case', branches=branches, else_expr=otherwise,
          value_type={kind='numeric'}, origin={span=span}}
end
local function add_many(nodes, span)
  local out = nodes[1]
  for i=2,#nodes do out=arithmetic('+', out, nodes[i], span) end
  return out
end
local function nonmissing_count(args, span)
  local counts={}
  for i, arg in ipairs(args) do
    counts[i]=case_of({{when=is_missing(arg,span), then_expr=literal(0)}}, literal(1), span)
  end
  return add_many(counts,span)
end
local function missing_count(args, span)
  local counts={}
  for i, arg in ipairs(args) do
    counts[i]=case_of({{when=is_missing(arg,span), then_expr=literal(1)}}, literal(0), span)
  end
  return add_many(counts,span)
end
local function sum_of_present(args, span)
  local summands={}
  for i,arg in ipairs(args) do
    summands[i]=case_of({{when=is_missing(arg,span), then_expr=literal(0)}}, arg, span)
  end
  return add_many(summands,span)
end

--- Lower an already-resolved DATA-step scalar Call to ordinary typed IR.
--- No aggregate nodes or raw SQL fragments are created.
--- @return table|nil IRExpr, Diagnostic[]
function S.lower_scalar(call, ctx)
  if type(call)~='table' or not dense_array(call.args) then
    return failure('FUNC-STAT-030', 'Scalar lowering requires a Call with an ordered args array',
      type(call)=='table' and call.span)
  end
  local span = call.span or (call.origin and call.origin.span)
  local types = call.arg_types or {}
  if not dense_array(types) or #types ~= #call.args then
    types = {}
    for i, arg in ipairs(call.args) do
      types[i]=type(arg)=='table' and (arg.value_type or arg.resolved_type or arg.type) or nil
    end
  end
  local resolved, problems = S.resolve_scalar(call.function_id or call.name, types, {span=span})
  if not resolved then return nil,problems end
  local missing_error=require_normalization(ctx,nil,span)
  if missing_error then return nil,{missing_error} end
  for i,arg in ipairs(call.args) do
    if not expr_node(arg) then
      return failure('FUNC-STAT-031', 'Scalar argument '..i..' must be a typed IR expression, not SQL text', span)
    end
    if explicitly_volatile(arg,{}) or
       (not trivially_pure(arg,{}) and not (ctx and ctx.pure_arguments_validated==true)) then
      return failure('FUNC-STAT-032',
        'Scalar argument '..i..' may be volatile/stateful; bind it exactly once before row-wise expansion', span)
    end
  end
  local name=resolved.name
  local expr
  if name=='N' then
    expr=nonmissing_count(call.args,span)
  elseif name=='NMISS' then
    expr=missing_count(call.args,span)
  elseif name=='SUM' or name=='MEAN' then
    local n=nonmissing_count(call.args,span)
    local present=sum_of_present(call.args,span)
    if name=='MEAN' then
      -- The Cast is a semantic floating-point conversion. The target dialect
      -- must render the concrete type to prevent SQL Server integer division.
      local floating_count={kind='Cast', operand=n,
        target_type={kind='double', semantic='floating_point'}, origin={span=span}}
      present=arithmetic('/',present,floating_count,span)
    end
    expr=case_of({{when=sql_compare('=',n,literal(0),span),then_expr=missing(span)}},present,span)
  else -- MIN and MAX: explicit null-safe pairwise comparisons; SQL LEAST/GREATEST vary.
    -- Always create a fresh root: a one-argument MIN/MAX must not mutate the
    -- caller's existing Column/Call node when metadata is attached below.
    expr=case_of({{when=is_missing(call.args[1],span),then_expr=missing(span)}},
                 call.args[1],span)
    for i=2,#call.args do
      local rhs=call.args[i]
      local compare=name=='MIN' and '<=' or '>='
      expr=case_of({
        {when=is_missing(expr,span),then_expr=rhs},
        {when=is_missing(rhs,span),then_expr=expr},
        {when=sql_compare(compare,expr,rhs,span),then_expr=expr},
      },rhs,span)
    end
  end
  expr.statistical={name=name,scope='row',missing_rule=resolved.missing_rule,
                    function_kind='rowwise',origin_span=span,
                    requires_missing_normalization=true}
  return expr,{}
end

--- Typed descriptor for grouping/aggregate query-plan composition.
--- There is deliberately no SQL string in this descriptor.
--- ctx.aggregate_options carries VARDEF / validated_dispersion and other options.
function S.aggregate_spec(stat, input_expr, ctx)
  local span=(ctx and ctx.span) or (type(input_expr)=='table' and input_expr.span)
  if not expr_node(input_expr) then
    return failure('FUNC-STAT-040','Aggregate input must be a typed IR expression, not SQL text',span)
  end
  local options=ctx and ctx.aggregate_options or {}
  if options and type(options)~='table' then
    return failure('FUNC-STAT-041','aggregate_options must be a table',span)
  end
  local typ=input_expr.value_type or input_expr.resolved_type or input_expr.type or (ctx and ctx.value_type)
  local resolved, problems=S.resolve_aggregate(stat,typ,options,ctx)
  if not resolved then return nil,problems end
  return {
    kind='AggregateExpr', scope='group', stat=resolved.name,
    requested_stat=resolved.requested_name, operation=resolved.operation,
    input=input_expr, value_type=resolved.result_type,
    result_type=resolved.result_type, missing_rule=resolved.missing_rule,
    normalization={mode='collapse',input_certified=true},
    strategy=resolved.operation=='count_missing' and 'count_rows_minus_count_nonmissing' or 'native_aggregate',
    empty_group=(resolved.name=='N' or resolved.name=='NMISS') and 0 or 'missing',
    all_missing=(resolved.name=='N') and 0 or (resolved.name=='NMISS' and 'row_count' or 'missing'),
    variance=resolved.variance, weighted=false, support_level=resolved.support_level,
    origin={span=span},
  },{}
end

--- Reusable PROC FREQ percentage descriptor. It is an expression over already
--- aggregated counts (not an aggregate itself). The SQL emitter must implement
--- 100.0 * numerator / NULLIF(denominator,0) with non-integer arithmetic;
--- 0 or NULL denominators produce SQL NULL, never a divide-by-zero exception.
function S.percentage_spec(numerator, denominator, ctx)
  local span=ctx and ctx.span
  if not expr_node(numerator) or not expr_node(denominator) then
    return failure('FUNC-STAT-050','Frequency percentages require typed count IR expressions',span)
  end
  if ctx and (ctx.weight or ctx.weights or ctx.weighted or ctx.freq or ctx.frequency) then
    return failure('FUNC-STAT-051','Weighted frequency percentages require a separate validated statistical path',span)
  end
  return {kind='RatioExpr', operation='frequency_percentage',
          numerator=numerator, denominator=denominator, scale=100.0,
          numeric_division='floating', zero_denominator='missing',
          null_denominator='missing', denominator_guard='NULLIF_ZERO',
          result_type={kind='numeric',representation='floating',nullable=true},
          origin={span=span}},{}
end

-- These spellings are deliberately restricted to the pre-existing SQL-surface
-- compatibility entry point. Semantics/IR above are dialect-agnostic.
-- SQL Server STDEV/VAR are SAMPLE functions. Oracle STDDEV is NOT safe for
-- SAS VARDEF=DF on a singleton: Oracle STDDEV returns 0 for n=1, whereas
-- STDDEV_SAMP returns NULL, matching SAS sample semantics.
local legacy_functions = {
  N     = function(x) return 'COUNT('..x..')' end,
  NMISS = function(x) return '(COUNT(*) - COUNT('..x..'))' end,
  SUM   = function(x) return 'SUM('..x..')' end,
  MEAN  = function(x) return 'AVG('..x..')' end,
  MIN   = function(x) return 'MIN('..x..')' end,
  MAX   = function(x) return 'MAX('..x..')' end,
}
local sample_dispersion_sql = {
  postgresql = {STD='STDDEV_SAMP',VAR='VAR_SAMP'},
  sqlserver  = {STD='STDEV',VAR='VAR'}, -- SQL Server's two SAMPLE aggregates
  oracle     = {STD='STDDEV_SAMP',VAR='VAR_SAMP'}, -- singleton -> NULL
  snowflake  = {STD='STDDEV_SAMP',VAR='VAR_SAMP'},
}

--- Existing proc_means.lua calls this function. Keep its return contract intact.
--- Caller supplies a previously quoted, trusted SQL operand and has already
--- validated missing_policy='collapse' and missing_normalized=true on proc_ir.
--- @return string|nil, string|nil reason
function S.emit_aggregate(statistic, operand, ctx)
  local key=name_of(statistic)
  local entry=key and S.aggregate_registry[key]
  if not entry then return nil,'Unsupported aggregate statistic: '..tostring(statistic) end
  if type(operand)~='string' or operand:match('^%s*$') or operand:find('\0',1,true) then
    return nil,'Expected a nonempty, trusted SQL operand from the PROC MEANS emitter'
  end
  -- Preserve the original direct-call behavior for the six basic mappings.
  -- Actual PROC MEANS callers validate missing policy/normalization first.
  if ctx~=nil and type(ctx)~='table' then
    return nil,'Expected aggregate rendering context table'
  end
  if ctx and ctx.missing_policy~=nil and ctx.missing_policy~='collapse' then
    return nil,'PROC MEANS aggregate rendering requires validated collapse-to-NULL missing policy'
  end
  local canonical=entry.canonical
  local basic=legacy_functions[canonical]
  if basic then return basic(operand) end
  ctx=ctx or {}
  if ctx.validated_dispersion~=true then
    return nil,'Sample dispersion requires explicit validation for the selected target'
  end
  if ctx.vardef ~= nil and (type(ctx.vardef)~='string' or ctx.vardef:upper()~='DF') then
    return nil,'Sample dispersion supports only VARDEF=DF (n-1)'
  end
  local dialect=ctx.dialect_name or (ctx.dialect and ctx.dialect.name)
  local functions=sample_dispersion_sql[dialect]
  local sql_name=functions and functions[canonical]
  if not sql_name then
    return nil,'No validated '..canonical..' SAMPLE mapping for dialect '..tostring(dialect)
  end
  return sql_name..'('..operand..')'
end

return S
