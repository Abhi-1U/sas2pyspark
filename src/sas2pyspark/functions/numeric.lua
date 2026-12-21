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

--- SAS numeric scalar function registry and SQL-neutral lowering.
--
-- Integration points:
--   * semantic/types.lua consults lookup()/resolve() for signatures.
--   * semantic/missing.lua interprets symbolic missing_rule contracts.
--   * transpilers/expressions.lua dispatches emitter_key to a dialect hook.
--
-- Deliberately NO SQL generation or evaluation of missing values happens here.
-- The dialect hook must implement SAS domain, rounding and floating-point rules
-- (or issue a DIA-* unsupported diagnostic). Calling native SQL MOD, ROUND,
-- LEAST/GREATEST, or LOG directly is not automatically semantics-preserving.
--
-- Input call shape:
--   { name = "SUM" | {key="sum",raw="SUM"}, args = { ASTExpr, ... }, span = Span,
--     arg_types = { "numeric", ... } }  -- arg_types optional if ctx.type_of exists
--
-- Returned expression shape:
--   {kind="numeric_function", op="numeric.row_sum", emitter_key="...",
--    args={IRExpr,...}, result_type="numeric", missing_rule="...",
--    missing={rule="...",policy="preserve"}, span=Span, source_name="SUM",
--    semantics={...}, support_level=2}
--
-- Inputs to lower() are expected to ALREADY be IR expressions (or expression
-- nodes lowered by a separate expression pass); lower() NEVER stringifies them.
-- Variable lists such as SUM(OF x1-x5) must be expanded by semantic analysis.
--
-- References: SAS Functions and CALL Routines: SUM, MEAN, MIN, MAX, ROUND,
-- INT and MOD; SAS PROC SQL documentation on single- vs multi-argument summaries.

---@class SasNumericFunctionSpec
---@field name string
---@field aliases string[]
---@field arity table
---@field type_rule string
---@field missing_rule string
---@field emitter_key string
---@field op string
---@field support_level integer
---@field semantics table

local N = {registry = {}}

local function normalize_name(name)
  if type(name) == "table" then
    name = name.raw or name.key
  end
  if type(name) ~= "string" then return nil end
  return string.lower(name)
end

local function original_name(name)
  if type(name) == "table" then
    return name.raw or name.key or "<invalid identifier>"
  end
  return type(name) == "string" and name or "<invalid identifier>"
end

local function diagnostic(code, severity, message, span, notes, hints)
  return {
    code = code,
    severity = severity,
    message = message,
    span = span,
    notes = notes or {},
    hints = hints or {},
  }
end

local function has_errors(diagnostics)
  for _, d in ipairs(diagnostics) do
    if d.severity == "error" then return true end
  end
  return false
end

local function add_spec(name, min_args, max_args, op, missing_rule, emitter_key, extra)
  extra = extra or {}
  local spec = {
    name = name,
    aliases = extra.aliases or {},
    arity = {min = min_args, max = max_args},
    type_rule = "numeric_arguments",
    missing_rule = missing_rule,
    emitter_key = emitter_key,
    op = op,
    support_level = extra.support_level or 2,
    semantics = extra.semantics or {},
    result_type = "numeric",
  }
  local key = normalize_name(name)
  assert(not N.registry[key], "duplicate SAS numeric function " .. name)
  N.registry[key] = spec
  for _, alias in ipairs(spec.aliases) do
    local alias_key = normalize_name(alias)
    assert(not N.registry[alias_key], "duplicate SAS numeric function alias " .. alias)
    N.registry[alias_key] = spec
  end
end

-- "standard_if_all" means every missing argument (including ._, .A ... .Z)
-- is ignored, but an all-missing multiargument call returns the standard dot.
-- SUM with exactly one argument returns the argument *unchanged* (thus SUM(.A)
-- and SUM(.A,.) differ); the downstream missing semantics must honor this.
local skip = "sas_skip_missing_standard_if_all"
local sum_rule = "sas_sum_single_passthrough_else_skip_missing_standard_if_all"
local strict = "sas_numeric_strict_missing"

add_spec("SUM", 1, nil, "numeric.row_sum", sum_rule, "numeric_row_sum", {
  semantics = {evaluation = "row", ignore_missing = true,
    all_missing = "standard_missing", one_argument = "identity_even_if_special_missing"},
})
add_spec("MEAN", 1, nil, "numeric.row_mean", skip, "numeric_row_mean", {
  semantics = {evaluation = "row", ignore_missing = true,
    all_missing = "standard_missing", divisor = "nonmissing_argument_count"},
})
add_spec("MIN", 2, nil, "numeric.row_min", skip, "numeric_row_min", {
  semantics = {evaluation = "row", ignore_missing = true,
    all_missing = "standard_missing"},
})
add_spec("MAX", 2, nil, "numeric.row_max", skip, "numeric_row_max", {
  semantics = {evaluation = "row", ignore_missing = true,
    all_missing = "standard_missing"},
})

local function unary(name, op, key, semantics)
  add_spec(name, 1, 1, op, strict, key, {
    support_level = 2,
    semantics = semantics or {evaluation = "scalar"},
  })
end
unary("ABS",   "numeric.abs",         "numeric_abs")
unary("CEIL",  "numeric.ceil",        "numeric_ceil")
unary("FLOOR", "numeric.floor",       "numeric_floor")
unary("INT",   "numeric.trunc_zero",  "numeric_trunc_zero", {
  evaluation = "scalar", direction = "toward_zero",
  negative_example = {input = -1.7, result = -1},
})
unary("SQRT",  "numeric.sqrt",        "numeric_sqrt", {
  evaluation = "scalar", domain = "nonnegative", invalid_result = "standard_missing",
})
unary("EXP",   "numeric.exp",         "numeric_exp", {
  evaluation = "scalar", overflow_result = "standard_missing",
})
unary("LOG",   "numeric.log_natural", "numeric_log", {
  evaluation = "scalar", base = "e", domain = "positive",
  invalid_result = "standard_missing",
})
unary("LOG10", "numeric.log_10",      "numeric_log", {
  evaluation = "scalar", base = 10, domain = "positive",
  invalid_result = "standard_missing",
})
unary("LOG2",  "numeric.log_2",       "numeric_log", {
  evaluation = "scalar", base = 2, domain = "positive",
  invalid_result = "standard_missing",
})

add_spec("ROUND", 1, 2, "numeric.round_to_unit", strict, "numeric_round_to_unit", {
  semantics = {
    evaluation = "scalar", default_unit = 1, unit = "positive_multiple_not_decimal_places",
    halfway = "away_from_zero_with_sas_fuzzing",
    negative_examples = {rounded_negative_half = -2, value = -1.5, unit = 1},
    requires_sas_decimal_fuzzing = true,
  },
})
add_spec("MOD", 2, 2, "numeric.mod_sas", strict, "numeric_mod_sas", {
  semantics = {
    evaluation = "scalar", sign = "dividend", ignore_divisor_sign = true,
    sas_fuzzing = true, zero_divisor_result = "standard_missing",
    precision_failure_result = "standard_missing",
  },
})

--- Case-insensitive lookup. Returns nil for unknown names.
---@param name string|table
---@return SasNumericFunctionSpec|nil
function N.lookup(name)
  local key = normalize_name(name)
  return key and N.registry[key] or nil
end

local numeric_kinds = {
  numeric=true, number=true, integer=true, int=true, float=true,
  double=true, decimal=true, sas_numeric=true,
}

local function numeric_type_status(arg_type)
  if type(arg_type) == "table" then
    -- A formatted SAS date/time remains numeric; a native database date does not.
    local storage = arg_type.sas_storage_type or arg_type.storage_type
    local kind = arg_type.kind or arg_type.name or arg_type.type
    if type(storage) == "string" and numeric_kinds[string.lower(storage)] then
      return "valid"
    end
    arg_type = kind
  end
  if type(arg_type) ~= "string" then return "unknown" end
  arg_type = string.lower(arg_type)
  if numeric_kinds[arg_type] then return "valid" end
  if arg_type == "unknown" or arg_type == "any" or arg_type == "unresolved" then
    return "unknown"
  end
  return "invalid"
end

local function proc_sql_context(ctx)
  local value = ctx.language or ctx.context or ctx.procedure or ctx.mode
  if type(value) ~= "string" then return false end
  value = value:lower():gsub("[%s_%-]", "")
  return value == "procsql"
end

local aggregate_names = {SUM=true, MEAN=true, MIN=true, MAX=true}

local function missing_policy_of(ctx)
  return ctx.missing_policy or (ctx.options and ctx.options.missing_policy) or "preserve"
end

--- Resolve a numeric scalar signature. The caller must route PROC SQL
--- single-argument summary functions to the AGGREGATE resolver instead.
---@param name string|table
---@param arg_types table
---@param ctx table|nil
---@return table|nil, table
function N.resolve(name, arg_types, ctx)
  ctx = ctx or {}
  local span = ctx.span
  local source_name = original_name(name)
  local spec = N.lookup(name)
  local diagnostics = {}
  if not spec then
    diagnostics[#diagnostics + 1] = diagnostic(
      "FUNC-001", "error", "Unsupported numeric function '" .. source_name .. "'",
      span, {}, {"Register an explicit SAS function mapping; never emit its name as raw SQL."})
    return nil, diagnostics
  end

  if type(arg_types) ~= "table" then
    diagnostics[#diagnostics + 1] = diagnostic(
      "FUNC-006", "error", "Cannot resolve '" .. source_name .. "' without argument types",
      span, {}, {"Run semantic type inference before function lowering."})
    return nil, diagnostics
  end

  local count = #arg_types
  if proc_sql_context(ctx) and count == 1 and aggregate_names[spec.name] then
    diagnostics[#diagnostics + 1] = diagnostic(
      "FUNC-004", "error", "'" .. source_name .. "' with one argument in PROC SQL is a summary function, not a row-wise scalar",
      span, {}, {"Route this call through the PROC SQL aggregate resolver."})
    return nil, diagnostics
  end

  local arity = spec.arity
  if count < arity.min or (arity.max and count > arity.max) then
    local expected = arity.max == nil and ("at least " .. arity.min)
      or (arity.min == arity.max and tostring(arity.min)
      or (arity.min .. " to " .. arity.max))
    diagnostics[#diagnostics + 1] = diagnostic(
      "FUNC-002", "error", "'" .. source_name .. "' expects " .. expected ..
      " numeric argument(s), got " .. count, span)
  end

  for index = 1, count do
    local status = numeric_type_status(arg_types[index])
    if status == "invalid" then
      diagnostics[#diagnostics + 1] = diagnostic(
        "FUNC-003", "error", "Argument " .. index .. " of '" .. source_name ..
        "' is not numeric", span,
        {"Resolved argument type is " .. tostring(type(arg_types[index]) == "table"
          and (arg_types[index].kind or arg_types[index].name or arg_types[index].type or "<table>")
          or arg_types[index])},
        {"Use the semantic conversion layer for any permitted SAS character-to-numeric coercion."})
    elseif status == "unknown" then
      local severity = ctx.allow_unknown_types and "warning" or "error"
      diagnostics[#diagnostics + 1] = diagnostic(
        "FUNC-006", severity, "Argument " .. index .. " of '" .. source_name ..
        "' has an unresolved type", span, {},
        {"Resolve its SAS storage type before authoritative SQL emission."})
    end
  end

  local policy = missing_policy_of(ctx)
  if policy ~= "preserve" and policy ~= "collapse" then
    diagnostics[#diagnostics + 1] = diagnostic(
      "FUNC-005", "error", "Unknown numeric missing policy '" .. tostring(policy) .. "'",
      span, {}, {"Choose 'preserve' or 'collapse'."})
  elseif policy == "collapse" then
    diagnostics[#diagnostics + 1] = diagnostic(
      "FUNC-201", "warning", "Special SAS missing values may lose their distinct" ..
      " identities when '" .. source_name .. "' uses the collapse-to-NULL policy",
      span, {"._, .A through .Z, and standard missing (.) may become indistinguishable."},
      {"Use missing_policy='preserve' if source distinctions matter."})
  end
  if has_errors(diagnostics) then return nil, diagnostics end

  local authoritative = true
  for _, d in ipairs(diagnostics) do
    if d.code == "FUNC-006" then authoritative = false end
  end

  return {
    name = spec.name,
    source_name = source_name,
    spec = spec,
    op = spec.op,
    emitter_key = spec.emitter_key,
    missing_rule = spec.missing_rule,
    missing_policy = policy,
    type_rule = spec.type_rule,
    return_type = spec.result_type,
    arity = count,
    semantics = spec.semantics,
    support_level = spec.support_level,
    function_kind = "scalar",
    authoritative = authoritative,
  }, diagnostics
end

local function literal_type(expr)
  if type(expr) ~= "table" then return nil end
  if expr.inferred_type or expr.resolved_type or expr.value_type or expr.sas_type then
    return expr.inferred_type or expr.resolved_type or expr.value_type or expr.sas_type
  end
  if expr.kind == "number" or expr.kind == "numeric_literal" or
      expr.kind == "NumberLiteral" or expr.kind == "NumericLiteral" or
      expr.kind == "missing" or expr.kind == "sas_numeric_missing" or
      expr.kind == "MissingLiteral" or expr.kind == "Missing" then
    return "numeric"
  end
  if expr.kind == "literal" or expr.kind == "Literal" then
    if type(expr.value) == "number" then return "numeric" end
    if type(expr.value) == "string" then return "character" end
  end
  -- Some callers use .type for a semantic type; others use it for an AST
  -- node discriminator. The latter must not defeat literal inference above.
  return expr.type
end

local function constant_numeric(expr)
  if type(expr) ~= "table" then return nil end
  -- A deferred macro's parser token has no numeric value until run().
  -- In particular, array subscripts must take the dynamic lookup path.
  if expr.macro_parts and expr.macro_parts[1] and expr.macro_parts[1].stub then return nil end
  if (expr.kind == "literal" or expr.kind == "number" or
      expr.kind == "numeric_literal" or expr.kind == "Literal") and type(expr.value) == "number" then
    return expr.value
  end
  local operator = expr.operator or expr.op
  if expr.kind == "unary" and (operator == "-" or operator == "+") then
    local value = constant_numeric(expr.operand or expr.arg)
    if value ~= nil then return operator == "-" and -value or value end
  end
  return nil
end
N.constant_numeric = constant_numeric

local function of_list(expr)
  if type(expr) ~= "table" then return false end
  local kind = expr.kind
  return kind == "of_list" or kind == "variable_list" or
    kind == "sas_of_list" or kind == "VariableList"
end

local function copy_table(tbl)
  local out = {}
  for k, v in pairs(tbl or {}) do out[k] = v end
  return out
end

local function append(target, more)
  if type(more) == "table" then
    for _, item in ipairs(more) do target[#target + 1] = item end
  end
end

--- Lower an already-typed call to SQL-neutral IR; NOT to an SQL expression.
--- `ctx.missing.resolve_numeric_function` is an optional semantic/missing.lua
--- integration hook: (rule_key, args, ctx, call) -> metadata, diagnostics.
--- With no hook, symbolic rule metadata is carried unchanged for later lowering.
---@param call table
---@param ctx table|nil
---@return table|nil, table
function N.lower(call, ctx)
  ctx = ctx or {}
  if type(call) ~= "table" then
    return nil, {diagnostic("FUNC-007", "error", "Invalid numeric function call node", ctx.span)}
  end

  local args = call.args or call.arguments
  local name = call.name or call.function_name
  local span = call.span or ctx.span
  if type(args) ~= "table" then
    return nil, {diagnostic("FUNC-007", "error", "Numeric function call has no argument list", span)}
  end
  if not N.lookup(name) then
    return nil, {diagnostic("FUNC-001", "error",
      "Unsupported numeric function '" .. original_name(name) .. "'", span)}
  end
  for _, arg in ipairs(args) do
    if of_list(arg) then
      return nil, {diagnostic("FUNC-009", "error",
        "OF variable lists must be expanded and type-checked before lowering '" ..
        original_name(name) .. "'", span, {},
        {"Expand the SAS variable list in semantic analysis using declaration order."})}
    end
  end

  local local_ctx = copy_table(ctx)
  local_ctx.span = span
  local arg_types = {}
  for i, expr in ipairs(args) do
    local arg_type = call.arg_types and call.arg_types[i]
    if arg_type == nil and type(ctx.type_of) == "function" then
      arg_type = ctx.type_of(expr, ctx)
    end
    arg_types[i] = arg_type or literal_type(expr) or "unknown"
  end
  local resolved, diagnostics = N.resolve(name, arg_types, local_ctx)
  if not resolved then return nil, diagnostics end

  -- A SAS ROUND unit is a *positive multiple* such as 0.01 (NOT a count
  -- of decimal digits). Never translate ROUND(x, 0.01) as SQL ROUND(x, 0.01).
  if resolved.name == "ROUND" and #args == 2 then
    local value = constant_numeric(args[2])
    if value ~= nil and value <= 0 then
      diagnostics[#diagnostics + 1] = diagnostic(
        "FUNC-008", "error", "ROUND's rounding-unit must be positive", span,
        {}, {"Use a strictly positive rounding multiple, e.g. 0.01."})
    end
  end
  if has_errors(diagnostics) then return nil, diagnostics end

  -- In the shared semantic/missing module SUM(arity) specifies exactly when
  -- a special missing tag survives and when all-missing -> ordinary dot.
  -- This module keeps the rule as metadata; it does NOT collapse/emit a tag.
  local Missing = require('sas2pyspark.semantic.missing')
  local missing_module = ctx.missing or Missing
  local policy_descriptor, policy_errors = Missing.normalize_policy({
    missing_policy=resolved.missing_policy, strict=ctx.strict or (ctx.options and ctx.options.strict),
  })
  append(diagnostics, policy_errors)
  if has_errors(diagnostics) then return nil, diagnostics end
  local missing = {
    rule = resolved.missing_rule, policy = resolved.missing_policy,
    representation = Missing.required_representation({type='numeric'}, policy_descriptor),
  }
  if resolved.name == 'SUM' then
    local rule, issue = Missing.sum_rule(#args)
    if issue then append(diagnostics, {issue}) end
    missing.semantic_rule = rule
  end
  -- The missing module, not this registry, decides whether collapse of an
  -- observed .A/.Z literal is merely lossy or a strict-mode error. Literal
  -- annotations are source-semantic facts; emitted SQL uses those rules later.
  local _, literal_diagnostics = Missing.analyze_expr(
    {kind='call', name=resolved.name, args=args, span=span}, {}, policy_descriptor)
  append(diagnostics, literal_diagnostics)
  if type(missing_module) == "table" and
      type(missing_module.resolve_numeric_function) == "function" then
    local custom, issues = missing_module.resolve_numeric_function(
      resolved.missing_rule, args, ctx, call)
    append(diagnostics, issues)
    if type(custom) == "table" then
      for key, value in pairs(custom) do missing[key] = value end
      missing.rule = missing.rule or resolved.missing_rule
      missing.policy = missing.policy or resolved.missing_policy
    end
  end
  if has_errors(diagnostics) then return nil, diagnostics end

  local lowered_args = {}
  for i, input_expr in ipairs(args) do
    if type(ctx.lower_expr) == "function" then
      local ir_expr, issues = ctx.lower_expr(input_expr, ctx)
      append(diagnostics, issues)
      if ir_expr == nil and not has_errors(diagnostics) then
        diagnostics[#diagnostics + 1] = diagnostic(
          "FUNC-010", "error", "Argument " .. i .. " of '" ..
          resolved.source_name .. "' could not be lowered", span)
      end
      lowered_args[i] = ir_expr
    else
      -- The expression lowering pass has already lowered each argument.
      lowered_args[i] = input_expr
    end
  end
  if has_errors(diagnostics) then return nil, diagnostics end
  if resolved.name == "ROUND" and #lowered_args == 1 then
    lowered_args[2] = {
      kind = "Literal", value = 1, value_type = "numeric", synthetic = true,
      span = span,
    }
  end

  -- The emitter must preserve these symbolic operation keys and is forbidden
  -- to use unqualified SQL aggregate SUM/AVG/MIN/MAX for a row-wise operation.
  local ir = {
    kind = "numeric_function",
    function_kind = "scalar",
    name = resolved.name,
    source_name = resolved.source_name,
    span = span,
    args = lowered_args,
    op = resolved.op,
    emitter_key = resolved.emitter_key,
    result_type = resolved.return_type,
    missing_rule = resolved.missing_rule,
    missing = missing,
    semantics = copy_table(resolved.semantics),
    support_level = resolved.support_level,
    authoritative = resolved.authoritative,
  }
  ir.semantics.original_argument_count = #args
  return ir, diagnostics
end


--- Render a fully resolved numeric_function IR through a dialect capability.
--- This is a bridge only: numeric.lua does not decide SQL syntax.
--- @param args string[] Already-emitted child SQL expressions
--- @param node table Lowered semantic numeric_function IR
--- @param ctx table Expression emitter context
--- @return string|nil, table Diagnostics
function N.emit(args, node, ctx)
  ctx = ctx or {}
  if type(node)~='table' or (node.kind~='numeric_function' and node.kind~='NumericFunction') then
    return nil, {diagnostic('FUNC-011','error','Expected resolved numeric-function IR',node and node.span)}
  end
  local spec = N.lookup(node.name)
  if not spec or spec.emitter_key ~= node.emitter_key or spec.op ~= node.op then
    return nil, {diagnostic('FUNC-012','error','Numeric IR registry signature is missing or inconsistent',node.span)}
  end
  if type(ctx.dialect)~='table' or type(ctx.dialect.render_numeric_function)~='function' then
    return nil, {diagnostic('DIA-NUM-005','error','Dialect lacks render_numeric_function hook',node.span)}
  end
  local sql, more = ctx.dialect:render_numeric_function(node.emitter_key, args, node, ctx)
  if more and more.code then more={more} end
  local diagnostics=type(more)=='table' and more or {}
  if type(sql)~='string' or sql=='' then
    if #diagnostics==0 then
      diagnostics={diagnostic('DIA-NUM-006','error','Dialect numeric hook returned no SQL',node.span)}
    end
    return nil, diagnostics
  end
  for _, issue in ipairs(diagnostics) do
    if issue.severity=='error' then return nil,diagnostics end
  end
  return sql, diagnostics
end

return N
