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

--- SAS missing-value semantics, independent of SQL dialect and SQL text.
-- Missing values are tagged objects; nil is never used as a SAS value.
-- Public rules are declarative and may be lowered through dialect primitives.
local M = {}

local function diagnostic(code, severity, message, span, notes, hints)
  return { code = code, severity = severity, message = message,
           span = span, notes = notes or {}, hints = hints or {} }
end

local function canonical_code(code)
  if type(code) ~= 'string' then return nil end
  code = code:upper()
  if code == '.' or code == '._' or code:match('^%.[A-Z]$') then return code end
  return nil
end

--- Stable SAS ordering: ._ < . < .A < ... < .Z < any finite number.
local function rank(code)
  if code == '._' then return 0 end
  if code == '.' then return 1 end
  if type(code) == 'string' and code:match('^%.[A-Z]$') then
    return code:byte(2) - string.byte('A') + 2
  end
  return nil
end

function M.numeric(code)
  local valid = canonical_code(code)
  if not valid then return nil, diagnostic('SEM-MISS-001', 'error', 'Invalid SAS numeric missing code: ' .. tostring(code)) end
  return { kind = 'MissingValue', family = 'numeric', code = valid,
           order_rank = rank(valid), is_special = valid ~= '.' }
end

function M.character_blank()
  return { kind = 'MissingValue', family = 'character',
           code = 'blank', padding = 'right', blank_only = true,
           length_dependent = true }
end

local function missing_value(value)
  return type(value) == 'table' and value.kind == 'MissingValue'
end

local function literal_missing(node)
  if missing_value(node) then return node end
  if type(node) ~= 'table' then return nil end
  if missing_value(node.value) then return node.value end
  local kind = (node.kind or node.tag or node.type or ''):lower()
  if kind == 'missing_literal' or kind == 'numeric_missing_literal' then
    local v = node.code or node.value or '.'
    if type(v) == 'string' then return M.numeric(v) end
  elseif kind == 'character_missing_literal' or kind == 'character_blank' then
    return M.character_blank()
  elseif kind == 'numeric_literal' or kind == 'number_literal' then
    local v = node.value or node.raw
    if type(v) == 'string' and canonical_code(v) then return M.numeric(v) end
  end
  return nil
end

function M.is_missing_literal(node)
  return literal_missing(node) ~= nil
end

--- Sort key is a semantic descriptor, not the target database's NULL order.
function M.numeric_sort_key(value)
  if missing_value(value) then
    if value.family ~= 'numeric' then return nil, 'Expected numeric value' end
    return { group = 0, rank = rank(value.code) }
  end
  if type(value) == 'number' and value == value then return { group = 1, value = value } end
  return nil, 'Expected number or numeric MissingValue'
end

function M.numeric_compare(lhs, rhs)
  local a, ea = M.numeric_sort_key(lhs)
  local b, eb = M.numeric_sort_key(rhs)
  if not a or not b then return nil, ea or eb end
  if a.group ~= b.group then return a.group < b.group and -1 or 1 end
  local x, y = a.group == 0 and a.rank or a.value, b.group == 0 and b.rank or b.value
  if x == y then return 0 end
  return x < y and -1 or 1
end

local ops = {
  ['='] = 'eq', ['=='] = 'eq', EQ = 'eq',
  ['^='] = 'ne', ['~='] = 'ne', ['!='] = 'ne', ['<>'] = 'ne', NE = 'ne',
  ['<'] = 'lt', LT = 'lt', ['<='] = 'le', LE = 'le', ['=<'] = 'le',
  ['>'] = 'gt', GT = 'gt', ['>='] = 'ge', GE = 'ge', ['=>'] = 'ge',
}
local function normalize_op(op)
  if type(op) ~= 'string' then return nil end
  return ops[op:upper()] or ops[op]
end

local function type_family(t)
  if type(t) == 'string' then
    local s = t:lower()
    if s == 'numeric' or s == 'number' or s == 'date' or s == 'datetime' or s == 'time' then return 'numeric' end
    if s == 'character' or s == 'char' or s == 'varchar' or s == 'string' then return 'character' end
  elseif type(t) == 'table' then
    return type_family(t.family or t.sas_type or t.type or t.kind)
  end
  return 'unknown'
end

function M.normalize_policy(opts)
  opts = opts or {}
  if type(opts) == 'string' then opts = { missing_policy = opts } end
  local mode = opts.missing_policy or opts.mode or 'collapse'
  if mode ~= 'collapse' and mode ~= 'preserve' then
    return nil, { diagnostic('SEM-MISS-002', 'error', 'Unknown missing policy: ' .. tostring(mode)) }
  end
  return { mode = mode, strict = opts.strict == true,
    -- In preserve mode this is a capability/request, not a dialect decision.
    require_auxiliary_code = mode == 'preserve',
    special_code_domain = { '._', '.', '.A', '.Z' },
    character = { missing = 'all_blank', padding = 'right_to_declared_length',
                  preserve_blank_vs_null = true, empty_string_is_dialect_sensitive = true },
    loss = mode == 'collapse' and {
      'Distinct numeric missing classes (._, ., .A through .Z) merge into one SQL NULL.',
      'Exact comparisons between numeric missing classes cannot be reconstructed.',
      'SAS numeric missing ordering and two-valued comparisons do not follow SQL NULL rules.',
      'SAS numeric missing values are false in Boolean contexts; SQL NULL is unknown.',
      'Blank-padded character missing may differ from empty string and SQL NULL.',
      'Round-trip reconstruction of original numeric missing codes is impossible.'
    } or {} }
end

--- Description for a comparison; rhs may be a literal node, MissingValue, or type descriptor.
function M.compare_semantics(op, lhs_type, rhs)
  local normalized = normalize_op(op)
  if not normalized then
    return nil, diagnostic('SEM-MISS-003', 'error', 'Unsupported comparison operator: ' .. tostring(op))
  end
  local lhs_family = type_family(lhs_type)
  local rhs_missing = literal_missing(rhs)
  local rhs_family = rhs_missing and rhs_missing.family or type_family(rhs)
  return {
    kind = 'sas_comparison', op = normalized, lhs_family = lhs_family,
    rhs_family = rhs_family, rhs_missing = rhs_missing,
    truth_domain = { false, true }, null_propagates = false,
    relation = lhs_family == 'character' and 'sas_character_padded_collation' or 'sas_numeric_total_order',
    missing_order = lhs_family == 'numeric' and '._ < . < .A ... < .Z < all numbers' or nil,
    -- SQL lowering must construct a total comparison, not raw comparisons with NULL.
    lowering = { primitive = 'sas_total_compare', operator = normalized,
                 requires_missing_tag = lhs_family == 'numeric' or rhs_family == 'numeric',
                 right_pad_characters = lhs_family == 'character' or rhs_family == 'character' },
    caution = 'SQL NULL comparison produces UNKNOWN; SAS missing comparisons produce true or false.'
  }
end

function M.is_missing_rule(t)
  local family = type_family(t)
  return { kind = 'sas_is_missing', family = family, truth_domain = { false, true },
    lowering = { primitive = 'sas_missing_predicate',
      mode = family == 'character' and 'all_blank_after_right_padding' or
             family == 'numeric' and 'any_numeric_missing_code' or 'type_dispatch' } }
end

function M.truthiness_rule(t)
  local family = type_family(t)
  if family ~= 'numeric' then
    return nil, diagnostic('SEM-MISS-004', 'error', 'SAS Boolean context requires numeric value; explicit conversion/type resolution needed')
  end
  return { kind = 'sas_truthiness', family = 'numeric',
    true_when = 'nonmissing_and_nonzero', false_when = { 'numeric_missing', 'zero' },
    truth_domain = { false, true },
    lowering = { primitive = 'sas_numeric_truthiness' } }
end

function M.truthy(value)
  if missing_value(value) then return false end
  if type(value) == 'number' then return value ~= 0 and value == value end
  return nil, 'Requires resolved SAS numeric value'
end

function M.evaluate_compare(op, lhs, rhs)
  local normalized = normalize_op(op)
  if not normalized then return nil, 'Invalid operator' end
  local c, err = M.numeric_compare(lhs, rhs)
  if not c then return nil, err end
  local predicates = { eq = c == 0, ne = c ~= 0, lt = c < 0,
                       le = c <= 0, gt = c > 0, ge = c >= 0 }
  return predicates[normalized]
end

--- SUM with two or more arguments returns ordinary . when all are missing;
--- with a single argument it preserves the original special missing code.
function M.sum_rule(arity)
  if type(arity) ~= 'number' or arity < 1 or arity % 1 ~= 0 then
    return nil, diagnostic('SEM-MISS-005', 'error', 'SAS SUM requires one or more arguments')
  end
  return { kind = 'sas_rowwise_sum', arity = arity,
    ignore_missing = true, all_missing = arity == 1 and 'return_original_argument' or 'ordinary_numeric_missing',
    lowering = { primitive = 'sas_rowwise_sum', arity = arity, count_nonmissing = true } }
end

function M.evaluate_sum(...)
  local args = { ... }
  if #args == 0 then return nil, 'SAS SUM requires an argument' end
  if #args == 1 then return args[1] end
  local sum, count = 0, 0
  for i = 1, #args do
    if not missing_value(args[i]) then
      if type(args[i]) ~= 'number' then return nil, 'SAS SUM requires numeric arguments' end
      sum, count = sum + args[i], count + 1
    end
  end
  if count == 0 then return M.numeric('.') end
  return sum
end

function M.required_representation(variable, policy)
  policy = policy or M.normalize_policy()
  local family = type_family(variable)
  local name = type(variable) == 'table' and (variable.name or variable.key) or nil
  if family == 'numeric' then
    if policy.mode == 'preserve' then
      return { kind = 'numeric_value_with_missing_code', family = 'numeric', variable = name,
        fields = { { role = 'value', nullable = true },
                   { role = 'missing_code', nullable = true, domain = '._|.|.A..Z' } },
        invariants = { 'Exactly one of numeric value and missing code is present.',
                       'Missing code is one of ._, ., .A through .Z.' },
        requires = { 'dual_field_storage', 'total_order_comparison_primitives' },
        support_level = 2, lossless = true }
    end
    return { kind = 'nullable_numeric', family = 'numeric', variable = name,
      fields = { { role = 'value', nullable = true } },
      support_level = 2, lossless = false, lost = policy.loss }
  elseif family == 'character' then
    return { kind = 'character_with_blank_semantics', family = 'character', variable = name,
      length = type(variable) == 'table' and variable.length or nil,
      padding = 'right_to_declared_length', missing = 'all_blank',
      empty_string_is_dialect_sensitive = true,
      requires = { 'blank_predicate', 'pad_aware_comparison', 'empty_string_capability_check' },
      support_level = 2, lossless = 'conditional_on_dialect_and_length_metadata' }
  end
  return { kind = 'unresolved_missing_representation', family = family, variable = name,
           support_level = 3, lossless = false }
end

local function expr_kind(node)
  return type(node) == 'table' and (node.kind or node.tag or node.node_type) or nil
end
local function diagnostics_for_special(missing, policy, span)
  if not missing or missing.family ~= 'numeric' or policy.mode ~= 'collapse' then return nil end
  if missing.code == '.' then return nil end
  local severity = policy.strict and 'error' or 'warning'
  return diagnostic('SEM-MISS-LOSS-001', severity,
    'Collapsing SAS missing ' .. missing.code .. ' to SQL NULL loses its distinct missing code.',
    span, { 'Special numeric missing codes and ordinary . become indistinguishable.',
            'Comparisons and ordering among codes (for example .A versus .B) cannot be recovered.' },
    { 'Set missing_policy="preserve" and require code-column dialect support.' })
end

--- Annotate expressions in a parser-independent way, without mutating the AST.
--- Supported common shapes: literal, binary/comparison, unary, function/call,
--- variable/identifier; also recursively traverses `args`, `arguments`, etc.
function M.analyze_expr(expr, types, policy)
  types = types or {}
  policy = policy or M.normalize_policy()
  local annotations, diagnostics = {}, {}
  local seen = {}
  local function visit(node)
    if type(node) ~= 'table' or seen[node] then return end
    seen[node] = true
    local kind = expr_kind(node)
    local m = literal_missing(node)
    if m then
      annotations[#annotations + 1] = { node = node, kind = 'missing_literal', value = m,
        representation = M.required_representation({ type = m.family }, policy) }
      local d = diagnostics_for_special(m, policy, node.span)
      if d then diagnostics[#diagnostics + 1] = d end
    end
    local op = node.op or node.operator
    if op and normalize_op(op) then
      local left, right = node.left or node.lhs, node.right or node.rhs
      local left_type = (type(left) == 'table' and (left.resolved_type or left.sas_type))
      if not left_type and type(left) == 'table' then
        left_type = types[left.name or left.key or '']
      end
      local rule, d = M.compare_semantics(op, left_type or 'unknown', right)
      if rule then annotations[#annotations + 1] = { node = node, kind = 'comparison', rule = rule } end
      if d then d.span = node.span; diagnostics[#diagnostics + 1] = d end
    end
    if kind == 'is_missing' or kind == 'missing_predicate' then
      local operand = node.operand or node.expression or node.args and node.args[1]
      local operand_type = (type(operand) == 'table' and (operand.resolved_type or types[operand.name or operand.key or ''])) or 'unknown'
      annotations[#annotations + 1] = { node = node, kind = 'predicate', rule = M.is_missing_rule(operand_type) }
    end
    local fn = node.function_name or node.callee or node.name
    if (kind == 'call' or kind == 'function_call') and type(fn) == 'string' then
      if fn:upper() == 'SUM' then
        local args = node.args or node.arguments or {}
        local rule, d = M.sum_rule(#args)
        if rule then annotations[#annotations + 1] = { node = node, kind = 'function', rule = rule } end
        if d then d.span = node.span; diagnostics[#diagnostics + 1] = d end
      elseif fn:upper() == 'MISSING' then
        annotations[#annotations + 1] = { node = node, kind = 'predicate', rule = M.is_missing_rule('unknown') }
      end
    end
    -- Expected AST child slots; do not scan arbitrary tables such as source spans.
    for _, field in ipairs({ 'left', 'right', 'lhs', 'rhs', 'operand', 'expression', 'condition', 'test' }) do
      visit(node[field])
    end
    for _, field in ipairs({ 'args', 'arguments', 'elements' }) do
      if type(node[field]) == 'table' then
        for _, child in ipairs(node[field]) do visit(child) end
      end
    end
  end
  visit(expr)
  return annotations, diagnostics
end

return M
