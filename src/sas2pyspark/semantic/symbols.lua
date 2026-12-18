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

--- SAS variable and dataset symbols. No SQL dialect or type inference lives here.
--- @module sas2pyspark.semantic.symbols
local S = {}
local Scope = {}
Scope.__index = Scope

local function copy(t)
  local result = {}
  if t then for k, v in pairs(t) do result[k] = v end end
  return result
end

local function identifier(name)
  if type(name) == "table" then
    if name.key and not name.raw then name = copy(name); name.raw = name.key end
    if name.raw then
      local result = copy(name)
      result.key = string.lower(tostring(result.key or result.raw))
      return result
    end
    error("identifier needs raw or key spelling")
  end
  assert(type(name) == "string", "identifier must be a string or Identifier")
  local quote, contents = name:match("^(['\"])(.*)%1[nN]$")
  if quote then
    contents = contents:gsub(quote .. quote, quote)
    return { raw = name, key = string.lower(contents), quoted = true, value = contents }
  end
  return { raw = name, key = string.lower(name), quoted = false, value = name }
end
S.identifier = identifier

local function diagnostic(code, severity, message, span, notes)
  return { code = code, severity = severity, message = message,
    span = span, notes = notes or {}, hints = {} }
end

local function split_dataset_ref(raw)
  -- Only an unquoted dot separates libref and member; dots inside name
  -- literals belong to the member name, not to the SAS library namespace.
  local quote, start, split = nil, nil, nil
  local i = 1
  while i <= #raw do
    local c = raw:sub(i, i)
    if quote then
      if c == quote then
        if raw:sub(i + 1, i + 1) == quote then i = i + 1
        else quote = nil end
      end
    elseif c == "'" or c == '"' then quote = c
    elseif c == "." then
      assert(not split, "dataset reference contains more than one unquoted dot")
      split = i
    end
    i = i + 1
  end
  if split then return raw:sub(1, split - 1), raw:sub(split + 1) end
  return nil, raw
end

--- Dataset options are carried on the reference, but do not affect its identity.
--- @param ref string|table
--- @return table
function S.dataset_ref(ref)
  if type(ref) == "string" then
    local lib, member = split_dataset_ref(ref)
    return { raw = ref, libref = lib and identifier(lib) or nil,
      member = identifier(member), options = nil }
  end
  assert(type(ref) == "table", "dataset reference must be a string or table")
  local member = ref.member or ref.name
  if not member and ref.raw then
    local parsed = S.dataset_ref(ref.raw)
    member, ref = parsed.member, copy(ref)
    ref.libref = ref.libref or parsed.libref
  end
  assert(member, "dataset reference requires member/name/raw")
  local parsed = { raw = ref.raw, libref = ref.libref and identifier(ref.libref) or nil,
    member = identifier(member), options = ref.options, span = ref.span }
  return parsed
end

local function dataset_key(ref, default_libref)
  local r = S.dataset_ref(ref)
  return (r.libref and r.libref.key or string.lower(default_libref or "work")) .. "." .. r.member.key
end
S.dataset_key = dataset_key

-- Map before identity checks so every compiler phase sees the same table.
-- A bare SAS member belongs to WORK, including when read through TEMP.
function S.spark_dataset(name,schema)
  if not schema then return name end
  local lib,member=name:match('^([^.]+)%.(.*)$')
  lib=lib and lib:lower() or 'work'
  return ((lib=='work' or lib=='temp') and 'work' or schema)..'.'..(member or name)
end

local ATTRIBUTES = { "type", "length", "format", "informat" }
local function same_attribute(a, b)
  if a == b then return true end
  if type(a) ~= "table" or type(b) ~= "table" then return false end
  -- Store objects from types.lua; compare stable semantic identity when available.
  local ak, bk = a.key or a.kind or a.name, b.key or b.kind or b.name
  if ak ~= nil and bk ~= nil then return ak == bk end
  return false -- opaque type objects must not be guessed equivalent
end

--- @param fields table name/raw/identifier, type, length, format, informat, span...
function S.new_variable_symbol(fields)
  assert(type(fields) == "table", "variable symbol needs fields")
  local id = identifier(fields.identifier or fields.name or fields.raw)
  local sym = copy(fields)
  sym.kind = "variable"
  sym.identifier = id
  sym.name = id.raw
  sym.raw = id.raw
  sym.key = id.key
  sym.span = fields.span or fields.declaration_span or fields.source_span
  sym.declaration_span = fields.declaration_span or sym.span
  sym.temporary = not not fields.temporary
  sym.automatic = not not fields.automatic
  if fields.output ~= nil then sym.output = fields.output
  else sym.output = not (sym.temporary or sym.automatic) end
  sym.provenance = {}
  if fields.provenance then
    for i, p in ipairs(fields.provenance) do sym.provenance[i] = p end
  end
  sym.declarations = fields.declarations and copy(fields.declarations) or {
    { span = sym.declaration_span, raw = id.raw, attributes = {
      type = sym.type, length = sym.length, format = sym.format, informat = sym.informat } }
  }
  sym.conflicts = fields.conflicts and copy(fields.conflicts) or {}
  return sym
end

--- @param ref string|table
--- @param schema table|nil a known schema, or {state='unknown'}
function S.new_dataset_symbol(ref, schema)
  local r = S.dataset_ref(ref)
  local sym = { kind = "dataset", ref = r, key = dataset_key(r),
    raw = r.raw, options = r.options, span = r.span,
    schema = nil, schema_state = "unknown", variables = {}, variable_index = {} }
  if schema ~= nil and schema.state ~= "unknown" then
    local vars = schema.variables or schema.columns or schema
    assert(type(vars) == "table", "known schema must have an ordered variables array")
    sym.schema_state = "known"
    sym.schema = schema
    for _, field in ipairs(vars) do
      local v = S.new_variable_symbol(field)
      if not sym.variable_index[v.key] then
        sym.variables[#sym.variables + 1] = v
        sym.variable_index[v.key] = v
      else
        -- Duplicate fields cannot be represented as distinct SAS variable names.
        sym.schema_conflicts = sym.schema_conflicts or {}
        sym.schema_conflicts[#sym.schema_conflicts + 1] = {
          code = "SEM-DUPLICATE-SCHEMA-VARIABLE", first = sym.variable_index[v.key], second = v }
      end
    end
  end
  return sym
end

--- Scopes isolate compiler units (e.g. DATA step vs PROC SQL), not blocks
--- within one DATA step: IF and DO do not create lexical variable scopes.
function S.new_scope(parent, opts)
  opts = opts or {}
  return setmetatable({ kind = opts.kind or "data_step", parent = parent,
    opts = opts, variables = {}, variable_order = {}, datasets = {}, dataset_order = {},
    diagnostics = {}, unresolved = {} }, Scope)
end

local function record_diag(scope, diag)
  scope.diagnostics[#scope.diagnostics + 1] = diag
  return diag
end

function Scope:define_variable(sym)
  assert(sym and sym.kind == "variable", "define_variable expects VariableSymbol")
  local existing = self.variables[sym.key]
  if not existing then
    sym.declaration_order = #self.variable_order + 1
    self.variables[sym.key] = sym
    self.variable_order[#self.variable_order + 1] = sym
    return sym, {}
  end
  local diags = {}
  for _, attr in ipairs(ATTRIBUTES) do
    local old, new = existing[attr], sym[attr]
    if old == nil then existing[attr] = new
    elseif new ~= nil and not same_attribute(old, new) then
      local conflict = { attribute = attr, first_value = old, second_value = new,
        first_span = existing.attribute_spans and existing.attribute_spans[attr]
          or existing.declaration_span,
        second_span = sym.attribute_spans and sym.attribute_spans[attr]
          or sym.declaration_span,
        first_symbol = existing, second_symbol = sym }
      existing.conflicts[#existing.conflicts + 1] = conflict
      local d = diagnostic("SEM-CONFLICTING-ATTRIBUTE", "error",
        "conflicting " .. attr .. " for SAS variable " .. existing.name,
        conflict.second_span, {
          { message = "previous declaration", span = conflict.first_span },
          { message = "conflicting declaration", span = conflict.second_span } })
      diags[#diags + 1] = record_diag(self, d)
    end
  end
  for _, p in ipairs(sym.provenance) do existing.provenance[#existing.provenance + 1] = p end
  for _, d in ipairs(sym.declarations) do existing.declarations[#existing.declarations + 1] = d end
  -- A variable defined as a real PDV column is not hidden merely because a
  -- later reference uses a temporary flag; explicit projection remains possible.
  existing.output = existing.output or sym.output
  return existing, diags
end

function Scope:lookup_variable(name)
  local sym = self.variables[identifier(name).key]
  if sym then return sym end
  if self.parent and self.opts.inherit_variables then return self.parent:lookup_variable(name) end
  return nil
end

function Scope:ordered_variables()
  local result = {}
  for i, v in ipairs(self.variable_order) do result[i] = v end
  return result
end

function Scope:output_variables()
  local result = {}
  for _, v in ipairs(self.variable_order) do
    if v.output then result[#result + 1] = v end
  end
  return result
end

function Scope:define_dataset(sym)
  assert(sym and sym.kind == "dataset", "define_dataset expects DatasetSymbol")
  local key = dataset_key(sym.ref, self.opts.default_libref)
  local old = self.datasets[key]
  if not old then self.dataset_order[#self.dataset_order + 1] = sym end
  self.datasets[key] = sym
  return sym
end

function Scope:lookup_dataset(ref)
  local sym = self.datasets[dataset_key(ref, self.opts.default_libref)]
  if sym then return sym end
  if self.parent then return self.parent:lookup_dataset(ref) end
  return nil
end

function Scope:child(kind)
  return S.new_scope(self, { kind = kind, default_libref = self.opts.default_libref,
    inherit_variables = false })
end

--- Import a known input schema into the PDV, preserving first occurrence order.
--- Unknown schemas are recorded rather than interpreted as zero columns.
--- @return table|nil imported symbols (nil if unknown), diagnostics
function Scope:import_dataset(dataset)
  assert(dataset and dataset.kind == "dataset", "import_dataset expects DatasetSymbol")
  self:define_dataset(dataset)
  if dataset.schema_state == "unknown" then
    local unresolved = { kind = "input_schema", dataset = dataset,
      reason = "schema metadata is unavailable", span = dataset.span }
    self.unresolved[#self.unresolved + 1] = unresolved
    return nil, { record_diag(self, diagnostic("SEM-UNKNOWN-SCHEMA", "warning",
      "cannot determine variables for dataset " .. dataset.key, dataset.span)) }
  end
  local imported, diags = {}, {}
  for _, field in ipairs(dataset.variables) do
    local v = S.new_variable_symbol(field)
    v.provenance[#v.provenance + 1] = {
      dataset_key = dataset_key(dataset.ref, self.opts.default_libref),
      dataset_ref = dataset.ref, variable_key = field.key,
      variable_span = field.declaration_span, dataset_span = dataset.span }
    local defined, errors = self:define_variable(v)
    imported[#imported + 1] = defined
    for _, d in ipairs(errors) do diags[#diags + 1] = d end
  end
  return imported, diags
end

--- Schema provider is deliberately injected. Function provider(ref) or
--- object:get_schema(ref). nil and {state='unknown'} mean unavailable.
--- Provider failures become diagnostics, not false empty schemas.
function S.load_schema(dataset_ref, schema_provider)
  local ref = S.dataset_ref(dataset_ref)
  if not schema_provider then
    return { state = "unknown" }, { diagnostic("SEM-UNKNOWN-SCHEMA", "warning",
      "no schema provider for " .. dataset_key(ref), ref.span) }
  end
  local callable
  if type(schema_provider) == "function" then callable = function() return schema_provider(ref) end
  elseif type(schema_provider) == "table" and type(schema_provider.get_schema) == "function" then
    callable = function() return schema_provider:get_schema(ref) end
  else error("schema_provider must be a callback or object with get_schema") end
  local ok, schema, provider_diagnostics = pcall(callable)
  if not ok then
    return { state = "unknown" }, { diagnostic("SEM-SCHEMA-PROVIDER-ERROR", "error",
      "schema provider failed for " .. dataset_key(ref) .. ": " .. tostring(schema), ref.span) }
  end
  local diagnostics = copy(provider_diagnostics)
  if schema == nil or type(schema) ~= "table" or schema.state == "unknown" then
    diagnostics[#diagnostics + 1] = diagnostic("SEM-UNKNOWN-SCHEMA", "warning",
      "schema is unknown for " .. dataset_key(ref), ref.span)
    return { state = "unknown" }, diagnostics
  end
  local vars = schema.variables or schema.columns or schema
  if type(vars) ~= "table" then
    diagnostics[#diagnostics + 1] = diagnostic("SEM-INVALID-SCHEMA", "error",
      "schema provider returned invalid metadata for " .. dataset_key(ref), ref.span)
    return { state = "unknown" }, diagnostics
  end
  -- Even an intentionally empty known schema has an explicit state.
  if schema.state == "known" then return schema, diagnostics end
  return { state = "known", variables = vars }, diagnostics
end

return S
