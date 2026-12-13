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

--- Schema-driven, deterministic traversal of SAS ASTs.
-- Requires sas2pyspark.ast.nodes.child_fields(tag) -> ordered descriptors.
-- Each descriptor is a field name ("condition") or a table:
--   { name = "statements", kind = "list" }   -- ordered AST node array
--   { name = "otherwise", kind = "node", optional = true }
-- `kind` can be omitted when a non-nil value makes it unambiguous.
-- `optional` defaults to false for singleton nodes. Lists can lose entries.
-- A missing/unknown tag in non-strict mode is traversed by sorted field name,
-- descending only into AST-shaped values (and arrays of AST nodes).
-- `ctx.strict = true` turns unknown tags into errors (internal AST invariant).
-- Callback convention: enter_<tag>(node, ctx), leave_<tag>(node, ctx),
-- with fallbacks enter(node, ctx), leave(node, ctx). A callback may return
-- V.SKIP from enter to suppress descendants (leave still runs).
-- Transform handlers use transform_<tag>(node, ctx) or transform(node, ctx),
-- are invoked POSTORDER, and may return a replacement node, V.REMOVE, or nil
-- (nil means unchanged). Removal is allowed only in lists or optional fields.
-- No callbacks, node tables, or traversal state are mutated by this module.
local N = require("sas2pyspark.ast.nodes")
local V = {}
V.SKIP = {}   -- sentinel for walk/visit
V.REMOVE = {} -- sentinel for transform

local function is_node(value)
  return type(value) == "table" and type(value.tag) == "string"
end

local function schema_fields(node, strict)
  local fields = N.child_fields(node.tag)
  if fields ~= nil then
    assert(type(fields) == "table", "child_fields must return a list for " .. node.tag)
    local descriptors, seen = {}, {}
    for i, entry in ipairs(fields) do
      local d = type(entry) == "string" and { name = entry } or entry
      assert(type(d) == "table" and type(d.name) == "string",
        "invalid child descriptor for " .. node.tag .. " at position " .. i)
      assert(not seen[d.name], "duplicate child descriptor " .. d.name .. " in " .. node.tag)
      seen[d.name] = true
      assert(d.kind == nil or d.kind == "node" or d.kind == "list",
        "invalid child kind for " .. node.tag .. "." .. d.name)
      descriptors[#descriptors + 1] = d
    end
    return descriptors
  end
  if strict then error("unknown AST tag: " .. node.tag, 3) end
  -- Non-strict fallback is deliberately not a silent leaf: inspect all
  -- AST-shaped children, sorted for deterministic diagnostics.
  local keys = {}
  for key, value in pairs(node) do
    if key ~= "tag" and (is_node(value) or type(value) == "table") then
      if is_node(value) then
        keys[#keys + 1] = key
      elseif #value > 0 then
        for _, item in ipairs(value) do
          if is_node(item) then keys[#keys + 1] = key; break end
        end
      end
    end
  end
  table.sort(keys, function(a, b)
    if type(a) == type(b) then return a < b end
    return type(a) < type(b)
  end)
  local out = {}
  for _, key in ipairs(keys) do
    out[#out + 1] = { name = key, kind = is_node(node[key]) and "node" or "list", optional = true }
  end
  return out
end

local function children(node, strict)
  local result = {}
  for _, d in ipairs(schema_fields(node, strict)) do
    local value = node[d.name]
    if value ~= nil then
      local kind = d.kind or (is_node(value) and "node" or "list")
      if kind == "node" then
        assert(is_node(value), "expected AST node at " .. node.tag .. "." .. d.name)
        result[#result + 1] = { value, d, nil }
      else
        assert(type(value) == "table" and not is_node(value),
          "expected AST node list at " .. node.tag .. "." .. d.name)
        for i = 1, #value do
          assert(is_node(value[i]), "expected AST node at " .. node.tag .. "." .. d.name .. "[" .. i .. "]")
          result[#result + 1] = { value[i], d, i }
        end
      end
    end
  end
  return result
end

local function dispatch(callbacks, prefix, node, ctx)
  local fn = callbacks[prefix .. "_" .. node.tag] or callbacks[prefix]
  if fn ~= nil then
    assert(type(fn) == "function", "visitor callback must be a function: " .. prefix)
    return fn(node, ctx)
  end
end

local function traverse(root, callbacks, ctx, stop_at_first)
  assert(is_node(root), "expected AST root node")
  callbacks, ctx = callbacks or {}, ctx or {}
  local active, found
  active = {}
  local function recurse(node)
    assert(not active[node], "cycle detected in AST at " .. node.tag)
    active[node] = true
    -- Verify the schema before enter, including strict unknown-tag failures.
    local edges = children(node, ctx.strict == true)
    local result = dispatch(callbacks, "enter", node, ctx)
    if result ~= V.SKIP and not (stop_at_first and found ~= nil) then
      for _, edge in ipairs(edges) do
        recurse(edge[1])
        if stop_at_first and found ~= nil then break end
      end
    end
    local leave_result = dispatch(callbacks, "leave", node, ctx)
    active[node] = nil
    if stop_at_first and found == nil and leave_result ~= nil then found = leave_result end
    if stop_at_first and found == nil and result ~= nil and result ~= V.SKIP then found = result end
    return result
  end
  local result = recurse(root)
  return stop_at_first and found or result
end

--- Walk preorder (enter) and postorder (leave).
function V.walk(node, callbacks, ctx)
  traverse(node, callbacks, ctx, false)
end

--- Visit all nodes; return root handler's result (if any).
-- `visitor` supports enter_<tag>/leave_<tag> or generic enter/leave;
-- additionally visit_<tag>/visit for concise preorder visitor passes.
function V.visit(node, visitor, ctx)
  visitor = visitor or {}
  local function on_enter(n, c)
    local result = dispatch(visitor, "visit", n, c)
    if result == V.SKIP then return V.SKIP end
    local enter_result = dispatch(visitor, "enter", n, c)
    if enter_result == V.SKIP then return V.SKIP end
    return result ~= nil and result or enter_result
  end
  local callbacks = { enter = on_enter, leave = function(n, c)
    return dispatch(visitor, "leave", n, c)
  end }
  -- Suppress inherited specialized dispatch: all enter callbacks must pass
  -- through on_enter so visit_<tag> is never accidentally skipped.
  return traverse(node, callbacks, ctx, false)
end

--- Clone on change, keeping original AST and untouched metadata untouched.
function V.transform(root, transformer, ctx)
  assert(is_node(root), "expected AST root node")
  transformer, ctx = transformer or {}, ctx or {}
  local active = {}
  local function recurse(node)
    assert(not active[node], "cycle detected in AST at " .. node.tag)
    active[node] = true
    local schema = schema_fields(node, ctx.strict == true)
    local copy
    local function writable()
      if not copy then
        copy = {}
        for k, v in pairs(node) do copy[k] = v end
      end
      return copy
    end
    for _, d in ipairs(schema) do
      local value = node[d.name]
      if value ~= nil then
        local kind = d.kind or (is_node(value) and "node" or "list")
        if kind == "node" then
          assert(is_node(value), "expected AST node at " .. node.tag .. "." .. d.name)
          local new_child = recurse(value)
          if new_child == V.REMOVE then
            assert(d.optional == true, "cannot remove required child " .. node.tag .. "." .. d.name)
            writable()[d.name] = nil
          elseif new_child ~= value then writable()[d.name] = new_child end
        else
          assert(type(value) == "table" and not is_node(value),
            "expected AST node list at " .. node.tag .. "." .. d.name)
          local result, changed = {}, false
          for i = 1, #value do
            assert(is_node(value[i]), "expected AST node at " .. node.tag .. "." .. d.name .. "[" .. i .. "]")
            local updated = recurse(value[i])
            if updated ~= V.REMOVE then result[#result + 1] = updated end
            if updated ~= value[i] then changed = true end
          end
          if changed then writable()[d.name] = result end
        end
      end
    end
    local updated = copy or node
    local handler = transformer["transform_" .. node.tag] or transformer.transform or transformer[node.tag]
    if handler then
      assert(type(handler) == "function", "transform callback must be a function")
      local replacement = handler(updated, ctx)
      if replacement ~= nil then
        assert(replacement == V.REMOVE or is_node(replacement), "transform must return an AST node, REMOVE or nil")
        updated = replacement
      end
    end
    active[node] = nil
    return updated
  end
  local result = recurse(root)
  assert(result ~= V.REMOVE, "cannot remove AST root")
  return result
end

--- Collect matching nodes in source-order preorder.
function V.collect(node, predicate, ctx)
  assert(type(predicate) == "function", "predicate must be a function")
  local result = {}
  V.walk(node, { enter = function(n, c)
    if predicate(n, c) then result[#result + 1] = n end
  end }, ctx)
  return result
end

--- Find first matching node in source-order preorder, without visiting later nodes.
function V.find_first(node, predicate, ctx)
  assert(type(predicate) == "function", "predicate must be a function")
  local found, active = nil, {}
  ctx = ctx or {}
  local function recurse(n)
    if found then return end
    assert(not active[n], "cycle detected in AST at " .. n.tag)
    active[n] = true
    local edges = children(n, ctx.strict == true)
    if predicate(n, ctx) then found = n
    else
      for _, edge in ipairs(edges) do
        recurse(edge[1])
        if found then break end
      end
    end
    active[n] = nil
  end
  assert(is_node(node), "expected AST root node")
  recurse(node)
  return found
end

return V
