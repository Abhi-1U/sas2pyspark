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

--- SQL-neutral IR for SAS DATA steps and PROC SQL.
--- All nodes are ordinary Lua tables. Never embed target SQL in IR.
--- IDs are monotone within an explicit compilation context; create one context per compile.
---@module sas2pyspark.ir.nodes
local I = {}

local next_context = 0
local default_context

--- Create a deterministic ID allocator. Use a fresh allocator for each compilation.
function I.context()
  next_context = next_context + 1
  return { next_id = 0 }
end

--- Reset the fallback allocator (mainly for small standalone consumers/tests).
function I.reset_ids() default_context = I.context() end
I.reset_ids()

local relational = {
  Scan=true, Filter=true, Compute=true, Project=true, Sort=true,
  Join=true, UnionAll=true, Aggregate=true, Window=true, Pivot=true,
  Output=true, RetainedVariable=true, Accumulator=true, LagQueue=true,
  ByGroupBoundary=true, ExplicitOutput=true, Sequence=true,
}
local expression = {
  Column=true, Literal=true, Missing=true, Call=true, Cast=true,
  MissingPredicate=true, Binary=true, Unary=true, Case=true,
}
local arity = {
  Scan=0, Filter=1, Compute=1, Project=1, Sort=1, Join=2,
  Aggregate=1, Window=1, Pivot=1, Output=1,
  RetainedVariable=1, Accumulator=1, LagQueue=1, ByGroupBoundary=1,
  ExplicitOutput=1, Sequence=1,
}
local stateful = { RetainedVariable=true, Accumulator=true, LagQueue=true,
  ByGroupBoundary=true, ExplicitOutput=true, Sequence=true }

-- Lowering's executable DAG is now a first-class IR representation.  The old
-- Program/Output constructors remain available for existing canonical clients.
-- SQL emitters and optimizers may continue using `input`/`Emit` unchanged.
local lowered = {
  IRProgram=true, IRSubgraph=true, OneRow=true, Values=true, Scan=true, Filter=true,
  Project=true, UnionAll=true, Compute=true, CountedLoop=true, LoopRows=true, Branch=true, BranchArm=true,
  BranchJoin=true, ReferenceId=true, WindowState=true, QueueState=true, GroupFlag=true, MatchMerge=true,
  Sort=true, Aggregate=true, Pivot=true, Procedure=true, RelationalQuery=true, Emit=true,
}
local lowered_expr = {
  literal=true, missing=true, variable=true, binary=true, unary=true,
  call=true, conditional=true, cast=true, between=true, in_list=true, like=true,
  is_missing=true,
}

local function copy(t)
  local r = {}
  if t then for k,v in pairs(t) do r[k]=v end end
  return r
end

local function make(kind, fields, inputs)
  local n = copy(fields)
  n.kind = kind
  n.inputs = inputs or n.inputs or {}
  local ctx = n.context or default_context
  n.context = nil -- allocator is transient, not part of serialized IR
  if n.id == nil then
    ctx.next_id = ctx.next_id + 1
    n.id = string.format("ir%04d", ctx.next_id)
  end
  -- Preserve explicit source metadata; no fabricated source spans.
  if n.origin == nil and n.span ~= nil then n.origin = { span = n.span } end
  return n
end

--- Shared construction path for validated semantic lowering.
--- `ctx.serial` is the allocator used by lowering, and ctx.nodes contains only
--- executable DAG nodes (not program/subgraph containers).
function I.lowered_node(ctx, kind, source, fields)
  assert(type(ctx)=="table" and type(ctx.serial)=="number" and
    type(ctx.nodes)=="table", "lowered_node needs lowering compilation context")
  assert(lowered[kind], "unknown lowered IR kind: "..tostring(kind))
  ctx.serial=ctx.serial+1
  local n=copy(fields)
  n.kind=kind
  n.id="ir_"..ctx.serial
  n.representation="lowered"
  if source and type(source.origin)=="table" and type(source.origin.span)=="table" then
    n.origin=copy(source.origin)
    n.origin.span=copy(source.origin.span)
  elseif source and type(source.span)=="table" then
    n.origin={span=copy(source.span),source_kind=source.kind or "semantic"}
  elseif kind~="IRProgram" then
    error("lowered IR node missing source span: "..kind)
  end
  if kind~="IRProgram" and kind~="IRSubgraph" then
    ctx.nodes[#ctx.nodes+1]=n
  end
  return n
end

local function unary(kind, input, fields)
  return make(kind, fields, {input})
end

function I.program(fields)
  local n = make("Program", fields)
  n.outputs = n.outputs or {}
  return n
end
function I.scan(fields) return make("Scan", fields, {}) end
function I.filter(input, predicate, fields)
  local n = unary("Filter", input, fields); n.predicate=predicate; return n
end
function I.compute(input, assignments, fields)
  local n = unary("Compute", input, fields); n.assignments=assignments; return n
end
function I.project(input, columns, fields)
  local n = unary("Project", input, fields); n.columns=columns; return n
end
function I.sort(input, keys, fields)
  local n = unary("Sort", input, fields); n.keys=keys; return n
end
function I.join(left, right, kind, condition, fields)
  local n = make("Join", fields, {left,right}); n.join_kind=kind
  n.condition=condition; return n
end
function I.union_all(inputs, fields)
  return make("UnionAll", fields, inputs)
end
function I.aggregate(input, group_keys, aggregates, fields)
  local n=unary("Aggregate",input,fields)
  n.group_keys=group_keys; n.aggregates=aggregates; return n
end
function I.window(input, windows, fields)
  local n=unary("Window",input,fields); n.windows=windows; return n
end
function I.pivot(input, spec, fields)
  local n=unary("Pivot",input,fields); n.spec=spec; return n
end
function I.output(input, target, fields)
  local n=unary("Output",input,fields); n.target=target; return n
end

--- Explicit state operations prevent unsafe conversion to scalar SQL expressions.
--- State specs must name the relevant variable versions and behavioral rules.
function I.retained_variable(input, spec, fields)
  local n=unary("RetainedVariable", input, fields); n.spec=spec; return n
end
function I.accumulator(input, spec, fields)
  local n=unary("Accumulator", input, fields); n.spec=spec; return n
end
function I.lag_queue(input, spec, fields)
  local n=unary("LagQueue", input, fields); n.spec=spec; return n
end
function I.by_group_boundary(input, spec, fields)
  local n=unary("ByGroupBoundary", input, fields); n.spec=spec; return n
end
function I.explicit_output(input, spec, fields)
  local n=unary("ExplicitOutput", input, fields); n.spec=spec; return n
end
function I.sequence(input, order, fields)
  local n=unary("Sequence", input, fields); n.order=order; return n
end

function I.expr(kind, fields)
  return make(kind, fields, {})
end
function I.column(version_id, fields)
  local n=I.expr("Column",fields); n.version_id=version_id; return n
end
function I.literal(value, type_, fields)
  local n=I.expr("Literal",fields); n.value=value; n.type=type_; return n
end
function I.missing(code, type_, fields)
  local n=I.expr("Missing",fields); n.code=code; n.type=type_; return n
end
function I.call(function_id, args, fields)
  local n=I.expr("Call",fields); n.function_id=function_id; n.args=args; return n
end

--- Structured ordering: keys = {{version_id=..., direction="asc"|"desc",
--- nulls="first"|"last"|"sas"}}, guarantee =
--- "none"|"assumed"|"derived"|"verified", provenance = string/table.
function I.order(keys, guarantee, provenance)
  return {keys=keys or {}, guarantee=guarantee or "none", provenance=provenance}
end

local function is_node(v)
  return type(v)=="table" and type(v.kind)=="string" and
    (relational[v.kind] or expression[v.kind] or lowered[v.kind] or v.kind=="Program")
end

--- Graph edges include inputs, output roots, and embedded expression nodes.
--- Raw metadata tables are recursively searched for expressions so validation
--- does not miss unresolved Column nodes inside nested window specifications.
function I.children(n)
  if type(n)~="table" then return {} end
  local out, seen_tbl, seen_node = {}, {}, {}
  local function visit(v)
    if type(v)~="table" or seen_tbl[v] then return end
    seen_tbl[v] = true
    if is_node(v) then
      if not seen_node[v] then out[#out+1]=v; seen_node[v]=true end
      return
    end
    for _,x in pairs(v) do visit(x) end
  end
  for k,v in pairs(n) do
    if k~="origin" and k~="span" and k~="schema" and
       k~="order" and k~="context" then visit(v) end
  end
  table.sort(out, function(a,b) return tostring(a.id)<tostring(b.id) end)
  return out
end

local function fail(code, n, explanation)
  return false, code .. " [" .. tostring(n and n.id or "?") .. "] " .. explanation
end
local function valid_order(order)
  if type(order)~="table" or type(order.keys)~="table" then return false end
  if not ({none=true,assumed=true,derived=true,verified=true})[order.guarantee] then return false end
  if order.guarantee~="none" and order.provenance==nil then return false end
  for _,key in ipairs(order.keys) do
    if type(key)~="table" or type(key.version_id)~="string" then return false end
    if key.direction and key.direction~="asc" and key.direction~="desc" then return false end
  end
  return true
end
local function versions(schema)
  local result={}
  if type(schema)~="table" then return nil end
  for _,c in ipairs(schema) do
    if type(c)~="table" or type(c.version_id)~="string" or
       c.version_id=="" or result[c.version_id] then return nil end
    result[c.version_id]=true
  end
  return result
end
local function collect_columns(root)
  local found, visited={},{}
  local function walk(x)
    if type(x)~="table" or visited[x] then return end
    visited[x]=true
    if x.kind=="Column" then found[#found+1]=x.version_id end
    for k,v in pairs(x) do
      if k~="origin" and k~="span" then walk(v) end
    end
  end
  walk(root)
  return found
end
local function check_refs(value, available, n)
  for _,v in ipairs(collect_columns(value)) do
    if type(v)~="string" or not available[v] then
      return fail("IR-REF", n, "unresolved input version "..tostring(v))
    end
  end
  return true
end

--- Return (true, nil) or (false, stable diagnostic string).
--- Pass {require_spans=false} for synthetic test plans only.
function I.validate(root, opts)
  opts=opts or {}
  if type(root)=="table" and (root.representation=="lowered" or
      root.kind=="IRProgram" or root.kind=="IRSubgraph" or
      root.kind=="Emit") then
    return I.validate_lowered(root,opts)
  end
  local active, done, ids={}, {}, {}
  local function walk(n)
    if not is_node(n) then return fail("IR-NODE", n, "unknown or malformed node") end
    if active[n] then return fail("IR-CYCLE",n,"cycle detected") end
    if done[n] then return true end
    if type(n.id)~="string" or n.id=="" then return fail("IR-ID",n,"missing id") end
    if ids[n.id] and ids[n.id]~=n then return fail("IR-ID",n,"duplicate id") end
    ids[n.id]=n
    if opts.require_spans~=false then
      if type(n.origin)~="table" or type(n.origin.span)~="table" then
        return fail("IR-ORIGIN",n,"source span required")
      end
    end
    active[n]=true
    local input_count=#(n.inputs or {})
    if arity[n.kind] and input_count~=arity[n.kind] then
      return fail("IR-ARITY",n,"expected "..arity[n.kind].." inputs, got "..input_count)
    end
    if n.kind=="UnionAll" and input_count<1 then
      return fail("IR-ARITY",n,"UnionAll requires inputs")
    end
    for _,child in ipairs(I.children(n)) do
      local ok,msg=walk(child); if not ok then return ok,msg end
    end
    if relational[n.kind] then
      local own=versions(n.schema)
      if not own then return fail("IR-SCHEMA",n,"schema must have unique version_id strings") end
      if n.order and not valid_order(n.order) then
        return fail("IR-ORDER",n,"invalid order guarantee, keys or provenance")
      end
      local available={}
      for _,input in ipairs(n.inputs) do
        if not relational[input.kind] then return fail("IR-INPUT",n,"input is not relational") end
        for v in pairs(versions(input.schema) or {}) do available[v]=true end
      end
      if n.kind=="Scan" then
        if type(n.source)~="table" then return fail("IR-SCAN",n,"source metadata required") end
      elseif n.kind=="Compute" then
        if type(n.assignments)~="table" then return fail("IR-COMPUTE",n,"assignments required") end
        for _,a in ipairs(n.assignments) do
          if type(a.version_id)~="string" or not own[a.version_id] then
            return fail("IR-COMPUTE",n,"assignment not present in output schema")
          end
          local ok,msg=check_refs(a.expr,available,n); if not ok then return ok,msg end
          available[a.version_id]=true -- SSA-like ordered assignments
        end
      elseif n.kind=="Filter" then
        if not is_node(n.predicate) then return fail("IR-FILTER",n,"predicate expression required") end
        local ok,msg=check_refs(n.predicate,available,n); if not ok then return ok,msg end
      elseif n.kind=="Project" then
        if type(n.columns)~="table" then return fail("IR-PROJECT",n,"columns required") end
        for _,c in ipairs(n.columns) do
          if not own[c.version_id] or not available[c.source_version_id] then
            return fail("IR-REF",n,"invalid projection version")
          end
        end
      elseif n.kind=="Join" then
        if not ({inner=true,left=true,right=true,full=true,cross=true,semi=true,anti=true})[n.join_kind] then
          return fail("IR-JOIN",n,"unsupported join kind")
        end
        if n.join_kind~="cross" and not is_node(n.condition) then
          return fail("IR-JOIN",n,"condition required")
        end
        local ok,msg=check_refs(n.condition,available,n); if not ok then return ok,msg end
      elseif n.kind=="UnionAll" then
        if type(n.alignment)~="table" or #n.alignment~=#n.schema then
          return fail("IR-UNION",n,"one alignment entry per output column required")
        end
        for j,entry in ipairs(n.alignment) do
          if entry.version_id~=n.schema[j].version_id or
             type(entry.sources)~="table" or #entry.sources~=#n.inputs then
            return fail("IR-UNION",n,"alignment must map each input for each output version")
          end
          for k,src in ipairs(entry.sources) do
            local incoming=versions(n.inputs[k].schema)
            if src.version_id then
              if not incoming[src.version_id] then return fail("IR-REF",n,"unknown union source version") end
            elseif not (src.filler and src.filler.kind=="Missing" and src.filler.type) then
              return fail("IR-UNION",n,"missing input column requires typed Missing filler")
            end
          end
        end
      elseif stateful[n.kind] then
        if n.kind=="Sequence" then
          if not valid_order(n.order) then return fail("IR-ORDER",n,"Sequence requires structured order") end
        elseif type(n.spec)~="table" then
          return fail("IR-STATE",n,"explicit state spec required")
        end
        if not n.order or (n.order.guarantee~="derived" and n.order.guarantee~="verified") then
          return fail("IR-ORDER",n,"stateful operation requires derived or verified observation order")
        end
      end
      if n.kind=="Window" and (not n.order or n.order.guarantee=="none") then
        return fail("IR-ORDER",n,"Window requires order metadata")
      end
      if n.kind=="Output" and type(n.target)~="table" then
        return fail("IR-OUTPUT",n,"structured target required")
      end
      -- Expression references in aggregate/window/pivot/state specs are checked
      -- against the incoming schema; compute assignments are sequential instead.
      if ({Aggregate=true, Window=true, Pivot=true})[n.kind] then
        local values=n.kind=="Aggregate" and {n.group_keys,n.aggregates} or
          (n.kind=="Window" and n.windows or n.spec)
        local ok,msg=check_refs(values,available,n); if not ok then return ok,msg end
      end
      if n.order then
        for _,key in ipairs(n.order.keys) do
          if not (own[key.version_id] or available[key.version_id]) then
            return fail("IR-ORDER",n,"unresolved order version "..key.version_id)
          end
        end
      end
    elseif n.kind=="Program" then
      if type(n.outputs)~="table" or #n.outputs==0 then
        return fail("IR-PROGRAM",n,"at least one output required")
      end
      for _,out in ipairs(n.outputs) do
        if not is_node(out) or out.kind~="Output" then
          return fail("IR-PROGRAM",n,"program roots must be Output nodes")
        end
      end
    elseif n.kind=="Column" then
      if type(n.version_id)~="string" then return fail("IR-REF",n,"column requires version id") end
    elseif n.kind=="Missing" then
      if type(n.code)~="string" or n.type==nil then return fail("IR-MISSING",n,"typed missing code required") end
    elseif n.kind=="Literal" then
      if n.type==nil then return fail("IR-LITERAL",n,"literal requires type") end
    elseif n.kind=="Call" then
      if type(n.function_id)~="string" or type(n.args)~="table" then
        return fail("IR-CALL",n,"resolved function id and arguments required")
      end
    elseif not expression[n.kind] then
      return fail("IR-EXPR",n,"unsupported expression kind")
    end
    active[n]=nil; done[n]=true
    return true
  end
  return walk(root)
end

-- Validate the SQL-neutral DAG emitted by lowering.lua.  This deliberately
-- validates its *actual* input/Emit/IRProgram contract rather than pretending
-- that it is a Program/Output with fully constructed canonical schemas.
-- Both IR representations use the same I.validate and I.serialize entry points.
local function lowered_fail(code, n, message)
  return false, code.." ["..tostring(n and n.id or "?").."] "..message
end

local function lowered_expression(expr, owner, require_spans, active)
  if type(expr)~="table" or not lowered_expr[expr.kind] then
    return lowered_fail("IR-EXPR",owner,"unrecognized lowered expression")
  end
  if active[expr] then return lowered_fail("IR-CYCLE",owner,"expression cycle") end
  if require_spans and (type(expr.origin)~="table" or
      type(expr.origin.span)~="table") then
    return lowered_fail("IR-ORIGIN",owner,"expression has no source origin")
  end
  active[expr]=true
  local k=expr.kind
  local function child(e) return lowered_expression(e,owner,require_spans,active) end
  local function check_list(list)
    if type(list)~="table" then
      return lowered_fail("IR-EXPR",owner,"missing expression list")
    end
    for _,e in ipairs(list) do
      local ok,msg=child(e);if not ok then return ok,msg end
    end
    return true
  end
  local ok,msg=true,nil
  if k=="variable" then
    if expr.version_id==nil then
      ok,msg=lowered_fail("IR-REF",owner,"unresolved variable version")
    end
  elseif k=="missing" then
    if type(expr.missing_kind)~="string" or expr.type==nil then
      ok,msg=lowered_fail("IR-MISSING",owner,"typed missing code required")
    end
  elseif k=="binary" then
    if type(expr.operator)~="string" then
      ok,msg=lowered_fail("IR-EXPR",owner,"binary operator missing")
    else
      ok,msg=child(expr.left)
      if ok then ok,msg=child(expr.right) end
    end
  elseif k=="unary" or k=="cast" or k=="is_missing" then
    ok,msg=child(expr.operand)
  elseif k=="call" then
    if type(expr.function_id)~="string" then
      ok,msg=lowered_fail("IR-CALL",owner,"unresolved function ID")
    else ok,msg=check_list(expr.args) end
  elseif k=="conditional" then
    ok,msg=child(expr.test)
    if ok then ok,msg=child(expr.if_true) end
    if ok then ok,msg=child(expr.if_false) end
  elseif k=="like" then
    ok,msg=child(expr.value)
    if ok then ok,msg=child(expr.pattern) end
  elseif k=="between" then
    ok,msg=child(expr.value)
    if ok then ok,msg=child(expr.low) end
    if ok then ok,msg=child(expr.high) end
  elseif k=="in_list" then
    ok,msg=child(expr.value)
    if ok then ok,msg=check_list(expr.values) end
  elseif k=="literal" then
    if expr.type==nil then
      ok,msg=lowered_fail("IR-LITERAL",owner,"typed literal required")
    end
  end
  active[expr]=nil
  return ok,msg
end

--- Accepts a lowered program, subgraph, or one lowered executable root.
--- Returns (true, nil) or (false, stable diagnostic string).
--- opts.require_spans=false is intended only for synthetic test graphs.
function I.validate_lowered(root,opts)
  opts=opts or {}
  local ids,active,done={},{},{}
  local function expr(e,n) return lowered_expression(e,n,opts.require_spans~=false,{}) end
  local function expressions(list,n)
    for _,item in ipairs(list or {}) do
      local e=item.expression or item.expr
      if e then local ok,msg=expr(e,n);if not ok then return ok,msg end end
    end
    return true
  end
  local function is_dag(n) return type(n)=="table" and lowered[n.kind] and
    n.kind~="IRProgram" and n.kind~="IRSubgraph" end
  local function edge(n,field,optional)
    if n[field]==nil and optional then return true end
    if not is_dag(n[field]) then
      return lowered_fail("IR-INPUT",n,"invalid "..field.." graph link")
    end
    return true
  end
  local function array(v)
    if type(v)~="table" then return false end
    for k in pairs(v) do
      if type(k)~="number" or k<1 or k%1~=0 then return false end
    end
    for i=1,#v do if v[i]==nil then return false end end
    return true
  end
  local walk
  walk=function(n)
    if type(n)~="table" or not lowered[n.kind] then
      return lowered_fail("IR-NODE",n,"unknown lowered node")
    end
    if active[n] then return lowered_fail("IR-CYCLE",n,"graph cycle detected") end
    if done[n] then return true end
    if type(n.id)~="string" or n.id=="" then
      return lowered_fail("IR-ID",n,"missing node ID")
    end
    if ids[n.id] and ids[n.id]~=n then
      return lowered_fail("IR-ID",n,"duplicate node ID")
    end
    ids[n.id]=n
    if opts.require_spans~=false and n.kind~="IRProgram" and
       (type(n.origin)~="table" or type(n.origin.span)~="table") then
      return lowered_fail("IR-ORIGIN",n,"source span required")
    end
    active[n]=true
    local k=n.kind
    local ok,msg=true,nil
    if k=="IRProgram" then
      if n.validated~=true and opts.allow_invalid~=true then
        return lowered_fail("IR-NOTVALIDATED",n,"optimizer requires validated program")
      end
      if not array(n.subgraphs) or not array(n.nodes) or
          not array(n.internal_columns or {}) then
        return lowered_fail("IR-PROGRAM",n,"invalid subgraph/node/helper registry")
      end
      for _,g in ipairs(n.subgraphs) do
        if type(g)~="table" or g.kind~="IRSubgraph" then
          return lowered_fail("IR-PROGRAM",n,"invalid subgraph")
        end
      end
      for _,dag in ipairs(n.nodes) do
        if not is_dag(dag) then
          return lowered_fail("IR-PROGRAM",n,"non-executable entry in node registry")
        end
      end
    elseif k=="IRSubgraph" then
      if not array(n.roots) or #n.roots==0 then
        return lowered_fail("IR-PROGRAM",n,"subgraph must have output roots")
      end
      for _,r in ipairs(n.roots) do
        if not is_dag(r) then
          return lowered_fail("IR-PROGRAM",n,"subgraph has invalid root")
        end
      end
    elseif k=="Scan" then
      if n.dataset==nil and n.source==nil then
        return lowered_fail("IR-SCAN",n,"scan dataset/source missing")
      end
      if not array(n.columns) then
        return lowered_fail("IR-SCAN",n,"scan columns must be an ordered array")
      end
      for _,c in ipairs(n.columns) do
        if type(c)~="table" or c.version_id==nil or c.type==nil then
          return lowered_fail("IR-SCAN",n,"scan column lacks version or type")
        end
      end
    elseif k=="OneRow" then
      -- A no-SET DATA step begins with one implicit PDV observation.
    elseif k=="Values" then
      if not array(n.columns) or #n.columns==0 or not array(n.rows) then
        return lowered_fail("IR-VALUES",n,"typed inline rows and columns required")
      end
      for _,row in ipairs(n.rows) do
        if not array(row) or #row~=#n.columns then
          return lowered_fail("IR-VALUES",n,"inline row width does not match its descriptor")
        end
      end
    elseif k=="UnionAll" then
      if not array(n.inputs) or #n.inputs<2 or not array(n.schema) then
        return lowered_fail("IR-UNION",n,"UnionAll requires inputs and aligned schema")
      end
      for _,ch in ipairs(n.inputs) do
        if not is_dag(ch) or ch.kind~="Project" or ch.phase~="set_alignment" then
          return lowered_fail("IR-UNION",n,"every SET input must be aligned")
        end
        if type(ch.columns)~="table" or #ch.columns~=#n.schema then
          return lowered_fail("IR-UNION",n,"schema alignment width mismatch")
        end
        for i,col in ipairs(n.schema) do
          local dst=ch.columns[i]
          if type(dst)~="table" or dst.name~=col.name or
              dst.type==nil or type(dst.expression)~="table" then
            return lowered_fail("IR-UNION",n,"schema alignment column mismatch")
          end
          if dst.expression.kind=="missing" and dst.expression.type==nil then
            return lowered_fail("IR-UNION",n,"untyped SET missing filler")
          end
        end
      end
    elseif k=="MatchMerge" then
      local p=n.plan
      if not array(n.inputs) or #n.inputs~=2 or not is_dag(n.inputs[1]) or not is_dag(n.inputs[2]) or
          type(p)~="table" or not array(p.keys) or #p.keys==0 or not array(p.fields) or #p.fields==0 then
        return lowered_fail("IR-MERGE",n,"MERGE requires two inputs and resolved keys and projection")
      end
    elseif k=="BranchJoin" then
      ok,msg=edge(n,"then_input");if not ok then return ok,msg end
      ok,msg=edge(n,"else_input");if not ok then return ok,msg end
      if type(n.merge_versions)~="table" then
        return lowered_fail("IR-BRANCH",n,"missing validated merge versions")
      end
    elseif k=="RelationalQuery" or k=="Procedure" then
      ok,msg=edge(n,"input",true);if not ok then return ok,msg end
      if type(n.plan)~="table" then
        return lowered_fail("IR-PROC",n,"PROC query plan missing")
      end
    else
      ok,msg=edge(n,"input");if not ok then return ok,msg end
    end
    if k=="ReferenceId" then
      local target=n.target
      if not (n.volatile and target and target.automatic and target.version_id and
          target.type and target.type.semantic_kind=="reference_id") then
        return lowered_fail("IR-REFERENCE-ID",n,"expected a volatile reference key")
      end
    elseif k=="Filter" then
      ok,msg=expr(n.condition,n);if not ok then return ok,msg end
    elseif k=="Compute" then
      if not array(n.assignments) or #n.assignments==0 then
        return lowered_fail("IR-COMPUTE",n,"versioned assignments required")
      end
      for _,a in ipairs(n.assignments) do
        if type(a)~="table" or a.version_id==nil then
          return lowered_fail("IR-COMPUTE",n,"assignment missing version")
        end
        ok,msg=expr(a.expression,n);if not ok then return ok,msg end
      end
    elseif k=="CountedLoop" then
      local function loop(p,output_count)
        if type(p)~="table" or not array(p.fields) or #p.fields==0 or
            not array(p.body) or type(output_count)~="number" then
          return lowered_fail("IR-LOOP",n,"iterative DO requires a body and resolved state")
        end
        if p.guard then
          local valid,issue=expr(p.guard,n);if not valid then return valid,issue end
        end
        if p.condition and (p.test=="while" or p.test=="until") then
          local valid,issue=expr(p.condition,n);if not valid then return valid,issue end
        elseif type(p.index)=="table" then
          for _,bound in ipairs({"start","stop","increment"}) do
            local valid,issue=expr(p[bound],n);if not valid then return valid,issue end
          end
        else
          return lowered_fail("IR-LOOP",n,"expected a DO condition or a counted DO index")
        end
        for _,op in ipairs(p.body) do
          local valid,issue=true,nil
          if op.loop then valid,issue=loop(op.loop,output_count)
          elseif op.target then valid,issue=expr(op.expression,n)
          elseif not op.skip and (type(op.site)~="number" or op.site<1 or op.site>output_count) then
            return lowered_fail("IR-LOOP",n,"invalid iterative DO body operation")
          elseif op.guard then valid,issue=expr(op.guard,n) end
          if not valid then return valid,issue end
        end
        return true
      end
      ok,msg=loop(n.plan,n.plan and n.plan.output_count);if not ok then return ok,msg end
    elseif k=="LoopRows" then
      if n.input.kind~="CountedLoop" or type(n.site)~="number" or n.site<1 or
          n.site>n.input.plan.output_count or not array(n.columns) or
          #n.columns~=#n.input.plan.fields then
        return lowered_fail("IR-LOOP",n,"loop OUTPUT requires a resolved site and snapshot")
      end
    elseif k=="Project" then
      if not array(n.columns) then
        return lowered_fail("IR-PROJECT",n,"projected columns required")
      end
      if n.phase=="final_output" then
        for _,c in ipairs(n.columns) do
          if type(c)~="table" or c.version_id==nil or c.type==nil then
            return lowered_fail("IR-PROJECT",n,"output column has no resolved version/type")
          end
        end
      else
        ok,msg=expressions(n.columns,n);if not ok then return ok,msg end
      end
    elseif k=="Branch" then
      ok,msg=expr(n.test,n);if not ok then return ok,msg end
    elseif k=="BranchArm" then
      if n.arm~="then" and n.arm~="else" then
        return lowered_fail("IR-BRANCH",n,"invalid conditional arm")
      end
    elseif k=="WindowState" or k=="GroupFlag" or k=="QueueState" then
      if type(n.plan)~="table" or type(n.plan.order)~="table" or
         type(n.plan.order.keys)~="table" or #n.plan.order.keys==0 then
        return lowered_fail("IR-ORDER",n,"stateful node requires certified observation order")
      end
      if n.plan.kind=="iteration_number" or n.plan.kind=="end_of_input" then
        local target=n.plan.target
        if type(target)~="table" or not target.version_id or not target.automatic or
           type(target.type)~="table" or target.type.kind~="numeric" then
          return lowered_fail("IR-ORDER",n,"SET state requires a numeric automatic variable")
        end
      elseif n.plan.kind=="retained_chain" then
        if not array(n.plan.inputs) or not array(n.plan.assignments) or #n.plan.assignments==0 then
          return lowered_fail("IR-RETAIN",n,"RETAIN sequence requires inputs and assignments")
        end
        for _,op in ipairs(n.plan.assignments) do
          if not op.target or not op.target.version_id or not op.target.type then
            return lowered_fail("IR-RETAIN",n,"RETAIN assignment has no resolved version/type")
          end
          ok,msg=expr(op.expression,n);if not ok then return ok,msg end
        end
      elseif n.plan.kind=="running_sum" or n.plan.kind=="queue" or n.plan.kind=="retain" or
          n.plan.kind=="retain_sum" or n.plan.kind=="retain_fold" or
          n.plan.kind=="retain_min" or n.plan.kind=="retain_max" then
        ok,msg=expr(n.plan.expression,n);if not ok then return ok,msg end
        if n.plan.kind=="retain" or n.plan.kind=="queue" and n.plan.guard then
          ok,msg=expr(n.plan.guard,n);if not ok then return ok,msg end
        end
        if n.plan.initial and type(n.plan.initial)=="table" then
          ok,msg=expr(n.plan.initial,n);if not ok then return ok,msg end
        end
        if n.plan.reset then
          ok,msg=expr(n.plan.reset.guard,n);if not ok then return ok,msg end
          ok,msg=expr(n.plan.reset.value,n);if not ok then return ok,msg end
        end
      end
    elseif k=="Emit" then
      if type(n.target)~="table" or n.target.name==nil then
        return lowered_fail("IR-OUTPUT",n,"logical output target missing")
      end
    elseif k=="Sort" or k=="Aggregate" or k=="Pivot" then
      if type(n.plan)~="table" then
        return lowered_fail("IR-PROC",n,"procedure plan missing")
      end
    end
    for _,ch in ipairs(I.children(n)) do
      if lowered[ch.kind] then
        ok,msg=walk(ch); if not ok then return ok,msg end
      end
    end
    active[n]=nil
    done[n]=true
    return true
  end
  return walk(root)
end

--- Deterministic, JSON-like graph snapshot, preserving shared nodes by ID.
--- No dependency on JSON libraries. Never print table pointer addresses.
local function quote(s) return string.format("%q",s):gsub("\\\n","\\n") end
local function scalar(v)
  if type(v)=="string" then return quote(v) end
  if type(v)=="number" or type(v)=="boolean" then return tostring(v) end
  return "null"
end
function I.serialize(root)
  local nodes, seen={},{}
  local function gather(n)
    if not is_node(n) or seen[n] then return end
    seen[n]=true
    nodes[#nodes+1]=n
    for _,ch in ipairs(I.children(n)) do gather(ch) end
  end
  gather(root)
  table.sort(nodes,function(a,b) return tostring(a.id)<tostring(b.id) end)
  local function encode(v,visited)
    if type(v)~="table" then return scalar(v) end
    if is_node(v) then return '{"$ref":'..quote(v.id)..'}' end
    if visited[v] then return '"<cycle>"' end
    visited[v]=true
    local parts={}
    local array=#v>0
    if array then
      for i=1,#v do parts[#parts+1]=encode(v[i],visited) end
    else
      local keys={}
      for k in pairs(v) do keys[#keys+1]=k end
      table.sort(keys,function(a,b) return tostring(a)<tostring(b) end)
      for _,k in ipairs(keys) do
        parts[#parts+1]=quote(tostring(k))..":"..encode(v[k],visited)
      end
    end
    visited[v]=nil
    return (array and "[" or "{")..table.concat(parts,",")..(array and "]" or "}")
  end
  local list={}
  for _,n in ipairs(nodes) do
    local content={}
    for k,v in pairs(n) do if k~="kind" and k~="id" then content[k]=v end end
    list[#list+1]='{"id":'..quote(n.id)..',"kind":'..quote(n.kind)..',"fields":'..encode(content,{})..'}'
  end
  return '{"root":'..quote(root.id)..',"nodes":['..table.concat(list,",")..']}'
end
I.tostring=I.serialize

return I
