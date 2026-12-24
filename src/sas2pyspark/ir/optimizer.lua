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

--- Conservative, dialect-neutral IR optimizer.
--- The executable graph from lowering.lua is IRProgram -> IRSubgraph.roots ->
--- Emit/Project/Compute/... with `input` graph links and versioned expressions.
--- nodes.lua also supports a canonical Program/Output graph; that representation
--- is validated and preserved unchanged until an explicitly proven adapter exists.
--- No pass converts SAS missing/padding semantics into ordinary SQL Boolean logic.
---@module sas2pyspark.ir.optimizer
local IR = require('sas2pyspark.ir.nodes')
local O = {}
local registry = {}
O.default_passes = {
  'projection_pruning', 'compute_fusion', 'filter_pushdown',
  'redundant_project_removal', 'stage_coalescing',
}

local function clone(value, seen)
  if type(value) ~= 'table' then return value end
  seen = seen or {}
  if seen[value] then return seen[value] end
  local result = {}
  seen[value] = result
  for k, v in pairs(value) do result[clone(k, seen)] = clone(v, seen) end
  return result
end

local function same(a, b, seen)
  if type(a) ~= type(b) then return false end
  if type(a) ~= 'table' then return a == b end
  seen = seen or {}
  if seen[a] ~= nil then return seen[a] == b end
  seen[a] = b
  for k, v in pairs(a) do if not same(v, b[k], seen) then return false end end
  for k in pairs(b) do if a[k] == nil then return false end end
  return true
end

local function diagnostic(code, severity, message, pass, span)
  return { code=code, severity=severity, message=message, pass=pass,
    span=clone(span), notes={}, hints={} }
end

local function is_lowered(p) return type(p)=='table' and p.kind=='IRProgram' end
local function roots(p)
  if type(p)~='table' then return nil end
  if p.kind=='IRProgram' and type(p.subgraphs)=='table' then
    local result={}
    for _,g in ipairs(p.subgraphs) do
      if type(g.roots)~='table' then return nil end
      for _,r in ipairs(g.roots) do result[#result+1]=r end
    end
    return result
  elseif p.kind=='Program' and type(p.outputs)=='table' then
    return p.outputs
  end
end

local function edges(n)
  local result={}
  if n.input then result[#result+1]=n.input end
  if n.then_input then result[#result+1]=n.then_input end
  if n.else_input then result[#result+1]=n.else_input end
  for _,v in ipairs(n.inputs or {}) do result[#result+1]=v end
  return result
end

local function reachable(p)
  local list, seen={},{}
  local function visit(n)
    if type(n)~='table' or seen[n] then return end
    seen[n]=true
    for _,c in ipairs(edges(n)) do visit(c) end
    list[#list+1]=n
  end
  for _,r in ipairs(roots(p) or {}) do visit(r) end
  return list
end

local function parents(p)
  local counts={}
  for _,r in ipairs(roots(p) or {}) do counts[r]=(counts[r] or 0)+1 end
  for _,n in ipairs(reachable(p)) do
    for _,c in ipairs(edges(n)) do counts[c]=(counts[c] or 0)+1 end
  end
  return counts
end

local function rebuild_registry(p)
  if is_lowered(p) then p.nodes=reachable(p) end
  return p
end

-- Postorder graph rewrite. Memoization ensures that an executable DAG remains
-- shared, rather than silently duplicating an explicit OUTPUT's input path.
local function rewrite(p, callback)
  if not is_lowered(p) then return p end
  local done={}
  local function visit(n)
    if done[n] then return done[n] end
    done[n]=n
    if n.input then n.input=visit(n.input) end
    if n.then_input then n.then_input=visit(n.then_input) end
    if n.else_input then n.else_input=visit(n.else_input) end
    for i,c in ipairs(n.inputs or {}) do n.inputs[i]=visit(c) end
    local replacement=callback(n) or n
    done[n]=replacement
    return replacement
  end
  for _,g in ipairs(p.subgraphs) do
    for i,r in ipairs(g.roots) do g.roots[i]=visit(r) end
  end
  return rebuild_registry(p)
end

local function inherit_origin(survivor, removed)
  -- Retain the removed source span without modifying the survivor's own span.
  survivor.origin_history=survivor.origin_history or {}
  for _,v in ipairs(removed.origin_history or {}) do
    survivor.origin_history[#survivor.origin_history+1]=clone(v)
  end
  if removed.origin then
    survivor.origin_history[#survivor.origin_history+1]=clone(removed.origin)
  end
end

local opaque={
  UnionAll=true, Sort=true, Aggregate=true, Pivot=true, Window=true,
  ReferenceId=true, WindowState=true, QueueState=true, GroupFlag=true, RelationalQuery=true,
  Branch=true, BranchArm=true, BranchJoin=true, Join=true, CountedLoop=true, LoopRows=true, MatchMerge=true,
  RetainedVariable=true, Accumulator=true, LagQueue=true,
  ByGroupBoundary=true, ExplicitOutput=true, Sequence=true,
}
local function stage_safe(n)
  return type(n)=='table' and not opaque[n.kind] and
    n.stateful~=true and n.volatile~=true and n.side_effect~=true and
    n.order_sensitive~=true and n.output_boundary~=true and
    n.materialized~=true and n.no_optimize~=true and
    n.order==nil and n.schema==nil
end

-- Walk SSA references through semantic annotations too: e.g. an implicit
-- conversion may carry a version dependency outside the expression children.
local function refs(value, result, seen)
  result=result or {}; seen=seen or {}
  if type(value)~='table' or seen[value] then return result end
  seen[value]=true
  if value.version_id~=nil then result[value.version_id]=true end
  for k,v in pairs(value) do
    if k~='origin' and k~='origin_history' and k~='span' and
       k~='type' and k~='target_type' and k~='attributes' then
      refs(v,result,seen)
    end
  end
  return result
end
local function union_into(dst, source)
  local changed=false
  for v in pairs(source) do
    if not dst[v] then dst[v]=true; changed=true end
  end
  return changed
end
local function shallowset(source)
  local target={};for k,v in pairs(source or {}) do target[k]=v end
  return target
end

local expr_children={
  binary={'left','right'}, unary={'operand'}, cast={'operand'},
  is_missing={'operand'}, conditional={'test','if_true','if_false'},
  between={'value','low','high'}, like={'value','pattern'}, in_list={'value'}, call={},
}
local expr_leaves={variable=true,literal=true,missing=true}
local function expression_safe(e, seen)
  if type(e)~='table' then return false end
  if e.volatile==true or e.stateful==true or e.side_effect==true or
     e.order_sensitive==true or e.nondeterministic==true or
     e.no_optimize==true then return false end
  -- Known SAS functions (including LAG) are NOT assumed row-local just
  -- because their name resembles a SQL scalar function.
  if e.kind=='call' then
    local id=tostring(e.function_id or ''):lower()
    local suffix=id:match('([%w_]+)$') or id
    if suffix:match('^lag%d*$') or suffix:match('^dif%d*$') or
       suffix:match('^sas_lag%d*$') or suffix:match('^sas_dif%d*$') then
      return false -- syntactic LAG/DIF instances are queue state in SAS
    end
    local semantics=e.semantics or {}
    if type(semantics)=='table' and (semantics.queue or semantics.lag_queue or
         semantics.dif_queue or semantics.stateful or semantics.side_effect or
         semantics.volatile or semantics.order_sensitive) then return false end
    if not (e.pure==true and e.total==true and
        e.deterministic==true) then return false end
  end
  if not expr_leaves[e.kind] and not expr_children[e.kind] then return false end
  seen=seen or {};if seen[e] then return false end
  seen[e]=true
  for _,field in ipairs(expr_children[e.kind] or {}) do
    if not expression_safe(e[field],seen) then return false end
  end
  if e.kind=='call' or e.kind=='in_list' then
    local list=e.kind=='call' and e.args or e.values
    if type(list)~='table' then return false end
    for _,v in ipairs(list) do
      if not expression_safe(v,seen) then return false end
    end
  end
  seen[e]=nil
  return true
end

local function trivial_total(e)
  -- Literal/PDV-variable reads are exception-free. Everything involving
  -- arithmetic, conversions or functions needs a validator certificate.
  return type(e)=='table' and
    (e.kind=='literal' or e.kind=='missing' or e.kind=='variable') and
    expression_safe(e)
end
local function prunable_assignment(a, helpers)
  -- Dead-code elimination changes whether a value is evaluated. Mere syntax
  -- purity is insufficient: conversion/arithmetic errors must also be absent.
  if type(a)~='table' or type(a.version_id)~='string' or
     a.pinned or a.order_key or a.output_side_effect or a.retained or
     a.stateful or not expression_safe(a.expression) then return false end
  local registered=type(a.name)=='string' and
    helpers[a.name:lower()]==true
  if not (a.temporary==true or a.compiler_generated==true or registered) then
    return false
  end
  -- lowering.lua registers compiler helpers by name in IRProgram, but does
  -- not yet copy assignment purity/totality into its Compute payload. A
  -- certified helper with a trivial literal/variable RHS is safe to elide.
  return (a.pure==true and a.total==true) or
    (registered and trivial_total(a.expression))
end

local function uses(n)
  local used={}
  if n.kind=='Filter' then refs(n.condition,used)
  elseif n.kind=='Project' then
    for _,c in ipairs(n.columns or {}) do
      if c.version_id~=nil then used[c.version_id]=true end
      if c.source_version_id~=nil then used[c.source_version_id]=true end
      refs(c.expression,used)
    end
  elseif n.kind=='Emit' then refs(n.guard,used)
  elseif n.kind=='Compute' then
    -- These references are included for upstream liveness. They are NOT
    -- automatically considered consumers of the same Compute's output.
    for _,a in ipairs(n.assignments or {}) do refs(a.expression,used) end
  elseif n.kind=='Branch' then refs(n.test,used)
  end
  -- Even a nominally relational node may carry a hidden observation sequence
  -- or helper dependency in order/frame/partition metadata. Those are live
  -- regardless of whether the version appears in a visible output column.
  for _,field in ipairs({'order','schema','partition','frame',
                          'plan','spec','window','windows'}) do
    refs(n[field],used)
  end
  if n.kind=='Emit' then refs(n.target,used) end
  return used
end

local function liveness(p)
  local info={}
  local allowed={Scan=true,OneRow=true,Filter=true,Project=true,
    Compute=true,Emit=true}
  local function visit(n, needed, pinned)
    local entry=info[n]
    if not entry then
      entry={live={},pinned=false}
      info[n]=entry
    end
    local changed=union_into(entry.live,needed)
    if pinned and not entry.pinned then entry.pinned=true;changed=true end
    if entry.visited and not changed then return end
    entry.visited=true
    local next_live=shallowset(entry.live)
    union_into(next_live,uses(n))
    -- A window/queue/sequence may consume versions through its plan, frame,
    -- order, and partition metadata. Pin its entire upstream subtree rather
    -- than pretending those references are ordinary scalar expressions.
    local next_pin=entry.pinned or opaque[n.kind] or not allowed[n.kind]
    for _,child in ipairs(edges(n)) do visit(child,next_live,next_pin) end
  end
  for _,r in ipairs(roots(p) or {}) do visit(r,{},false) end
  return info
end

local function pruning(p)
  if not is_lowered(p) then return p end
  local info=liveness(p)
  local helpers={}
  for _,name in ipairs(p.internal_columns or {}) do
    if type(name)=='string' then helpers[name:lower()]=true end
  end
  return rewrite(p,function(n)
    if n.kind~='Compute' or not n.input or
       type(n.assignments)~='table' or not stage_safe(n) or
       n.stage~=nil then return end
    local entry=info[n]
    if not entry or entry.pinned then return end
    local required=shallowset(entry.live)
    local retain={};local changed=false
    for i=#n.assignments,1,-1 do
      local a=n.assignments[i]
      if required[a.version_id] or not prunable_assignment(a,helpers) then
        retain[i]=true
        union_into(required,refs(a.expression))
      else
        changed=true
      end
      -- A versioned assignment defines a new SSA value, not an overwrite of
      -- the input version with the same human-readable SAS variable name.
      required[a.version_id]=nil
    end
    if not changed then return end
    local assignments={}
    for i,a in ipairs(n.assignments) do
      if retain[i] then assignments[#assignments+1]=a end
    end
    if #assignments==0 then
      inherit_origin(n.input,n)
      return n.input
    end
    n.assignments=assignments
  end)
end

local function fusion(p,opts)
  if not is_lowered(p) then return p end
  -- Emitter capabilities belong in the caller's contract. A SQL engine that
  -- cannot evaluate independent aliases together must retain separate stages.
  if opts.alias_mode=='sequential' or not (opts.emitter_alias_mode=='simultaneous' or
      opts.allow_compute_fusion==true) then return p end
  return rewrite(p,function(n)
    local inner=n.input
    if n.kind~='Compute' or not inner or inner.kind~='Compute' or
       not stage_safe(n) or not stage_safe(inner) or n.stage~=nil or
       inner.stage~=nil or n.no_fuse or inner.no_fuse or
       n.alias_mode=='sequential' or inner.alias_mode=='sequential' or
       type(n.assignments)~='table' or type(inner.assignments)~='table' then return end
    local writes={};local combined={}
    for _,a in ipairs(inner.assignments) do combined[#combined+1]=a end
    for _,a in ipairs(n.assignments) do combined[#combined+1]=a end
    for _,a in ipairs(combined) do
      if type(a.version_id)~='string' or a.pure==false or
         not expression_safe(a.expression) or writes[a.version_id] then return end
      -- No assignment in a simultaneous SQL SELECT can reference an alias
      -- defined earlier in that SELECT (including an SSA alias chain).
      for version in pairs(refs(a.expression)) do
        if writes[version] then return end
      end
      writes[a.version_id]=true
    end
    n.input=inner.input
    n.assignments=combined
    inherit_origin(n,inner)
  end)
end

local function filter_pushdown(p)
  if not is_lowered(p) then return p end
  local counts=parents(p)
  return rewrite(p,function(n)
    local c=n.input
    if n.kind~='Filter' or n.phase~='input_where' or not stage_safe(n) or
       not c or c.kind~='Compute' or not stage_safe(c) or
       c.stage~=nil or c.no_pushdown or counts[c]~=1 or
       type(c.assignments)~='table' or #c.assignments==0 or
       not expression_safe(n.condition) then return end
    local base=c.input
    if not base or base.kind~='Scan' or not stage_safe(base) or
       type(base.columns)~='table' then return end
    local available={};local writes={}
    for _,col in ipairs(base.columns) do
      if type(col.version_id)~='string' then return end
      available[col.version_id]=true
    end
    for version in pairs(refs(n.condition)) do
      if not available[version] then return end
    end
    for _,a in ipairs(c.assignments) do
      if not (a.pure==true and a.total==true and expression_safe(a.expression)) or
         not a.version_id or available[a.version_id] or writes[a.version_id] or
         a.retained or a.order_key or a.output_side_effect then return end
      -- A pushed WHERE may eliminate observations. Every skipped computation
      -- must be exception-free and cannot change control/state/output effects.
      writes[a.version_id]=true
    end
    n.input=base
    c.input=n
    return c
  end)
end

local function only_keys(t, allowed)
  for k in pairs(t) do if not allowed[k] then return false end end
  return true
end
local alignment_fields={kind=true,id=true,representation=true,origin=true,
  origin_history=true,input=true,phase=true,columns=true}
local alignment_column_fields={name=true,type=true,expression=true}
local function remove_project(p)
  if not is_lowered(p) then return p end
  local counts=parents(p)
  local union_children={}
  for _,n in ipairs(reachable(p)) do
    if n.kind=='UnionAll' then
      for _,child in ipairs(n.inputs or {}) do union_children[child]=true end
    end
  end
  return rewrite(p,function(n)
    if n.kind~='Project' or n.phase~='set_alignment' or
       union_children[n] or not stage_safe(n) or
       not only_keys(n,alignment_fields) or
       type(n.columns)~='table' or not n.input then return end
    local source=n.input
    if source.kind=='Filter' and source.phase=='input_where' and
       stage_safe(source) then source=source.input end
    if not source or source.kind~='Scan' or not stage_safe(source) or
       type(source.columns)~='table' or #n.columns~=#source.columns then return end
    -- Do not rewrite a projection if the SQL emitter could depend on the
    -- alignment as a distinct shared intermediate (or UnionAll branch).
    if counts[n] and counts[n]>1 then return end
    for i,col in ipairs(n.columns) do
      local from=source.columns[i]
      local e=col.expression
      if not only_keys(col,alignment_column_fields) or
         type(from)~='table' or type(e)~='table' or
         e.kind~='variable' or e.version_id~=from.version_id or
         e.name~=from.name or col.name~=from.name or
         not same(col.type,from.type) or
         (e.type~=nil and not same(e.type,from.type)) then return end
    end
    inherit_origin(n.input,n)
    return n.input
  end)
end

-- A verified, deterministic input WHERE applied twice to the same values is
-- idempotent. Remove the duplicate CTE/filter stage, NOT a SAS Boolean term.
-- Missing-aware or padding-aware expressions are deliberately not deduplicated.
local function no_special_semantics(e,seen)
  if type(e)~='table' then return false end
  seen=seen or {};if seen[e] then return false end
  seen[e]=true
  if e.kind=='missing' or e.kind=='is_missing' or e.missing_aware or
     e.sas_missing or e.char_padding or e.padding or e.blank_padded or
     e.fixed_length_semantics or e.special_missing or
     e.missing_semantics or e.comparison_semantics or
     e.semantics~=nil then return false end
  for _,field in ipairs(expr_children[e.kind] or {}) do
    if not no_special_semantics(e[field],seen) then return false end
  end
  if e.kind=='call' or e.kind=='in_list' then
    for _,v in ipairs(e.kind=='call' and (e.args or {}) or (e.values or {})) do
      if not no_special_semantics(v,seen) then return false end
    end
  end
  seen[e]=nil
  return true
end
local function comparable_expression(e,seen)
  if type(e)~='table' then return e end
  seen=seen or {};if seen[e] then return '<cycle>' end
  seen[e]=true
  local r={}
  for k,v in pairs(e) do
    if k~='origin' and k~='span' and k~='raw' and k~='origin_history' then
      r[k]=comparable_expression(v,seen)
    end
  end
  seen[e]=nil
  return r
end
local filter_fields={kind=true,id=true,origin=true,origin_history=true,
  representation=true,input=true,condition=true,phase=true}
local function coalescing(p)
  if not is_lowered(p) then return p end
  return rewrite(p,function(n)
    local child=n.input
    if n.kind~='Filter' or not child or child.kind~='Filter' or
       n.phase~='input_where' or child.phase~='input_where' or
       not stage_safe(n) or not stage_safe(child) or
       not only_keys(n,filter_fields) or not only_keys(child,filter_fields) or
       not n.condition or not child.condition or
       n.condition.pure~=true or n.condition.total~=true or
       n.condition.deterministic~=true or
       child.condition.pure~=true or child.condition.total~=true or
       child.condition.deterministic~=true or
       not expression_safe(n.condition) or
       not expression_safe(child.condition) or
       not no_special_semantics(n.condition) or
       not no_special_semantics(child.condition) or
       not same(comparable_expression(n.condition),
                comparable_expression(child.condition)) then return end
    n.input=child.input
    inherit_origin(n,child)
  end)
end

--- Register a deterministic, named pass. Passes must be pure with respect to
--- the caller's program (optimize passes a deep copy), and may return a graph.
function O.pass(name, fn)
  assert(type(name)=='string' and name~='' and type(fn)=='function',
    'O.pass expects a nonempty name and a function')
  registry[name]=fn
  return {name=name,run=fn}
end
O.pass('projection_pruning',pruning)
O.pass('compute_fusion',fusion)
O.pass('filter_pushdown',filter_pushdown)
O.pass('redundant_project_removal',remove_project)
O.pass('stage_coalescing',coalescing)

-- Protected graph nodes form evaluation/order/output boundaries. Verify both
-- their order in a root's reachable graph and ALL their non-edge metadata.
local protected={
  Scan=true,OneRow=true,Values=true,UnionAll=true,Sort=true,Aggregate=true,
  Pivot=true,Procedure=true,Window=true,ReferenceId=true,WindowState=true,QueueState=true,GroupFlag=true,
  RelationalQuery=true,Branch=true,BranchArm=true,BranchJoin=true,
  Emit=true,Output=true,Join=true,RetainedVariable=true,CountedLoop=true,LoopRows=true,MatchMerge=true,
  Accumulator=true,LagQueue=true,ByGroupBoundary=true,
  ExplicitOutput=true,Sequence=true,
}
local edge_names={input=true,inputs=true,then_input=true,else_input=true}
local ignored={origin_history=true}
local function signature(n)
  local s={}
  for k,v in pairs(n) do
    if not edge_names[k] and not ignored[k] then s[k]=clone(v) end
  end
  return s
end
local function protected_in(root)
  local out,seen={},{}
  local function visit(n)
    if type(n)~='table' or seen[n] then return end
    seen[n]=true
    if protected[n.kind] then out[#out+1]=signature(n) end
    for _,ch in ipairs(edges(n)) do visit(ch) end
  end
  visit(root)
  return out
end
local function retained_nodes(p)
  local result={}
  for _,n in ipairs(reachable(p)) do result[n.id]=n end
  return result
end
local function removed_origins_retained(old, new)
  local survivors=retained_nodes(new)
  local histories={}
  for _,n in ipairs(reachable(new)) do
    for _,o in ipairs(n.origin_history or {}) do histories[#histories+1]=o end
  end
  for _,n in ipairs(reachable(old)) do
    if not survivors[n.id] and n.origin then
      local matched=false
      for _,o in ipairs(histories) do
        if same(o,n.origin) then matched=true;break end
      end
      if not matched then return false,'lost origin for removed node '..tostring(n.id) end
    end
  end
  return true
end

local function compute_sequence(root)
  local result,seen={},{}
  local function visit(n)
    if type(n)~='table' or seen[n] then return end
    seen[n]=true
    for _,c in ipairs(edges(n)) do visit(c) end
    if n.kind=='Compute' then
      for _,a in ipairs(n.assignments or {}) do
        result[#result+1]={owner=n,assignment=a}
      end
    end
  end
  visit(root)
  return result
end
local function certified_filter(e)
  return type(e)=='table' and e.pure==true and e.total==true and
    e.deterministic==true and expression_safe(e) and no_special_semantics(e)
end
local function safe_removed_filters(before, after)
  local present=retained_nodes(after)
  for _,n in ipairs(reachable(before)) do
    if n.kind=='Filter' and not present[n.id] then
      local matched=false
      for _,parent in ipairs(reachable(before)) do
        if parent.input==n and parent.kind=='Filter' and
           present[parent.id] and parent.phase=='input_where' and
           n.phase=='input_where' and certified_filter(parent.condition) and
           certified_filter(n.condition) and
           same(comparable_expression(parent.condition),
                comparable_expression(n.condition)) then
          matched=true;break
        end
      end
      if not matched then
        return false,'uncertified deletion of Filter '..tostring(n.id)
      end
    end
  end
  return true
end

function O.validate_equivalence_invariants(before, after)
  local left,right=roots(before),roots(after)
  if not left or not right or before.kind~=after.kind or #left~=#right then
    return false,'program representation or root count changed'
  end
  if before.kind=='IRProgram' then
    for _,key in ipairs({'origin','internal_columns','missing_policy',
                          'validated','authoritative'}) do
      if not same(before[key],after[key]) then return false,'program '..key..' changed' end
    end
    if #before.subgraphs~=#after.subgraphs then return false,'subgraph count changed' end
    for i,g in ipairs(before.subgraphs) do
      local h=after.subgraphs[i]
      for _,key in ipairs({'id','origin','source_kind','internal_columns','output_schemas'}) do
        if not same(g[key],h[key]) then
          return false,'subgraph '..i..' '..key..' changed'
        end
      end
      if #g.roots~=#h.roots then return false,'subgraph '..i..' root count changed' end
    end
  elseif before.kind=='Program' then
    if not same(signature(before),signature(after)) then
      return false,'canonical Program metadata changed'
    end
  end
  for i=1,#left do
    local a,b=left[i],right[i]
    if a.id~=b.id or a.kind~=b.kind or not same(a.origin,b.origin) then
      return false,'root '..i..' identity/origin changed'
    end
    if not same(protected_in(a),protected_in(b)) then
      return false,'protected order/state/output changed at root '..i
    end
    if a.kind=='Emit' and a.input and a.input.kind=='Project' and
       a.input.phase=='final_output' then
      if not (b.input and b.input.kind=='Project' and
              b.input.phase=='final_output' and
              a.input.id==b.input.id and
              same(a.input.columns,b.input.columns) and
              same(a.input.remove_internal,b.input.remove_internal) and
              same(a.input.origin,b.input.origin)) then
        return false,'final output schema/provenance changed at root '..i
      end
    end
  end
  local old_nodes,new_nodes=retained_nodes(before),retained_nodes(after)
  for id in pairs(new_nodes) do
    if not old_nodes[id] then
      return false,'optimization introduced an executable node: '..tostring(id)
    end
  end
  local proof=liveness(before)
  local helpers={}
  for _,name in ipairs(before.internal_columns or {}) do
    if type(name)=='string' then helpers[name:lower()]=true end
  end
  for i=1,#left do
    local original,optimized=compute_sequence(left[i]),compute_sequence(right[i])
    local j=1
    for _,entry in ipairs(original) do
      local follow=optimized[j]
      if follow and entry.assignment.version_id==follow.assignment.version_id then
        if not same(entry.assignment,follow.assignment) then
          return false,'Compute definition changed: '..
            tostring(entry.assignment.version_id)
        end
        j=j+1
      else
        local live=proof[entry.owner]
        if not live or live.pinned or live.live[entry.assignment.version_id] or
           not prunable_assignment(entry.assignment,helpers) then
          return false,'Compute assignment deleted without proof: '..
            tostring(entry.assignment.version_id)
        end
      end
    end
    if j<=#optimized then return false,'new or reordered Compute assignment in root '..i end
  end
  local filters_ok,filters_why=safe_removed_filters(before,after)
  if not filters_ok then return false,filters_why end
  for id,a in pairs(old_nodes) do
    local b=new_nodes[id]
    if b then
      if a.kind~=b.kind or not same(a.origin,b.origin) or
         not same(a.order,b.order) or not same(a.schema,b.schema) then
        return false,'surviving node changed kind/origin/schema/order: '..tostring(id)
      end
      -- Rewires may relocate a Filter or eliminate a Project. They may not
      -- change the condition/phase of a surviving Filter or the projection of
      -- a surviving Project. Fusion may change Compute.assignments only.
      if (a.kind=='Filter' or a.kind=='Project') and
         not same(signature(a),signature(b)) then
        return false,'surviving '..a.kind..' metadata changed: '..tostring(id)
      end
    end
  end
  return removed_origins_retained(before,after)
end

local function validate(program,opts)
  -- The updated nodes.lua validates both canonical and lowered graphs.
  -- A caller may inject a validator for test instrumentation only.
  if type(opts.ir_validate)=='function' then return opts.ir_validate(program) end
  return IR.validate(program,opts.validate_opts)
end
local function validate_safely(program,opts)
  local succeeded,ok,msg=pcall(validate,program,opts)
  if not succeeded then return false,tostring(ok) end
  return ok,msg
end
local function tracing(opts,name)
  return opts.debug==true or opts.trace==true or
    opts.trace_passes==true or
    (type(opts.trace_passes)=='table' and opts.trace_passes[name]==true)
end
local function error_result(diagnostics,code,msg,pass,span)
  diagnostics[#diagnostics+1]=diagnostic(code,'error',msg,pass,span)
  return nil,diagnostics -- Never hand executable IR back after a failed proof.
end

--- Optimize an IR graph, never mutating the supplied program.
--- opts: optimize=false, passes={...}, emitter_alias_mode='simultaneous',
---       debug/test_mode, trace_passes={pass=true}, trace_snapshots=true,
---       validate_opts={require_spans=false} (only for synthetic fixtures).
---@return table|nil, table[]
function O.optimize(program,opts)
  opts=opts or {}
  local diagnostics={}
  if not roots(program) then
    return error_result(diagnostics,'IR-OPT-001',
      'expected IRProgram or canonical Program')
  end
  local current=clone(program)
  local ok,msg=validate_safely(current,opts)
  if not ok then
    return error_result(diagnostics,'IR-OPT-005',
      'input IR failed IR.validate(): '..tostring(msg))
  end
  if opts.optimize==false then return current,diagnostics end
  for _,name in ipairs(opts.passes or O.default_passes) do
    local fn=registry[name]
    if not fn then
      return error_result(diagnostics,'IR-OPT-002',
        'unregistered optimization pass: '..tostring(name),name)
    end
    local candidate=clone(current)
    local before_snapshot
    if tracing(opts,name) and opts.trace_snapshots==true then
      before_snapshot=IR.serialize(current)
    end
    local success,result=pcall(fn,candidate,opts)
    if not success then
      return error_result(diagnostics,'IR-OPT-003',tostring(result),name)
    end
    candidate=rebuild_registry(result or candidate)
    local equivalent,reason=O.validate_equivalence_invariants(current,candidate)
    if not equivalent then
      return error_result(diagnostics,'IR-OPT-004',reason,name)
    end
    if opts.debug==true or opts.test_mode==true then
      local valid,why=validate_safely(candidate,opts)
      if not valid then
        return error_result(diagnostics,'IR-OPT-005',
          'IR.validate() failed after '..name..': '..tostring(why),name)
      end
    end
    if tracing(opts,name) then
      local changed=not same(current,candidate)
      local d=diagnostic('IR-OPT-TRACE','info',
        (changed and 'rewritten: ' or 'unchanged: ')..name,name)
      d.changed=changed
      if opts.trace_snapshots==true then
        d.before_snapshot=before_snapshot
        d.after_snapshot=IR.serialize(candidate)
      end
      diagnostics[#diagnostics+1]=d
    end
    current=candidate
  end
  return current,diagnostics
end
return O
