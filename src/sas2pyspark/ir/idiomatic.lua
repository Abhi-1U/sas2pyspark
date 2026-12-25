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

--- A projection plan for deterministic row-local DATA steps. Keep the validated
--- graph intact for SQL export and for fallback if any Column is unsupported.
local symbols=require('sas2pyspark.semantic.symbols')
local M={}

local function constant(node,value)
  return node.kind=='literal' and not node.macro_parts and node.value==value
end

-- In a later ELSE IF, earlier writes were skipped. Within a DO arm,
-- a read of an earlier assignment in that arm sees its selected value.
-- Substitute only guards proven by the chain, without modifying the SQL IR.
local function in_branch(node,definitions,taken)
  if node.kind=='variable' then
    local current=node
    while current.kind=='variable' do
      local assignment=definitions[current.version_id]
      local expr=assignment and assignment.expression
      if not expr or expr.kind~='conditional' or expr.test.kind~='variable' then break end
      local selected=taken[expr.test.version_id]
      if selected==nil then break end
      if selected then
        -- Inline a direct conversion or literal, not an arbitrary expression
        -- that may be shared or rely on earlier writes within this arm.
        local value=expr.if_true
        if value.kind=='literal' or value.kind=='missing' or value.kind=='variable' or
            (value.function_id=='INPUT' or value.function_id=='PUT') and value.args[1].kind=='variable' then
          return value
        end
        break
      end
      current=expr.if_false
    end
    return current
  end
  local result
  for key,child in pairs(node) do
    if type(child)=='table' and key~='origin' and key~='span' and key~='type' and
        key~='attributes' and key~='resolved_signature' and key~='macro_parts' then
      local value=in_branch(child,definitions,taken)
      if child~=value then
        if not result then
          result={}
          for k,v in pairs(node) do result[k]=v end
        end
        result[key]=value
      end
    end
  end
  return result or node
end

-- ELSE guards contain the ordered negation of all preceding flag versions.
-- Only fold when both this guard and each flag's own prefix match exactly.
local function ladder(expr,definitions,open)
  if expr.kind~='conditional' then return end
  local flags,outer={}
  local function unpack_guard(node)
    if node.kind=='binary' and node.operator=='and' then
      return unpack_guard(node.left) and unpack_guard(node.right)
    elseif node.kind=='variable' and not outer and #flags==0 then
      outer=node
      return true
    elseif node.kind=='unary' and node.operator=='not' and node.operand.kind=='variable' then
      flags[#flags+1]=node.operand.version_id
      return true
    end
  end
  if open then
    -- Without a final ELSE, the last assignment is itself a guarded arm.
    local id=expr.test.kind=='variable' and expr.test.version_id
    local last=definitions[id]
    if not last or last.name~='IF condition' or last.expression.kind~='conditional' or
        not unpack_guard(last.expression.test) or #flags==0 then return end
    flags[#flags+1]=id
  elseif not unpack_guard(expr.test) or #flags==0 then return end
  local branches,prior={},expr.if_false
  for i=#flags,1,-1 do
    local step
    if open and i==#flags then step=expr
    elseif prior.kind=='variable' then
      local assign=definitions[prior.version_id]
      step=assign and assign.expression
    end
    local flag=definitions[flags[i]]
    if not step or step.kind~='conditional' or step.test.kind~='variable' or
        step.test.version_id~=flags[i] or not flag or flag.name~='IF condition' then return end
    local test=flag.expression
    if i>1 or outer then
      if test.kind~='conditional' or not constant(test.if_false,0) then return end
      local guard=test.test
      for j=i-1,1,-1 do
        local term=guard
        if j>1 or outer then
          if guard.kind~='binary' or guard.operator~='and' then return end
          term,guard=guard.right,guard.left
        end
        if term.kind~='unary' or term.operator~='not' or term.operand.kind~='variable'
            or term.operand.version_id~=flags[j] then return end
      end
      if outer and (guard.kind~='variable' or guard.version_id~=outer.version_id) then return end
      test=test.if_true
    end
    if test.kind~='conditional' or not constant(test.if_true,1) or not constant(test.if_false,0) then return end
    branches[i]={when=test.test,then_expr=step.if_true}
    prior=step.if_false
  end
  local taken={}
  for i,branch in ipairs(branches) do
    branch.when=in_branch(branch.when,definitions,taken)
    taken[flags[i]]=true
    branch.then_expr=in_branch(branch.then_expr,definitions,taken)
    taken[flags[i]]=false
  end
  local other=open and prior or in_branch(expr.if_true,definitions,taken)
  local result={kind='case',branches=branches,else_expr=other,type=expr.type}
  if outer then
    return {kind='conditional',test=outer,if_true=result,if_false=prior,type=expr.type}
  end
  return result
end

-- Match by destination because DATA declarations and OUTPUT statements can
-- be in different orders. Each snapshot retains its own SSA versions. Only
-- assignments may extend an earlier site, never filters or window operators.
function M.snapshots(graph,tables)
  local schemas,outputs,targets={},{},{}
  for _,schema in ipairs(tables) do
    schemas[symbols.dataset_key(table.concat(schema.name_parts,'.'))]=schema
  end
  local function extends(node,prior)
    while node~=prior and node.kind=='Compute' do node=node.input end
    return node==prior
  end
  local source
  for _,root in ipairs(graph.roots) do
    local project=root.input
    if root.kind~='Emit' or project.kind~='Project' or project.phase~='final_output' then return end
    local key=symbols.dataset_key(root.target.name)
    local schema=schemas[key]
    if not schema or #project.columns~=#schema.columns then return end
    if not targets[key] then
      targets[key]={schema=schema,name=root.target.name,sites={}}
      outputs[#outputs+1]=targets[key]
    end
    local sites=targets[key].sites
    sites[#sites+1]=root
    if not source or extends(project.input,source) then source=project.input
    elseif not extends(source,project.input) then return end
  end
  if #outputs==#tables then return source,outputs end
end

function M.plan(graph,tables)
  if #graph.roots~=#tables or #tables==0 then return end
  local live,definitions,steps={},{},{}
  local function use(id) live[id]=(live[id] or 0)+1 end
  -- The compact renderer shares Column expressions, not evaluated values.
  -- Volatile assignments require the versioned DataFrame renderer, which
  -- binds a column before any later assignment or filter can read it.
  local volatile=false
  local function need(node)
    if type(node)~='table' then return end
    if node.semantics and node.semantics.volatile then volatile=true end
    if node.kind=='variable' then use(node.version_id);return end
    for key,child in pairs(node) do
      if key~='origin' and key~='type' and key~='span' and key~='attributes' then need(child) end
    end
  end
  local source,outputs=M.snapshots(graph,tables)
  if not source then return end
  local ordered={}
  for i,root in ipairs(graph.roots) do
    ordered[i]=outputs[i].schema
    need(root.guard)
    for _,c in ipairs(root.input.columns) do use(c.version_id) end
  end
  local function visit(n)
    if n.kind=='ReferenceId' then
      visit(n.input)
      steps[#steps+1]={id=n.target.version_id,reference_id=true}
    elseif n.kind=='Filter' or n.kind=='Compute' then
      visit(n.input)
      if n.kind=='Filter' then steps[#steps+1]={filter=n.condition} end
      for _,a in ipairs(n.assignments or {}) do
        local expr=ladder(a.expression,definitions) or a.expression
        definitions[a.version_id]={name=a.name,expression=expr}
        steps[#steps+1]={id=a.version_id,name=a.name,type=a.type,expr=expr}
      end
    else source=n end
  end
  visit(source)
  -- SET alignment is retained for some shared OUTPUT snapshots.
  if source.kind=='Project' and source.phase=='set_alignment' and source.input.kind=='Scan' then
    for _,c in ipairs(source.columns) do
      local e=c.expression
      if e.kind~='variable' or c.version_id and c.version_id~=e.version_id then return end
    end
    source=source.input
  end
  for i=#steps,1,-1 do
    local step=steps[i]
    if step.filter or live[step.id] then
      step.used=true
      -- Only try an open chain for a live result, not every prefix.
      if step.expr then step.expr=ladder(step.expr,definitions,true) or step.expr end
      need(step.filter or step.expr)
    end
  end
  if not volatile then return {steps=steps,live=live,source=source,tables=ordered} end
end
-- A unit counter has no value-dependent increments, reset or temporal unit.
-- Runtime macro overrides must keep the general sum.
function M.row_counter(plan)
  if plan.kind=='iteration_number' then return true end
  if plan.kind~='running_sum' or plan.initial~=0 or plan.reset or plan.group_seed then return false end
  local kind=plan.target.type.semantic_kind
  return kind~='date' and kind~='datetime' and constant(plan.expression,1)
    and not plan.expression.runtime_binding
end

-- Window and loop templates carry version references in their plans. Keep
-- every such input and drop only assignments outside the dependency closure.
function M.required(project,windows)
  local live,seen={},{}
  local function mark(node)
    if type(node)~='table' or seen[node] then return end
    seen[node]=true
    if node.version_id then live[node.version_id]=true end
    for key,child in pairs(node) do
      if key~='origin' and key~='span' and key~='type' then mark(child) end
    end
  end
  local plans=windows and windows.plans or {}
  if windows then
    -- A shared frame must retain versions referenced by any OUTPUT site,
    -- including its predicate and earlier snapshots of reassigned fields.
    for _,root in ipairs(windows.roots) do
      mark(root.input.columns)
      mark(root.guard)
    end
  else mark(project.columns) end
  local n=windows and windows.source or project.input
  while n do
    if n.kind=='Compute' then
      for i=#n.assignments,1,-1 do
        local a=n.assignments[i]
        if live[a.version_id] then mark(plans[a] or windows and windows.expressions[a] or a.expression) end
      end
    elseif n.kind=='ReferenceId' then live[n.target.version_id]=true
    elseif n.kind=='Filter' then mark(n.condition)
    elseif windows and n.kind=='GroupFlag' then
      mark(n.plan.prefix)
      mark(n.plan.order)
    elseif n.kind=='QueueState' or n.kind=='WindowState' and M.row_counter(n.plan) then
      if live[n.plan.target.version_id] then mark(n.plan) end
    elseif n.kind=='WindowState' or n.kind=='GroupFlag'
        or n.kind=='CountedLoop' or n.kind=='LoopRows' then
      mark(plans[n] or n.plan)
      mark(n.columns)
      if n.plan and n.plan.kind=='retained_chain' then
        for _,op in ipairs(n.plan.assignments) do
          if op.seed then live[op.seed]=true end
        end
      end
    elseif n.kind=='Scan' or n.kind=='OneRow' or n.kind=='Values' then return live
    else return nil end
    n=n.input
  end
end
-- A block IF saves its test in a numeric 0/1 column. Unwrap just that
-- conversion so FIRST./LAST. and conditional increments remain identifiable.
local function summary_test(node,defs)
  local flag=node.kind=='variable' and defs[node.version_id]
  if flag and flag.kind=='conditional' and constant(flag.if_true,1) and constant(flag.if_false,0) then
    return flag.test
  end
  return node
end

-- Only row-local increments can be evaluated inside a Spark aggregate.
-- In particular, a condition that reads a *previous* accumulator requires
-- the ordered renderer, even if both accumulators reset on the same key.
local function row_local(node,inputs)
  if type(node)~='table' then return true end
  if node.kind=='variable' then return inputs[node.version_id]~=nil end
  if node.semantics and node.semantics.volatile then return false end
  for key,child in pairs(node) do
    if key~='origin' and key~='span' and key~='type' and key~='attributes' and
        key~='resolved_signature' and not row_local(child,inputs) then return false end
  end
  return true
end

local function summary_metric(state,defs,inputs)
  local seed,value=state.reset.value,state.expression
  local kind,test
  if state.kind=='running_sum' and constant(seed,0) then
    kind='sum'
    if value.kind=='conditional' and constant(value.if_false,0) then
      test,value=summary_test(value.test,defs),value.if_true
    end
    if constant(value,1) then kind='count'
    elseif not test and value.type.kind=='boolean' then kind,test='count',value end
  elseif (state.kind=='retain_min' or state.kind=='retain_max') and seed.kind=='missing' then
    kind=state.kind:sub(8)
    if value.kind=='conditional' and value.if_false.kind=='missing' then
      test,value=summary_test(value.test,defs),value.if_true
    end
  else return end
  if not row_local(test,inputs) or not row_local(value,inputs) then return end
  return {kind=kind,value=value,test=test}
end

-- A LAST. summary can collapse to one aggregate per BY prefix only when
-- every state resets at the same FIRST. and no intermediate row escapes.
function M.group_summary(graph,arithmetic)
  if #graph.roots~=1 then return end
  local root=graph.roots[1]
  local project=root.input
  if root.kind~='Emit' or project.kind~='Project' or project.phase~='final_output' then return end
  local guard,node=root.guard,project.input
  local defs,states={},{}
  while node.kind=='Compute' or node.kind=='WindowState' or node.kind=='Filter' do
    if node.kind=='Filter' then
      -- A subsetting IF LAST. must follow every accumulator update.
      if guard or #states>0 then return end
      guard=node.condition
    elseif node.kind=='WindowState' then
      if not node.plan.reset then return end
      states[#states+1]=node.plan
    else
      for _,a in ipairs(node.assignments) do
        local kind=a.expression.kind
        if kind~='missing' and kind~='conditional' and kind~='binary' then return end
        defs[a.version_id]=a.expression
      end
    end
    node=node.input
  end
  if not guard or guard.kind~='variable' or #states==0 or
      node.kind~='GroupFlag' or node.input.kind~='Scan' then return end
  local by=node.plan
  -- NOTSORTED groups consecutive runs, which can revisit the same key.
  if #by.flags~=2 or not require('sas2pyspark.ir.group_windows').order(by) then return end
  local first,last=by.flags[1],by.flags[2]
  if first.direction~='previous' or last.direction~='next' or first.depth~=last.depth or
      summary_test(guard,defs).version_id~=last.target.version_id then return end

  local inputs,keys,metrics={},{},{}
  for _,c in ipairs(node.input.columns) do inputs[c.version_id]=c end
  for i=1,last.depth do
    local key=by.prefix[i]
    if not inputs[key.version_id] or key.type.semantic_kind=='digest' then return end
    keys[i]=key
  end
  for _,state in ipairs(states) do
    if summary_test(state.reset.guard,defs).version_id~=first.target.version_id or
        #state.order.keys~=#by.order.keys then return end
    for i,k in ipairs(state.order.keys) do
      local expected=by.order.keys[i]
      if k.version_id~=expected.version_id or k.descending~=expected.descending then return end
    end
    local metric=summary_metric(state,defs,inputs)
    if not metric then return end
    -- Distributed SUM can reassociate doubles and lose a restart after
    -- overflow. Strict arithmetic keeps the original sequence per group.
    if arithmetic=='strict' and metric.kind=='sum' then return end
    metrics[state.target.version_id]=metric
  end
  -- The projection may capture a source field on the last observation,
  -- or do arithmetic on the completed summaries (e.g. total/count).
  local derived={}
  for _,c in ipairs(project.columns) do
    if not metrics[c.version_id] and not inputs[c.version_id] then
      local value=defs[c.version_id]
      if not value or c.type.kind~='numeric' then return end
      if value.kind=='conditional' and value.test.version_id==guard.version_id then value=value.if_true end
      if value.type.kind~='numeric' or c.type.semantic_kind~=value.type.semantic_kind then return end
      if value.kind=='variable' and inputs[value.version_id] then
        metrics[c.version_id]={kind='last',value=value}
      elseif value.kind=='binary' and row_local(value,metrics) then
        derived[c.version_id]=value
      else return end
    end
  end
  return {source=node.input,keys=keys,metrics=metrics,columns=project.columns,
    derived=derived,order=by.order.keys}
end

return M
