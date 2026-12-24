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
        steps[#steps+1]={id=a.version_id,name=a.name,expr=expr}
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
-- Window and loop templates carry version references in their plans. Keep
-- every such input and drop only assignments outside the dependency closure.
function M.required(project)
  local live,seen={},{}
  local function mark(node)
    if type(node)~='table' or seen[node] then return end
    seen[node]=true
    if node.version_id then live[node.version_id]=true end
    for key,child in pairs(node) do
      if key~='origin' and key~='span' and key~='type' then mark(child) end
    end
  end
  mark(project.columns)
  local n=project.input
  while n do
    if n.kind=='Compute' then
      for i=#n.assignments,1,-1 do
        local a=n.assignments[i]
        if live[a.version_id] then mark(a.expression) end
      end
    elseif n.kind=='ReferenceId' then live[n.target.version_id]=true
    elseif n.kind=='Filter' then mark(n.condition)
    elseif n.kind=='WindowState' or n.kind=='QueueState' or n.kind=='GroupFlag'
        or n.kind=='CountedLoop' or n.kind=='LoopRows' then
      mark(n.plan)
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
-- Recognize FIRST.key reset, sum statement, LAST.key output with an
-- optional last-row assignment. Reject other effects and non-unique orders.
function M.group_summary(graph)
  if #graph.roots~=1 then return end
  local root=graph.roots[1]
  local project=root.input
  if not root.guard or root.guard.kind~='variable' or project.kind~='Project' then return end
  local node,defs=project.input,{}
  while node.kind=='Compute' do
    for _,a in ipairs(node.assignments) do defs[a.version_id]=a.expression end
    node=node.input
  end
  if node.kind~='WindowState' or node.plan.kind~='running_sum' then return end
  local sum=node.plan
  if not sum.reset or not constant(sum.reset.value,0) or sum.expression.kind~='variable' then return end
  node=node.input
  while node.kind=='Compute' do
    for _,a in ipairs(node.assignments) do if a.expression.kind~='missing' then return end end
    node=node.input
  end
  if node.kind~='GroupFlag' or node.input.kind~='Scan' then return end
  local by=node.plan
  -- NOTSORTED groups consecutive runs. A global groupBy would combine
  -- separate visits to the same key, even with a unique input ordinal.
  if by.notsorted then return end
  if #by.prefix~=1 or #by.flags~=2 or by.prefix[1].type.kind~='numeric' then return end
  local key=by.prefix[1].version_id
  local first,last=by.flags[1].target.version_id,by.flags[2].target.version_id
  if by.flags[1].direction~='previous' or by.flags[2].direction~='next' or
     sum.reset.guard.version_id~=first then return end
  local guard=root.guard.version_id
  if guard~=last then
    local flag=defs[guard]
    if not flag or flag.kind~='conditional' or flag.test.version_id~=last or
        not constant(flag.if_true,1) or not constant(flag.if_false,0) then return end
  end
  local keys=sum.order.keys
  if #keys~=#by.order.keys then return end
  for i,k in ipairs(keys) do
    if k.version_id~=by.order.keys[i].version_id or k.descending~=by.order.keys[i].descending then return end
  end
  local columns=project.columns
  if #columns<2 or #columns>3 or columns[1].version_id~=key or
      columns[2].version_id~=sum.target.version_id then return end
  local result={source=node.input,key=key,amount=sum.expression.version_id,columns=columns}
  if columns[3] then
    local value=defs[columns[3].version_id]
    if not value or value.kind~='conditional' or value.test.version_id~=guard or
        value.if_true.kind~='variable' or #keys~=2 or keys[1].version_id~=key or
        not keys[2].loop_index or keys[2].type.kind~='numeric' then return end
    result.last=value.if_true.version_id
    result.order=keys[2]
  end
  return result
end

return M
