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
local M={}

local function constant(node,value)
  return node.kind=='literal' and not node.macro_parts and node.value==value
end

-- ELSE guards contain the ordered negation of all preceding flag versions.
-- Only fold when both this guard and each flag's own prefix match exactly.
local function ladder(expr,definitions)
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
  if not unpack_guard(expr.test) or #flags==0 then return end
  local branches,prior={},expr.if_false
  for i=#flags,1,-1 do
    local assign=prior.kind=='variable' and definitions[prior.version_id]
    local step=assign and assign.expression
    local flag=definitions[flags[i]]
    if not step or step.kind~='conditional' or step.test.kind~='variable' or
        step.test.version_id~=flags[i] or not flag then return end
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
  local result={kind='case',branches=branches,else_expr=expr.if_true,type=expr.type}
  if outer then
    return {kind='conditional',test=outer,if_true=result,if_false=prior,type=expr.type}
  end
  return result
end

function M.plan(graph,tables)
  if #graph.roots~=#tables or #tables==0 then return end
  local live,definitions,steps,targets={},{},{},{}
  local function need(node)
    if type(node)~='table' then return end
    if node.kind=='variable' then live[node.version_id]=true;return end
    for key,child in pairs(node) do
      if key~='origin' and key~='type' and key~='span' and key~='attributes' then need(child) end
    end
  end
  local source
  for i,root in ipairs(graph.roots) do
    local project=root.input
    if root.kind~='Emit' or project.kind~='Project' or project.phase~='final_output'
        or (source and source~=project.input) or targets[root.target.name:lower()]
        or #project.columns~=#tables[i].columns then return end
    targets[root.target.name:lower()]=true
    source=project.input
    need(root.guard)
    for _,c in ipairs(project.columns) do live[c.version_id]=true end
  end
  local function visit(n)
    if n.kind=='Filter' or n.kind=='Compute' then
      visit(n.input)
      if n.kind=='Filter' then steps[#steps+1]={filter=n.condition} end
      for _,a in ipairs(n.assignments or {}) do
        definitions[a.version_id]=a
        steps[#steps+1]={id=a.version_id,name=a.name,expr=ladder(a.expression,definitions) or a.expression}
      end
    else source=n end
  end
  visit(source)
  for i=#steps,1,-1 do
    local step=steps[i]
    if step.filter or live[step.id] then
      step.used=true
      need(step.filter or step.expr)
    end
  end
  return {steps=steps,live=live,source=source}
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
    elseif n.kind=='Filter' then mark(n.condition)
    elseif n.kind=='WindowState' or n.kind=='QueueState' or n.kind=='GroupFlag'
        or n.kind=='CountedLoop' or n.kind=='LoopRows' then
      mark(n.plan)
      mark(n.columns)
    elseif n.kind=='Scan' or n.kind=='OneRow' or n.kind=='Values' then return live
    else return nil end
    n=n.input
  end
end
return M
