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


--- Summarize validated operations without copying expressions, inline records or
-- file paths into notebook metadata. Never infer an operation from a table name.
local M={}

local function name(column)
  if type(column)=='string' then return column end
  if type(column)=='table' then return column.name or column.raw or column.output_name end
end

function M.describe(graph,index,tables,bindings,deferred)
  local step={id=index,line=graph.origin.span.start_line,inputs={},outputs={},frames={}}
  local versions,public,seen,added,flags={},{},{},{},{}
  local function add(key,value)
    if type(value)~='string' or value=='' then return end
    if not step[key] then step[key]={} end
    added[key]=added[key] or {}
    if not added[key][value] then
      step[key][#step[key]+1]=value
      added[key][value]=true
    end
  end
  for _,t in ipairs(tables or {}) do
    local dataset=table.concat(t.name_parts,'.')
    add('outputs',dataset)
    if bindings then add('frames',bindings[dataset:lower():gsub('^work%.','')]) end
    for _,col in ipairs(t.columns or {}) do public[col.name:lower()]=true end
  end
  if deferred then step.deferred=true end

  -- Only show column dependencies, never copy predicate literals, SQL
  -- strings or inline data into the step description.
  local function filter_keys(expr)
    if type(expr)~='table' then return end
    if expr.kind=='variable' then add('filter_fields',versions[expr.version_id]) end
    filter_keys(expr.left)
    filter_keys(expr.right)
    filter_keys(expr.operand)
    for _,arg in ipairs(expr.args or {}) do filter_keys(arg) end
  end

  local function flag(expr)
    if not expr then return end
    if expr.kind=='conditional' and expr.if_true.kind=='literal' and expr.if_true.value==1
        and expr.if_false.kind=='literal' and expr.if_false.value==0 then expr=expr.test end
    if expr.kind=='variable' then return flags[expr.version_id] end
  end

  local function query(plan)
    if not plan then return end
    if plan.kind=='set_operation' then query(plan.left);query(plan.right);return end
    local function relation(source)
      if not source then return end
      if source.name and source.name.parts then add('inputs',table.concat(source.name.parts,'.')) end
      if source.query then query(source.query) end
    end
    relation(plan.from)
    for _,join in ipairs(plan.joins or {}) do
      relation(join.source)
      if join.type then add('joins',join.type:upper():gsub('_',' ')) end
    end
    for _,key in ipairs(plan.group_by or {}) do
      if key.kind=='identifier' then add('groups',key.output_name) end
    end
    if plan.distinct then step.distinct=true end
    if plan.where or plan.having then step.filtered=true end
  end

  local function visit(node)
    if not node or seen[node] then return end
    seen[node]=true
    visit(node.input)
    for _,input in ipairs(node.inputs or {}) do visit(input) end
    local kind,p=node.kind,node.plan
    if kind=='Scan' then
      add('inputs',node.dataset)
      for _,lookup in ipairs(node.lookups or {}) do add('inputs',lookup.source) end
      for _,field in ipairs(node.columns or {}) do
        if field.version_id then versions[field.version_id]=field.name end
      end
    elseif kind=='Values' then
      step.inline_rows=#node.rows
    elseif kind=='Compute' then
      for _,field in ipairs(node.assignments) do
        local source=flag(field.expression)
        if source and field.version_id then flags[field.version_id]=source end
        if field.name and public[field.name:lower()] then add('assigned',field.name) end
      end
    elseif kind=='Emit' and node.guard then
      local condition=flag(node.guard)
      if condition and name(node.target) then
        step.conditional_outputs=step.conditional_outputs or {}
        table.insert(step.conditional_outputs,{output=name(node.target),flag=condition})
      end
    elseif kind=='Filter' then
      step.filtered=true
      filter_keys(node.condition)
    elseif kind=='RelationalQuery' then query(p)
    elseif kind=='Sort' then
      for _,key in ipairs(p.by) do
        local field=name(key.column)
        if field then add('sort',field..(key.descending and ' DESC' or ' ASC')) end
      end
      if p.nodupkey then
        step.deduplicate=true
        step.first_in_order=p.dedup_first_in_input_order or nil
        if p.dupout then step.duplicates=name(p.dupout.target) end
      end
    elseif kind=='MatchMerge' then
      step.merge=p.sequential and 'sequential' or 'lookup'
      for _,key in ipairs(p.keys) do add('merge_keys',versions[key.left] or versions[key.right]) end
      if p.check_right_unique then add('unique_checks',p.check_right_unique) end
    elseif kind=='GroupFlag' then
      for _,key in ipairs(p.prefix) do add('by',name(key)) end
      for _,f in ipairs(p.flags) do flags[f.target.version_id]=f.target.name end
      if p.notsorted then step.consecutive=true end
    elseif kind=='WindowState' then
      local target=name(p.target)
      if type(target)=='string' and public[target:lower()] then
        if p.kind=='running_sum' and p.expression.kind=='literal' and p.expression.value==1 then
          add('counters',target)
        else
          add(p.kind=='running_sum' and 'accumulators' or 'state',target)
        end
      end
      if p.order and p.order.keys and not step.order then
        local order={}
        for i,key in ipairs(p.order.keys) do
          local field=versions[key.version_id]
          if not field then order=nil;break end
          order[i]=field..(key.descending and ' DESC' or ' ASC')
        end
        if order and #order>0 then step.order=order end
      end
    elseif kind=='CountedLoop' then
      add('loops',name(p.index))
      if p.can_leave then step.early_exit=true end
      if (p.output_count or 0)>0 then step.loop_output=true end
    elseif kind=='Procedure' then
      add('inputs',p.source)
      add('inputs',p.compare)
      add('inputs',p.score)
      if p.kind=='rank' then
        step.rank={ties=p.ties,groups=p.groups,descending=p.descending}
        for _,field in ipairs(p.fields) do add('rank_columns',name(field.column)) end
        for _,key in ipairs(p.by or {}) do add('by',name(key)) end
      elseif p.kind=='mutation' then
        step.mutation=p.action
        if p.query then query(p.query) end
      end
    end
  end
  for _,root in ipairs(graph.roots) do visit(root) end
  return step
end

return M
