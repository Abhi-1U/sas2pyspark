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

--- Place calculated values on the correct side of filters and aggregations.
-- A CALCULATED reference shares the semantic expression of its producer. Bind
-- by identity before lowering copies the tree, so two separate RAND() calls
-- remain independent while two references to the same draw agree.
local M={}

local sql_annotations={span=true,type=true,predicate_type=true,attributes=true}
function M.equivalent(a,b)
  if a==b then return true end
  if type(a)~='table' or type(b)~='table' then return false end
  if a.column_id or b.column_id then return a.column_id==b.column_id end
  for key,value in pairs(a) do
    if not sql_annotations[key] and not M.equivalent(value,b[key]) then return false end
  end
  for key in pairs(b) do
    if a[key]==nil and not sql_annotations[key] then return false end
  end
  return true
end

-- A grouped summary has one row per group even when the input join is
-- many-to-many. Recover a total order only if all sort terms are projected
-- and together include every grouping key. Never use this for a remerge.
function M.grouped_order(plan,cols)
  if #plan.group_by==0 or #plan.order_by==0 then return end
  local terms,keys={},{}
  for i,item in ipairs(plan.order_by) do
    local name=item.semantic_expr and item.expr.identifier.name
    if not name then
      for j,field in ipairs(plan.columns) do
        if M.equivalent(item.expr,field.expr) then name=cols[j].name;break end
      end
    end
    if not name then return end
    terms[i]={name=name,descending=item.direction=='desc'}
    for j,group in ipairs(plan.group_by) do
      if M.equivalent(group,item.semantic_expr or item.expr) then keys[j]=name end
    end
  end
  for j in ipairs(plan.group_by) do if not keys[j] then return end end
  return {sorted_by=terms,sequence=terms,unique_by={keys}}
end

-- Use references to earlier SELECT fields when a projection depends on them.
-- Rename aliases that would otherwise resolve to an input column.
function M.clean_calculated(plan,cols,sources,referenced)
  if not next(referenced) then return plan end
  local order_by,hidden={},{}
  for i,order in ipairs(plan.order_by) do
    if order.semantic_expr then
      -- Preserve the explicit alias even when independent RAND() calls
      -- have structurally identical expressions.
      order_by[i]={expr=order.expr,direction=order.direction}
    else
      for j,column in ipairs(plan.columns) do
        if M.equivalent(order.expr,column.expr) then
          order_by[i]={expr={kind='identifier',identifier={name=cols[j].name},type=cols[j].type},
            direction=order.direction}
          break
        end
      end
      if not order_by[i] then order_by[i],hidden[i]=order,true end
    end
  end
  local input_names,taken={},{}
  for _,source in ipairs(sources) do
    local key=(source.name or source.identifier.identifier.name):lower()
    input_names[key],taken[key]=true,true
  end
  for _,col in ipairs(cols) do taken[col.name:lower()]=true end
  local replacements={}
  local function rewrite(expr)
    if type(expr)~='table' then return expr end
    if replacements[expr] then return replacements[expr] end
    if expr.kind=='identifier' then return expr end
    local out={}
    for field,value in pairs(expr) do
      if field=='span' or field=='type' or field=='resolved_signature' then out[field]=value
      else out[field]=rewrite(value) end
    end
    return out
  end
  local final,renamed={},false
  for i,column in ipairs(plan.columns) do
    local expr,name=column.expr,cols[i].name
    local inner_name=name
    if referenced[expr] and not replacements[expr] and input_names[name:lower()] then
      local stem=name:lower():gsub('[^%w_]+','_')
      inner_name='calculated_'..stem
      while taken[inner_name:lower()] do inner_name=inner_name..'_' end
      taken[inner_name:lower()],renamed=true,true
    end
    local value=rewrite(expr)
    column.expr,column.alias=value,inner_name
    local ref={kind='identifier',identifier={name=inner_name},type=expr.type,span=expr.span}
    if referenced[expr] and not replacements[expr] then replacements[expr]=ref end
    final[i]={expr=ref,alias=inner_name~=name and name or nil,attributes=column.attributes}
  end
  if not renamed then plan.order_by=order_by; return plan end
  -- An outer SELECT restores aliases that shadow input names. Retain any
  -- unselected sort keys inside that projection until ORDER BY uses them.
  for i,order in ipairs(order_by) do
    if hidden[i] then
      local name='__sas_order_'..i
      while taken[name] do name=name..'_' end
      plan.columns[#plan.columns+1]={expr=rewrite(order.expr),alias=name}
      order_by[i]={expr={kind='identifier',identifier={name=name},type=order.expr.type},
        direction=order.direction}
    end
  end
  local distinct=plan.distinct
  plan.order_by,plan.distinct={},false
  return {kind='select',distinct=distinct,columns=final,from={query=plan,alias='calculated_values'},
    joins={},group_by={},order_by=order_by}
end

local function stage(plan,cols,refs,summary,bind,join_count,sources)
  local alias=summary and '__sas_summary' or '__sas_detail'
  local inner={kind='select',from=plan.from,joins=plan.joins,columns={},group_by={},order_by={}}
  plan.joins={}
  -- WHERE subqueries can add joins whose ON clause uses CALCULATED.
  -- They must run after the detail aliases, just like the rest of WHERE.
  if join_count then
    for i=join_count+1,#inner.joins do
      plan.joins[#plan.joins+1],inner.joins[i]=inner.joins[i],nil
    end
    if #plan.joins>0 and inner.from.name and not inner.from.alias then
      local parts=inner.from.name.parts
      inner.from.alias=parts[#parts]
    end
  end
  if summary then
    inner.where,inner.group_by=plan.where,plan.group_by
    plan.where,plan.having,plan.group_by=plan.having,nil,{}
  end
  plan.from={query=inner,alias=alias}
  local mapped,inner_cols,taken,source_ids={},{},{},{}
  -- A grouped stage has its own namespace. Keep the first output name
  -- for each producer, even if a later CALCULATED projects it again.
  -- Hidden expressions and detail-stage inputs still need private names.
  local preferred={}
  if summary and #inner.group_by>0 then
    plan.from.summary_stage=true
    for i,field in ipairs(plan.columns) do
      preferred[field.expr]=preferred[field.expr] or cols[i].name
    end
  end
  for _,col in ipairs(cols) do taken[col.name:lower()]=true end
  for _,source in ipairs(sources or {}) do
    if source.column_id then source_ids[source.column_id]=true end
    taken[(source.output_name or source.name):lower()]=true
  end
  local function expose(value)
    if mapped[value] then return mapped[value] end
    local name=preferred[value]
    if not name then
      name=alias..'_'..(#inner.columns+1)
      while taken[name] do name=name..'_' end
    end
    inner.columns[#inner.columns+1]={expr=value,alias=name}
    inner_cols[#inner_cols+1]={name=name,type=value.type}
    local ref={kind='identifier',identifier={identifier={name=name},qualifier=#plan.joins>0 and alias or nil},output_name=name,
      type=value.type,span=value.span,predicate_type=value.predicate_type,
      column_id=value.column_id}
    mapped[value]=ref
    return ref
  end
  -- Keep aliases in SELECT order for nested dependencies in the inner stage.
  if not summary then
    for _,c in ipairs(plan.columns) do if bind(c.expr) then expose(c.expr) end end
  end
  local function rewrite(node)
    if type(node)~='table' then return node end
    if mapped[node] then return mapped[node] end
    if #plan.joins>0 and node.column_id and not source_ids[node.column_id] then return node end
    if node.kind and (node.column_id or node.output_name or bind(node)) then return expose(node) end
    if node.kind=='identifier' then return node end -- ORDER BY projected alias
    local copy,keys={},{}
    mapped[node]=copy
    for k,v in pairs(node) do
      if type(v)~='table' or k=='type' or k=='span' or k=='attributes' or k=='resolved_signature' then copy[k]=v
      else keys[#keys+1]=k end
    end
    -- Rewriting creates named fields. Keep their numbering deterministic.
    table.sort(keys,function(a,b)
      if type(a)==type(b) then return a<b end
      return type(a)<type(b)
    end)
    for _,k in ipairs(keys) do copy[k]=rewrite(node[k]) end
    return copy
  end
  local remaining={}
  for i,c in ipairs(plan.columns) do
    local original=c.expr
    c.expr=rewrite(original)
    -- The inner stage may include private or renamed columns. Expand '*' by
    -- the original descriptors, never by the new physical list of fields.
    c.alias,c.wildcard_width,c.qualified_star=cols[i].name,nil,nil
    if refs[original] and c.expr.kind~='identifier' then remaining[c.expr]=true end
  end
  for _,join in ipairs(plan.joins) do join.on=rewrite(join.on) end
  plan.where=rewrite(plan.where)
  plan.having=rewrite(plan.having)
  plan.group_by=rewrite(plan.group_by)
  plan.order_by=rewrite(plan.order_by)
  return remaining,inner_cols,mapped
end

function M.before_filter(plan,cols,refs,sources,join_count)
  local selected,filters,seen={},{},{}
  for _,col in ipairs(plan.columns) do
    if col.expr.kind~='identifier' then selected[col.expr]=true end
  end
  local function mark(expr)
    if type(expr)~='table' or seen[expr] then return end
    seen[expr]=true
    if selected[expr] then filters[expr]=true end
    for _,child in pairs(expr) do mark(child) end
  end
  mark(plan.where)
  for i=join_count+1,#plan.joins do mark(plan.joins[i].on) end
  if not next(filters) then return refs,sources,{} end
  local remaining,inner_cols,mapped=stage(plan,cols,refs,false,function(node) return filters[node] end,join_count,sources)
  plan.from.query=M.clean_calculated(plan.from.query,inner_cols,sources,refs)
  return remaining,inner_cols,mapped
end

function M.after_group(plan,cols,refs,is_group_expression)
  -- Keep ordinary grouped projections and formatted keys on the direct path.
  -- A scalar on a key must instead read Spark's normalized GROUP BY output.
  local needed=next(refs)~=nil
  if not needed and #plan.group_by>0 then
    for _,field in ipairs(plan.columns) do
      local value=field.expr
      if value.function_id=='SAS_CHAR_PAD' then value=value.args[1] end
      if value.kind~='aggregate' and not value.column_id and not is_group_expression(value) then
        needed=true
        break
      end
    end
  end
  if needed then
    local remaining,inputs=stage(plan,cols,refs,true,function(node)
      return node.kind=='aggregate' or is_group_expression(node)
    end)
    if plan.where then
      -- HAVING is now a filter on grouped rows. A compound SELECT alias
      -- referenced by that filter also needs a single evaluation.
      remaining,inputs=M.before_filter(plan,cols,remaining,inputs,0)
    end
    return M.clean_calculated(plan,cols,inputs,remaining)
  end
end

return M
