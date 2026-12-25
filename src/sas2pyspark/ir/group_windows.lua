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


-- Recognize partition-local work in an ordered DATA step. These are renderer
-- plans keyed by IR node, so a failed native lowering leaves the IR intact.
local M={}

local function copy(t)
  local out={}
  for k,v in pairs(t) do out[k]=v end
  return out
end

local function constant(e,n)
  return e.kind=='literal' and not e.macro_parts and e.value==n
end

local function indicator(e)
  return e.kind=='conditional' and constant(e.if_true,1) and constant(e.if_false,0)
end

-- The sequence may already start with BY columns (e.g. PROC SORT). A
-- separate sequence is sufficient only with checked sorted_by metadata.
function M.order(by,depth)
  if by.notsorted or by.order.partition_prefix then return end
  local keys=by.order.keys
  for i,column in ipairs(by.prefix) do
    if not keys[i] or keys[i].version_id~=column.version_id then
      if not by.sorted then return end
      local combined={}
      -- The sequence already orders the remaining BY columns, including
      -- DESCENDING ones. Only prepend columns that define the partition.
      for j=1,depth or #by.prefix do combined[j]=by.prefix[j] end
      for _,key in ipairs(keys) do combined[#combined+1]=key end
      return combined
    end
  end
  return keys
end

local function aligned(by,order)
  if order.partition_prefix or #by.order.keys~=#order.keys then return false end
  for i,key in ipairs(order.keys) do
    local ref=by.order.keys[i]
    if ref.version_id~=key.version_id or ref.descending~=key.descending then return false end
  end
  return true
end

local function grouped(plan,depth,by)
  local result=copy(plan)
  result.order=copy(plan.order)
  result.order.keys=M.order(by,depth)
  result.order.partition_prefix=depth
  result.reset=nil
  return result
end

function M.plan(source,roots,native_calendar)
  local nodes,defs,first,queues={},{},{},{}
  local n=source
  while n and n.kind~='Scan' do
    if n.kind~='GroupFlag' and n.kind~='Compute' and n.kind~='Filter' and
        n.kind~='WindowState' and n.kind~='QueueState' then return end
    nodes[#nodes+1]=n
    n=n.input
  end
  if not n then return end
  local by,keys,plans=nil,nil,{}
  local boundaries,aliases,expressions,totals={},{},{},{}
  -- Follow versioned copies and the compiler's saved IF condition. An
  -- arbitrary predicate involving FIRST (e.g. FIRST.id AND valid) is unsafe.
  local function resolve(e,boolean)
    while e do
      if boolean and indicator(e) then e=e.test
      elseif e.kind=='variable' and defs[e.version_id] then e=defs[e.version_id]
      else return e end
    end
  end
  local function partition(test,order)
    local flag=resolve(test,true)
    local depth=flag and first[flag.version_id]
    if depth and keys and depth<#keys and aligned(by,order) then return depth end
  end
  local function missing_input(test)
    local expr=resolve(test,true)
    if expr.kind=='binary' and expr.operator=='=' and expr.left.kind=='variable' and
        expr.left.type.kind=='numeric' and expr.right.kind=='missing' then return expr.left end
  end
  -- IF NOT MISSING(x) THEN total+x has the same increment as total+x.
  -- Restrict the simplification to this exact test of the same version.
  local function increment(e,zero)
    if e.kind=='conditional' and e.test.kind=='unary' and e.test.operator=='not' and
        e.if_true.kind=='variable' and (zero and constant(e.if_false,0) or e.if_false.kind=='missing') then
      local col=missing_input(e.test.operand)
      if col and col.version_id==e.if_true.version_id then return e.if_true end
    end
    return e
  end
  local function accumulator(plan)
    local reset=plan.reset
    if plan.kind=='retain' and not reset then
      -- FIRST.key OR another write guarantees that every group starts
      -- with a replacement. Keep both the guard and the winning value.
      local test=plan.guard
      while test and test.kind=='binary' and test.operator=='or' do
        test=test.left
        local depth=partition(test,plan.order)
        if depth then return grouped(plan,depth,by) end
      end
      -- F.first evaluates its input on the entire frame. An arbitrary
      -- update (e.g. RAND) may only be evaluated on the guarded rows.
      if plan.expression.kind~='variable' then return end
      local depth=partition(plan.guard,plan.order)
      if not depth then return end
      local result=grouped(plan,depth,by)
      result.kind,result.guard,result.initial='group_first',nil,nil
      return result
    end
    if not reset then return end
    local depth=partition(reset.guard,plan.order)
    local seed=reset.value
    if not depth then return end
    -- A calendar cursor seeded by an input at FIRST.key needs only the
    -- first value in this prefix, even when that value is missing. Keep
    -- expressions and conversions on the guarded path: evaluating them
    -- for every row could raise errors or change volatile expressions.
    local unit=native_calendar and plan.target.type.semantic_kind
    if (unit=='date' or unit=='datetime') and seed.kind=='variable' and
        seed.type.semantic_kind==unit and (plan.kind=='retain_sum' or plan.kind=='running_sum') then
      local result=grouped(plan,depth,by)
      result.group_seed=seed
      return result
    end
    if seed.macro_parts or (seed.kind~='missing' and
        (seed.kind~='literal' or type(seed.value)~='number')) then return end
    local result=grouped(plan,depth,by)
    if plan.kind=='running_sum' then
      result.expression=increment(plan.expression,true)
      result.initial=seed.kind=='missing' and 0 or seed.value
      -- A zero seed can also be the SAS epoch. Keep the typed accumulator
      -- and never alias its calendar result to a plain count or sum.
      if result.initial==0 and unit~='date' and unit~='datetime' then
        local e=resolve(result.expression)
        if constant(e,1) then result.kind='group_count'
        elseif indicator(e) then
          result.kind='group_indicator'
          local col=missing_input(e.test)
          if col then result.kind,result.expression='group_missing',col end
        elseif result.expression.kind=='variable' then
          -- Reuse only identical, zero-seeded sums over the same version,
          -- order and BY depth. Never evaluate a volatile call twice.
          local id=result.expression.version_id
          totals[depth]=totals[depth] or {}
          aliases[plan.target.version_id]=totals[depth][id]
          totals[depth][id]=plan.target.version_id
        end
      end
    else
      result.initial=seed
      if seed.kind=='missing' and (plan.kind=='retain_max' or plan.kind=='retain_min') then
        result.kind='group_'..plan.kind:sub(8)
        result.expression=increment(plan.expression,false)
      end
    end
    return result
  end
  for i=#nodes,1,-1 do
    local node=nodes[i]
    local plan=node.plan
    if node.kind=='GroupFlag' then
      if by then return end
      by=plan
      keys=M.order(by)
      for _,flag in ipairs(by.flags) do
        boundaries[flag.target.version_id]=true
        if flag.direction=='previous' then first[flag.target.version_id]=flag.depth end
      end
    elseif node.kind=='Filter' then
      -- A subsetting IF can remove the row that carried the reset.
      first={}
    elseif node.kind=='WindowState' then
      plans[node]=accumulator(plan)
    elseif node.kind=='QueueState' then
      -- A masked DIF(date/time) can use the same local LAG as a masked
      -- queue. An unmasked DIF must still see the preceding BY group.
      local unit=native_calendar and plan.expression.type.semantic_kind
      if not plan.guard and plan.depth==1 and plan.target.type.kind=='numeric' and
          plan.expression.kind=='variable' and (not plan.difference or unit=='date' or unit=='datetime') then
        queues[plan.target.version_id]=plan
      end
    elseif node.kind=='Compute' then
      for _,a in ipairs(node.assignments) do
        local e=a.expression
        defs[a.version_id]=e
        if indicator(e) and boundaries[e.test.version_id] then
          aliases[a.version_id]=e.test.version_id
        elseif e.kind=='conditional' and e.if_false.kind=='variable' and a.type.kind=='numeric' then
          local prior=defs[e.if_false.version_id]
          if prior and prior.kind=='missing' then
            expressions[a]=copy(e)
            expressions[a].if_false=prior
          end
        end
        -- Only the masked read is partition-local. Other reads of the same
        -- queue still see the previous group, as do conditional SAS queues.
        if e.kind=='conditional' and e.if_true.kind=='missing' and a.type.kind=='numeric' then
          local prior=resolve(e.if_false)
          local queue=prior and queues[prior.version_id]
          local depth=queue and partition(e.test,queue.order)
          if depth then
            local masked=grouped(queue,depth,by)
            masked.target={name=a.name,version_id=a.version_id,type=a.type}
            plans[a]=masked
          end
        end
      end
    end
  end
  if next(plans) then
    return {plans=plans,by=by,keys=keys,source=source,roots=roots,scan=n,
      aliases=aliases,expressions=expressions}
  end
end

return M
