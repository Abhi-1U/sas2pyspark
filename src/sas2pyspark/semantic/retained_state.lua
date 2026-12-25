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

-- Expand RETAIN lists before binding PDV slots. A scalar initializes the
-- preceding group, a parenthesized list assigns one value to each name.
local arrays=require('sas2pyspark.semantic.arrays')
local M={}

function M.declare(st,variables,declare,reject)
  local function invalid(message) reject(st,'SEM-RETAIN',message) end
  local entries={}
  for i,e in ipairs(st.entries) do
    -- Distinguish a minus sign before a constant from the dash in x1-x4.
    if e.value=='-' and st.entries[i+1] and st.entries[i+1].kind=='Literal' then
      entries[i]={kind='Sign',value='negative'}
    else entries[i]=e end
  end
  if #entries==0 or #st.options~=0 then invalid('Expected named RETAIN variables') end
  local at=1
  while entries[at] do
    local names
    names,at=arrays.members(entries,at,variables,invalid,function(count)
      if count>arrays.max_new_members then invalid('RETAIN variable list is too large') end
    end)
    if #names==0 then invalid('Expected a variable after the RETAIN initializer') end
    local token=entries[at]
    local values={}
    if token and token.kind=='Group' then
      local i,tokens=1,token.tokens
      if #tokens==0 then invalid('Empty RETAIN initializer list') end
      while tokens[i] do
        local count=1
        if tokens[i+1]=='*' then
          count=tonumber(tokens[i])
          if not count or count<1 or count%1~=0 then invalid('Expected a positive repeat count') end
          i=i+2
        end
        local sign=''
        if tokens[i]=='-' or tokens[i]=='+' then sign=tokens[i]; i=i+1 end
        if not tokens[i] or tokens[i]==',' then invalid('Expected a RETAIN initial value') end
        local value=sign..tokens[i]
        if #values+count>#names then invalid('More RETAIN initial values than variables') end
        for _=1,count do
          values[#values+1]={kind='Literal',token_type=value:match("^[\"']") and 'string' or 'number',value=value}
        end
        i=i+1
        if tokens[i]==',' then i=i+1 end
      end
      at=at+1
    elseif token then
      local sign=''
      if token.kind=='Sign' or token.value=='+' then
        sign=token.kind=='Sign' and '-' or '+'
        at=at+1
        token=entries[at]
      end
      if not token or token.kind~='Literal' then invalid('Expected a RETAIN initial value') end
      if sign~='' then token={kind='Literal',token_type='number',value=sign..token.value} end
      for i=1,#names do values[i]=token end
      at=at+1
    end
    for i,name in ipairs(names) do
      declare(st,name,values[i])
    end
  end
end

-- Dynamic recurrences such as a balance and accrued interest read a previous
-- PDV slot and write it multiple times. Preserve assignment order and bind
-- each external value to the observation that originally supplied it.
local function variables(e,visit)
  if type(e)~='table' then return end
  if e.kind=='variable' then visit(e);return end
  for _,name in ipairs{'left','right','operand','test','if_true','if_false','value','low','high'} do
    variables(e[name],visit)
  end
  for _,item in ipairs(e.args or e.values or {}) do variables(item,visit) end
end

local function independent(e,seeds,local_ids)
  local ok=true
  variables(e,function(col)
    if seeds[col.version_id] or local_ids[col.version_id] then ok=false end
  end)
  return ok
end

local function independent_window(op,seeds,local_ids)
  return independent(op.expr,seeds,local_ids) and independent(op.guard,seeds,local_ids)
    and (not op.reset or independent(op.reset.guard,seeds,local_ids) and independent(op.reset.value,seeds,local_ids))
end

-- Multiple guarded replacements of one slot can share a single last-write
-- window. In particular FIRST.key may reset a flag on the very row where a
-- second condition sets it. The last matching assignment wins, even if its
-- value is missing. Keep reads of intermediate versions on the fold path.
local function replacements(ops,first,last,seeds,finals,retained,require_order)
  local result,pending,intermediate={},{},{}
  local function simple(e)
    return e.kind=='variable' or e.kind=='literal' or e.kind=='missing'
  end
  for i,op in ipairs(ops) do
    if i<first or i>last then
      result[#result+1]=op
    elseif op.kind=='assign' and not op.temporary and retained[op.target.name:lower()] then
      local key=op.target.name:lower()
      local previous=pending[key]
      local e=op.expr
      if e.kind~='conditional' or e.if_false.kind~='variable' then return end
      local prior=e.if_false.version_id
      if previous and prior~=previous.target.version_id or not previous and seeds[prior]~=key then return end
      -- Guards can appear in both the write indicator and the chosen value.
      -- Never repeat volatile calls or skip evaluation of a checked expression.
      local guard,value=e.test,e.if_true
      if not (simple(guard) or guard.kind=='binary' and guard.type.kind=='boolean'
          and simple(guard.left) and simple(guard.right)) or not simple(value)
          or not independent(guard,seeds,intermediate) or not independent(value,seeds,intermediate) then return end
      if previous then
        value={kind='conditional',test=guard,if_true=value,if_false=previous.expr,type=e.type,span=e.span}
        guard={kind='binary',operator='or',left=previous.guard,right=guard,type={kind='boolean'},span=e.span}
      end
      local write={kind='ordered_value',mode='retain',target=op.target,span=op.span,
        expr=value,guard=guard,initial=retained[key].initial}
      local id=op.target.version_id
      if finals[id] then
        write.order=require_order(op)
        result[#result+1]=write
        pending[key]=nil
      else
        pending[key]=write
        intermediate[id]=true
      end
    elseif op.kind=='assign' or op.kind=='ordered_value' or op.kind=='ordered_sum' then
      if not independent_window(op,seeds,intermediate) then return end
      result[#result+1]=op
    else return end
  end
  if not next(pending) then return result end
end

function M.fold(step,initials,retained,bindings,require_order,warn,reject)
  local seeds,finals={},{}
  for _,op in ipairs(initials) do
    local key=op.target.name:lower()
    local col=bindings[key]
    if op.retain and retained[key] and col.version_id~=op.target.version_id then
      seeds[op.target.version_id]=key
      finals[col.version_id]=op.target.version_id
    end
  end
  local ops=step.statements
  local first,last
  for i,op in ipairs(ops) do
    if op.target and finals[op.target.version_id] then last=i end
    local function read(e)
      if seeds[e.version_id] then first=first or i end
    end
    variables(op.expr,read); variables(op.test,read); variables(op.guard,read)
    if op.kind=='output' or op.kind=='counted_loop' then first=first or i end
  end
  -- A straight overwrite never consults previous state.
  if not first or not last or first>last then return end
  local windows=replacements(ops,first,last,seeds,finals,retained,require_order)
  if windows then step.statements=windows;return end
  local start=ops[first]
  local result,local_ids,seen={}, {}, {}
  local plan={kind='retained_chain',order=require_order(start),span=start.span,
    assignments={},inputs={}}
  for i=1,first-1 do result[#result+1]=ops[i] end
  for i=first,last do
    local op=ops[i]
    if op.kind=='assign' and op.temporary and independent(op.expr,seeds,local_ids) then
      -- A saved IF/ELSE predicate can feed an independent sum window, even
      -- when other assignments really do need the ordered recurrence.
      result[#result+1]=op
    elseif op.kind=='assign' then
      variables(op.expr,function(col)
        local id=col.version_id
        if not local_ids[id] and not seeds[id] and not seen[id] then
          plan.inputs[#plan.inputs+1]=id
          seen[id]=true
        end
      end)
      local id=op.target.version_id
      local_ids[id]=true
      plan.assignments[#plan.assignments+1]={target=op.target,expr=op.expr,seed=finals[id],temporary=op.temporary}
    elseif op.kind=='ordered_value' or op.kind=='ordered_sum' then
      -- Independent windows can run before the recurrence. A retained value
      -- feeding a queue that in turn feeds the recurrence would be cyclic.
      if not independent_window(op,seeds,local_ids) then
        reject(op,'SEM-RETAIN-UPDATE','A window between retained updates depends on the current retained state')
      end
      result[#result+1]=op
    else
      reject(op,'SEM-RETAIN-UPDATE','Place loops, filters and OUTPUT outside the sequence of retained updates')
    end
  end
  if #plan.assignments>64 then
    reject(start,'SEM-RETAIN-UPDATE','Split the retained recurrence into smaller steps (64 assignments per fold)')
  end
  result[#result+1]=plan
  for i=last+1,#ops do result[#result+1]=ops[i] end
  step.statements=result
  warn(start,'SAS-RETAIN-FOLD','Dependent RETAIN assignments replay the ordered prefix for every observation. Check cost on large inputs.')
end
return M
