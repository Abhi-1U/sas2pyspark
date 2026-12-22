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

--- Choose a storage type for new PySpark DATA-step variables before building
--- conditional expressions and the initial state of counted loops.
local spark_output=require('sas2pyspark.dialects.spark_output')
local M = {}

function M.blank(value)
  return value.kind=='literal' and value.type.kind=='character' and
    not value.macro_parts and value.value:match('^ *$')~=nil
end

local function observe(plan,value)
  if value.type.kind=='numeric' then
    local kind=spark_output.temporal_kind(value.type.semantic_kind,value.attributes or {},'idiomatic')
    if not plan.numeric or kind and not plan.numeric.semantic_kind then
      -- Do not copy expression-specific facts such as "exact integer" to
      -- the destination of other assignments.
      plan.numeric={kind='numeric',semantic_kind=kind,representation=kind and 'sas' or nil}
    end
  elseif value.type.kind=='character' and not M.blank(value) then
    plan.width=math.max(plan.width,value.type.length)
    plan.text=true
  end
  return plan.numeric or {kind='character',length=plan.width}
end

-- Group writes by destination, preserving source order within each group.
-- Resolve referenced columns on demand so x=y sees y's full type even if
-- y's first nonblank assignment occurs in a later branch. This scope is
-- detached from the live DATA step. The real pass validates every expression.
function M.preview(writes,first,scope,resolve)
  local pending,plans,order={},{},{}
  local started=false
  for _,st in ipairs(writes) do
    if st==first then started=true end
    if started and st.kind=='CountedDo' then
      scope[st.index.key]={name=st.index.raw,type={kind='numeric'}}
    elseif started and not scope[st.target.key] then
      local key=st.target.key
      if not pending[key] then
        pending[key]={}
        order[#order+1]=key
      end
      local list=pending[key]
      list[#list+1]=st
    end
  end
  local function infer(_,key)
    local list=pending[key]
    if not list then return end
    pending[key]=nil -- break cycles before following a reference
    for _,st in ipairs(list) do
      local ok,value=pcall(resolve,st,scope)
      if ok then
        if not plans[key] and M.blank(value) then plans[key]={width=value.type.length} end
        local typ=plans[key] and observe(plans[key],value) or value.type
        scope[key]={name=st.target.raw,type=typ,version_id=key}
        if not plans[key] then break end
      elseif type(value)~='table' or not value.source_error then
        error(value,0)
      end
    end
    return rawget(scope,key)
  end
  setmetatable(scope,{__index=infer})
  for _,key in ipairs(order) do infer(scope,key) end
  return plans
end

-- A numeric-to-character assignment uses the original slot's BESTw. width.
-- The ordinary assignment fitter pads destinations longer than BEST32.
local function convert(value,typ,st)
  local text=typ.kind=='character'
  local width=text and math.min(typ.length,32) or 32
  return {kind='call',function_id=text and 'PUT' or 'INPUT',args={value},
    type=text and {kind='character',length=width} or typ,span=st.span,
    resolved_signature={family='BEST',width=width,decimals=0,implicit=true},semantics={replay_safe=true}}
end

local function bytes(length)
  return length..(length==1 and ' byte' or ' bytes')
end

function M.new(ctx,step,reject)
  local idiomatic=ctx.options.spark_fidelity=='idiomatic'
  local slots,notices,order={},{},{}
  local function notice(st,detail)
    local key=st.target.key
    if not notices[key] then order[#order+1]=key end
    notices[key]={code='SAS-TYPE-INFERENCE',severity='warning',span=st.span,
      message=st.target.raw..' '..detail}
  end
  local function conflict(st)
    local message=st.target.raw..' has conflicting nonblank character and numeric assignments. Review the intended type and use INPUT or PUT explicitly.'
    ctx.report({code='SAS-TYPE-INFERENCE',severity='warning',span=st.span,message=message})
    reject(st,'SEM-ASSIGN',message)
  end
  local policy={}
  function policy.define(st,value,plan,explicit)
    local blank=M.blank(value)
    local typ=value.type
    slots[st.target.key]={blank=blank,explicit=explicit}
    if explicit then return explicit end
    if not blank then return typ end
    if plan and plan.numeric and plan.text then conflict(st) end
    if plan and plan.numeric then
      local kind=plan.numeric.semantic_kind or 'numeric'
      notice(st,'starts with a quoted blank. Inferred '..kind..
        ' and used NULL. SAS would keep a character field of width '..typ.length..'. Review the converted values.')
      return plan.numeric
    elseif plan and plan.width>typ.length then
      notice(st,'starts with a quoted blank. Widened from '..typ.length..' to '..plan.width..
        ' bytes to retain later text. Review SAS truncation.')
      return {kind='character',length=plan.width}
    end
    notice(st,'starts with a quoted blank. Keeping the SAS character width of '..bytes(typ.length)..'. Review the intended type.')
    return typ
  end

  function policy.fit(st,value,typ,quoted_missing)
    local key=st.target.key
    local slot=slots[key]
    if quoted_missing then
      if not (slot and slot.blank and not slot.explicit) then
        notice(st,'is numeric. A quoted missing value becomes NULL. Review the implicit conversion.')
      end
    elseif slot and typ.kind~=value.type.kind and value.type.kind~='boolean' and
        typ.kind~='boolean' and typ.semantic_kind~='digest' and value.type.semantic_kind~='digest' then
      if idiomatic and not (slot.explicit and typ.kind=='character') then conflict(st) end
      if typ.kind=='character' then
        notice(st,'keeps its SAS character width of '..bytes(typ.length)..'. Numeric values use BEST'..
          math.min(typ.length,32)..'. Review possible asterisks for values that do not fit.')
      else
        notice(st,'keeps its SAS numeric type. Review character-to-number conversion. Invalid text becomes missing.')
      end
      return convert(value,typ,st)
    elseif slot and slot.blank and typ.kind=='character' and value.type.kind=='character'
        and value.type.length>typ.length and not M.blank(value) then
      if idiomatic and not slot.explicit then
        reject(st,'SEM-ASSIGN','Cannot infer a safe width for '..st.target.raw..'. Specify LENGTH explicitly.')
      end
      notice(st,'starts with a quoted blank. SAS truncates later text to '..bytes(typ.length)..'. Review the result.')
    end
    return value
  end

  function policy.finish()
    if #order==0 then return end
    local messages={}
    for _,key in ipairs(order) do
      local diagnostic=notices[key]
      ctx.report(diagnostic)
      messages[#messages+1]=diagnostic.message
    end
    step.warnings=step.warnings or {}
    step.warnings['SAS-TYPE-INFERENCE']=messages
  end
  return policy
end

return M
