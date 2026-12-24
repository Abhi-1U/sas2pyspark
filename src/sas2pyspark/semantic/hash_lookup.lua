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

-- Resolve read-only DATASET hashes to cardinality-preserving lookup joins.
-- The join exposes private input fields. Writes to the PDV still occur at
-- the actual FIND site, so a miss leaves a prior assignment intact.
local nodes=require('sas2pyspark.ast.nodes')
local parser=require('sas2pyspark.parser.datastep')
local M={}

local function setup(st)
  if st.kind~='IfStatement' or st.else_branch or st.then_branch.kind~='DoBlock' then return end
  local e=st.condition
  while e.tag=='ParenthesizedExpr' do e=e.expression end
  if e.tag~='BinaryExpr' or (e.operator~='=' and e.operator~='eq') then return end
  local x,y=e.left,e.right
  if x.tag=='Literal' then x,y=y,x end
  if x.tag=='VariableRef' and x.name.key=='_n_' and y.kind=='number' and tonumber(y.value)==1
      and not y.macro_parts then
    for _,item in ipairs(st.then_branch.statements) do
      if item.kind=='HashDeclaration' then return st.then_branch.statements end
    end
  end
end
local function descriptor(st)
  return st.kind=='IfStatement' and not st.else_branch and st.condition.kind=='number' and
    not st.condition.macro_parts and tonumber(st.condition.value)==0 and st.then_branch.kind=='DescriptorSet'
end
local function index(cols)
  local result={}
  for _,col in ipairs(cols) do result[col.name:lower()]=col end
  return result
end
local function copy(t)
  local r={}
  for k,v in pairs(t) do r[k]=v end
  return r
end

function M.expand(statements,ctx,api)
  local active=false
  for _,st in ipairs(statements) do
    if st.kind=='HashDeclaration' or setup(st) then active=true;break end
  end
  if not active then return statements end
  local function fail(st,msg) api.reject(st,'SEM-HASH',msg) end
  local function resolve(ref)
    local name=api.dataset(ref,ctx,true)
    local options=api.options(ref,ctx,false)
    if options.where then fail(ref,'Apply WHERE to the lookup table before declaring the hash') end
    local cols=api.columns(name,ref,ctx)
    return name,api.project(cols,options,ref,ctx),cols
  end
  local objects,definitions,descriptors,initializers={},{},{},{}
  local variables,body,reserved={}, {},{}
  local set,source_schema,seen_write
  local status_targets={}
  local function declaration(st)
    if st.kind=='HashDeclaration' then
      local key=st.object.key
      if objects[key] then fail(st,'Repeated hash declaration '..key) end
      local ref,after,issues=parser.parse_dataset_ref(st.dataset,1)
      if not ref or #issues>0 or st.dataset:sub(after):find('%S') then fail(st,'Expected one literal hash DATASET name') end
      ref.span=st.span
      local name,columns,all=resolve(ref)
      local policy=st.duplicate and st.duplicate:lower() or 'first'
      if policy~='first' and policy~='replace' and policy~='r' and policy~='error' and policy~='e' then
        fail(st,'Expected DUPLICATE: "REPLACE" or "ERROR"')
      end
      local h={source=name,lookup=index(columns),columns=all,keys={},fields={},declaration=st,
               replace=policy=='replace' or policy=='r',unique=policy=='error' or policy=='e'}
      objects[key]=h
      definitions[#definitions+1]=h
    elseif st.kind=='HashDefinition' then
      local h=objects[st.object.key]
      if not h or h.done then fail(st,'Define hash keys and data after DECLARE and before DEFINEDONE') end
      if st.target then status_targets[st.target.key]=st end
      if st.method=='DEFINEDONE' then
        if #h.keys==0 then fail(st,'DEFINEKEY must precede DEFINEDONE') end
        h.done=true
      else
        local fields=st.method=='DEFINEKEY' and h.keys or h.fields
        for _,id in ipairs(st.fields) do
          if not h.lookup[id.key] then fail(st,'Unknown lookup column '..id.raw) end
          for _,prev in ipairs(fields) do if id.key==prev.key then fail(st,'Repeated hash column '..id.raw) end end
          fields[#fields+1]=id
        end
      end
    elseif descriptor(st) then
      local _,cols=resolve(st.then_branch.dataset)
      for _,col in ipairs(cols) do descriptors[#descriptors+1]=col end
    elseif st.kind=='CallStatement' and st.routine.key=='missing' then
      initializers[#initializers+1]={statement=st,after_set=set~=nil}
    elseif st.kind~='CommentStatement' then fail(st,'Keep hash initialization separate from executable statements') end
  end
  for _,st in ipairs(statements) do
    local block=setup(st)
    if block then
      for _,item in ipairs(block) do declaration(item) end
    elseif st.kind=='HashDeclaration' or st.kind=='HashDefinition' or descriptor(st) then declaration(st)
    else
      if st.kind=='SetStatement' then
        if set or #st.sources~=1 then fail(st,'Hash lookups require one SET dataset') end
        set=st
        local ref=st.sources[1]
        local name=api.dataset(ref,ctx,true)
        local schema=api.columns(name,ref,ctx)
        local projected={options={},span=ref.span}
        for _,option in ipairs(ref.options) do
          if option.name.key~='in' then projected.options[#projected.options+1]=option end
        end
        source_schema=index(api.project(schema,api.options(projected,ctx,false,true),ref,ctx))
        for _,c in ipairs(schema) do reserved[c.name:lower()]=true end
      elseif st.kind=='AttributeStatement' and st.attribute=='LENGTH' then
        for _,v in ipairs(st.entries) do if v.kind=='Identifier' then variables[v.value.key]=true end end
      end
      body[#body+1]=st
    end
  end
  if not set then fail(definitions[1].declaration,'Hash lookups require a driving SET input') end
  local function reserve(node,seen)
    if type(node)~='table' or seen[node] then return end
    seen[node]=true
    if type(node.key)=='string' then reserved[node.key]=true end
    for key,v in pairs(node) do if key~='span' then reserve(v,seen) end end
  end
  reserve(statements,{})
  local plan={joins={},helpers={}}
  local serial=0
  local function helper(typ)
    local name
    repeat serial=serial+1;name='__sas_lookup_'..serial until not reserved[name]
    plan.helpers[#plan.helpers+1]={name=name,type=typ}
    return name
  end
  local declarations,retained={},{}
  local function declare(c,retain)
    local key=c.name:lower()
    if source_schema[key] then return end
    local entry={kind='Identifier',value=nodes.identifier(c.name)}
    if not variables[key] then
      local entries={entry}
      if c.type.kind=='character' then entries[#entries+1]={kind='Literal',value='$'} end
      entries[#entries+1]={kind='Literal',value=tostring(c.type.length or 8)}
      declarations[#declarations+1]={kind='AttributeStatement',attribute='LENGTH',entries=entries,options={},span=set.span}
    end
    if retain and not retained[key] then
      declarations[#declarations+1]={kind='AttributeStatement',attribute='RETAIN',entries={entry},options={},span=set.span}
      retained[key]=true
    end
    variables[key]=true
  end
  local cleared={}
  for _,st in ipairs(body) do
    if st==set then seen_write=true
    elseif seen_write and st.kind=='CallStatement' and st.routine.key=='missing' then
      for _,v in ipairs(st.arguments) do if v.tag=='VariableRef' then cleared[v.name.key]=true end end
    elseif seen_write and st.kind~='AttributeStatement' and st.kind~='CommentStatement' then break end
  end
  for _,col in ipairs(descriptors) do declare(col,not cleared[col.name:lower()]) end
  for _,h in ipairs(definitions) do
    if not h.done and (#h.keys>0 or #h.fields>0) then fail(h.declaration,'Missing DEFINEDONE()') end
    for _,id in ipairs(h.fields) do declare(h.lookup[id.key]) end
  end
  for _,item in ipairs(initializers) do
    local st=item.statement
    for _,arg in ipairs(st.arguments) do
      if arg.tag~='VariableRef' or not (variables[arg.name.key] or source_schema[arg.name.key]) then
        fail(st,'Use CALL MISSING with declared lookup fields or input columns')
      end
      if item.after_set and source_schema[arg.name.key] then
        fail(st,'Initialize driving columns before SET in the hash definition block')
      end
    end
  end

  local result={}
  local function emit(st) result[#result+1]=st end
  local started=false
  local function lookup(call)
    local h=objects[call.object.key]
    if not h or not h.done then fail(call,'FIND and CHECK require a declared hash with DEFINEKEY and DEFINEDONE') end
    if not started then fail(call,'FIND and CHECK must follow SET') end
    local keys=#call.keys>0 and call.keys or h.keys
    if #keys~=#h.keys then fail(call,'Supply one KEY: variable for every DEFINEKEY column') end
    local join=h.join
    if not join then
      join={source=h.source,keys={},payload={},order={},rc=helper({kind='numeric'}),replace=h.replace}
      h.join=join
      plan.joins[#plan.joins+1]=join
      local meta=api.order(h.source,call,ctx)
      if not h.unique then
        local seq=meta.sequence or (meta.stable and meta.unique and meta.key and {{name=meta.key}}) or {}
        local scope=index(h.columns)
        for _,item in ipairs(seq) do
          local col=scope[item.name:lower()]
          if not col then fail(call,'Missing hash observation order column '..item.name) end
          join.order[#join.order+1]={column=col,descending=item.descending or false}
        end
        if h.replace and #join.order==0 then fail(call,'DUPLICATE: "REPLACE" requires --observation-order for '..h.source) end
      end
    end
    for i,id in ipairs(keys) do
      local input=source_schema[id.key]
      local key=h.lookup[h.keys[i].key]
      if not input or input.type.kind~=key.type.kind then
        fail(call,'Use an unchanged SET key of matching type for '..id.raw)
      end
      if join.keys[i] and join.keys[i].input~=input then fail(call,'Use a consistent key mapping for each hash') end
      join.keys[i]={input=input,lookup=key}
    end
    -- Check the resolved PDV versions before the first write of this call.
    -- This covers indirect mutations through arrays, OF lists and IF arms.
    emit({kind='HashKeyCheck',keys=keys,span=call.span})
    local function ref(name) return {tag='VariableRef',name=nodes.identifier(name),span=call.span} end
    if call.method=='find' then
      for i,id in ipairs(h.fields) do
        local col=h.lookup[id.key]
        if not join.payload[i] then join.payload[i]={column=col,name=helper(col.type)} end
        local value=ref(join.payload[i].name)
        local action={kind='Assignment',target=id,value=value,expression=value,span=call.span}
        local test={tag='BinaryExpr',operator='=',left=ref(join.rc),span=call.span,
          right={tag='Literal',kind='number',value=0,span=call.span}}
        emit({kind='IfStatement',condition=test,then_branch=action,span=call.span})
      end
    end
    return ref(join.rc)
  end
  local function expression(e)
    if not e then return end
    if e.tag=='HashCall' then return lookup(e) end
    if e.tag=='BinaryExpr' and e.operator~='and' and e.operator~='or' then
      local n=copy(e)
      n.left,n.right=expression(e.left),expression(e.right)
      return n
    end
    if e.tag=='ParenthesizedExpr' or e.tag=='UnaryExpr' then
      local n=copy(e)
      local key=e.tag=='UnaryExpr' and 'operand' or 'expression'
      n[key]=expression(e[key])
      return n
    end
    return e
  end
  for _,st in ipairs(body) do
    if st==set then
      for _,decl in ipairs(declarations) do emit(decl) end
      started=true
      emit(st)
    elseif st.kind=='HashStatement' then lookup(st.call)
    elseif st.kind=='Assignment' then
      local n=copy(st)
      n.value=expression(st.value)
      n.expression=n.value
      if st.value.tag=='HashCall' then status_targets[st.target.key]=nil end
      emit(n)
    elseif st.kind=='IfStatement' or st.kind=='SubsettingIf' then
      local n=copy(st)
      n.condition=expression(st.condition)
      emit(n)
    else emit(st) end
  end
  for _,st in pairs(status_targets) do fail(st,'Assign the definition status variable again with FIND or CHECK') end
  for _,h in ipairs(definitions) do
    if not h.join then
      ctx.report({code='SAS-HASH-UNUSED',severity='warning',span=h.declaration.span,
        message='Unused hash '..h.declaration.object.raw..' has no FIND or CHECK. No lookup will run.'})
    end
  end
  if #plan.joins>0 then return result,plan end
  return result
end
return M
