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

--- Resolve catalog operations and update descriptors in statement order.
local symbols=require('sas2pyspark.semantic.symbols')
local M={}

-- Expand member lists before analysis so each operation sees the descriptor
-- left by its predecessor, including across RUN groups in PROC DATASETS.
function M.management(step)
  local operations={}
  local function bad(node)
    return nil,{code='SEM-DATASETS',severity='error',span=node.span,
      message='Expected explicit dataset names, LIBRARY=, KILL, DELETE or CHANGE old=new'}
  end
  local function add(action,name,to,node)
    operations[#operations+1]={action=action,member=name,to=to,span=node.span,procedure=step.procedure}
  end
  local tokens=step.management
  local i,lib,kill=1,nil,false
  local function accept(key)
    local t=tokens[i]
    if t and (t.key or t.raw)==key then i=i+1;return true end
  end
  local function word()
    local t=tokens[i]
    if t and t.type=='word' and t.key~='_ALL_' then i=i+1;return t.raw end
  end
  if step.procedure=='DELETE' then
    if not accept('DATA') or not accept('=') or not tokens[i] or #step.statements>0 then return bad(step) end
    while tokens[i] do
      local name=word()
      if not name then return bad(step) end
      if accept('.') then
        local member=word()
        if not member then return bad(step) end
        name=name..'.'..member
      end
      add('drop',name,nil,step)
    end
    return operations
  end
  local function memtype()
    return (accept('MEMTYPE') or accept('MTYPE')) and accept('=') and accept('DATA')
  end
  while tokens[i] do
    if accept('LIBRARY') or accept('LIB') then
      if lib or not accept('=') then return bad(step) end
      lib=word()
      if not lib then return bad(step) end
    elseif accept('KILL') then kill=true
    elseif not (accept('NOLIST') or accept('NOWARN') or accept('NOPRINT') or memtype()) then
      return bad(step)
    end
  end
  lib=lib or 'work'
  if kill then add('kill',lib,nil,step) end
  for _,st in ipairs(step.statements) do
    tokens,i=st.tokens,1
    local change=accept('CHANGE')
    if not change and not accept('DELETE') then return bad(st) end
    if not tokens[i] then return bad(st) end
    repeat
      local old=word()
      if not old then return bad(st) end
      if change then
        if not accept('=') then return bad(st) end
        local new=word()
        if not new then return bad(st) end
        add('rename',lib..'.'..old,lib..'.'..new,st)
      else add('drop',lib..'.'..old,nil,st) end
    until not tokens[i] or tokens[i].raw=='/'
    if tokens[i] and not (accept('/') and memtype() and not tokens[i]) then return bad(st) end
  end
  if #operations==0 then return bad(step) end
  return operations
end

function M.build(st,ctx,api)
  local opts,action=ctx.options,st.action
  local function fail(message) api.reject(st,'SEM-MUTATION',message) end
  if opts.dialect~='pyspark' or opts.spark_profile=='minio-hive' then
    fail('Table mutations require PySpark with the Delta or generic profile')
  end
  local function mapped(name)
    return symbols.spark_dataset(opts.preserve_source_names and name or name:lower(),opts.spark_schema)
  end
  local plan={kind='mutation',action=action,procedure_name=st.procedure or 'SQL'}
  local step={kind='proc',proc_kind='procedure',plan=plan,span=st.span}
  if action=='kill' then
    if st.member:lower()~='work' or not opts.spark_lazy_work then
      fail('KILL requires LIBRARY=WORK with lazy WORK enabled')
    end
    step.clear_work=true
    return step
  end
  local target=st.member and mapped(st.member) or api.dataset(st.name,ctx)
  local function ordinary(name)
    if not name:match('^[%a_][%w_]*$') and not name:match('^[%a_][%w_]*%.[%a_][%w_]*$') then
      fail('Expected an ordinary catalog identifier')
    end
  end
  ordinary(target)
  plan.target=target
  plan.work=opts.spark_lazy_work and symbols.dataset_key(target):match('^work%.')~=nil
  if action=='drop' then step.remove=target;return step end
  local columns=api.columns(target,st,ctx)
  if action=='rename' then
    local to=mapped(st.to)
    ordinary(to)
    if api.columns(to,st,ctx,true) then fail('CHANGE destination already exists: '..to) end
    step.remove,plan.to=target,to
    return step,to,columns
  end
  step.updates_output=true
  local index,used={},{}
  for _,c in ipairs(columns) do index[c.name:lower()]=c end
  local function bind(id,new)
    local name=api.spelling(id,opts)
    local key=name:lower()
    if not name:match('^[%a_][%w_]*$') or used[key] or (index[key]~=nil)==new then
      fail('Invalid, unknown or conflicting column '..name)
    end
    used[key]=true
    return new and name or index[key]
  end
  if action=='modify' then
    local replacements,out={},{}
    plan.fields={}
    for _,field in ipairs(st.fields) do
      local col=bind(field.name,false)
      local kind=field.datatype and field.datatype.key or 'char'
      local n=field.length
      if col.type.kind~='character' or (kind~='char' and kind~='character' and kind~='varchar') or
          not n or n%1~=0 or n<1 or n>32767 then fail('MODIFY requires an existing character column and width') end
      local attr={length=n}
      for k,v in pairs(col.attributes or {}) do if k~='length' then attr[k]=v end end
      local updated={name=col.name,type={kind='character',length=n},attributes=attr}
      replacements[col]=updated
      plan.fields[#plan.fields+1]=updated
    end
    for i,col in ipairs(columns) do out[i]=replacements[col] or col end
    return step,target,out
  elseif action=='add' then
    local out={table.unpack(columns)}
    plan.fields={}
    for _,f in ipairs(st.fields) do
      local name=bind(f.name,true)
      local kind=f.datatype.key
      local t
      if kind=='char' or kind=='character' or kind=='varchar' then
        local n=f.length or 8
        if n%1~=0 or n<1 or n>32767 then fail('Invalid character width') end
        t={kind='character',length=n}
      elseif (kind=='num' or kind=='numeric' or kind=='double' or kind=='integer' or kind=='int')
          and (not f.length or f.length==8) then t={kind='numeric'}
      else fail('Expected CHAR(n) or NUMERIC') end
      local field={name=name,type=t}
      out[#out+1]=field
      plan.fields[#plan.fields+1]=field
    end
    return step,target,out
  elseif action=='drop_columns' or action=='rename_columns' then
    local changes,out={},{}
    plan.fields={}
    for _,id in ipairs(st.columns or {}) do
      local c=bind(id,false)
      changes[c]=true
      plan.fields[#plan.fields+1]={name=c.name}
    end
    for _,pair in ipairs(st.changes or {}) do
      local c,new=bind(pair.old,false),bind(pair.new,true)
      changes[c]=new
      plan.fields[#plan.fields+1]={name=c.name,to=new}
    end
    for _,c in ipairs(columns) do
      if not changes[c] then out[#out+1]=c
      elseif changes[c]~=true then
        out[#out+1]={name=changes[c],type=c.type,attributes=c.attributes}
      end
    end
    if #out==0 then fail('Cannot drop every column') end
    return step,target,out
  end

  -- Resolve against a single pre-update row. Reuse SQL missing-value,
  -- comparison, date and arithmetic rules without parsing raw Spark SQL.
  local function expressions(values,source)
    local from={}
    if source then from[1]={kind='TableReference',name=st.name,dataset_options={},span=st.span} end
    local q={kind='SelectStatement',span=st.span,from=from,joins={},where=st.where,
      mutation=true,values=values}
    return api.query(q,ctx).plan
  end
  local function compatible(c,value)
    if value.type.kind~=c.type.kind and value.kind~='missing' and
        not (value.type.kind=='boolean' and c.type.kind=='numeric') then
      fail('Incompatible assignment to '..c.name)
    end
  end
  if action=='update' or action=='delete' then
    local values={}
    plan.fields={}
    for i,pair in ipairs(st.assignments or {}) do
      plan.fields[i]=bind(pair.name,false)
      values[i]=pair.value
    end
    local q=expressions(values,true)
    plan.where,plan.values=q.where,q.columns
    for i,v in ipairs(q.columns) do compatible(plan.fields[i],v.expr) end
  elseif action=='insert' then
    local dest={}
    if st.columns then
      for i,id in ipairs(st.columns) do dest[i]=bind(id,false) end
    else dest=columns end
    plan.columns,plan.dest,plan.rows=columns,dest,{}
    local function check(items)
      if #items~=#dest then fail('INSERT column and value counts differ') end
      for i,item in ipairs(items) do compatible(dest[i],item.expr or item) end
    end
    if st.query then
      if st.query.into then fail('INSERT does not accept SELECT INTO') end
      local q,_,fields=api.query(st.query,ctx)
      check(fields)
      plan.query=q.plan
    else
      for i,row in ipairs(st.rows) do
        local values=expressions(row,false).columns
        check(values)
        plan.rows[i]=values
      end
    end
  else fail('Unsupported table operation') end
  return step,target,columns
end
return M
