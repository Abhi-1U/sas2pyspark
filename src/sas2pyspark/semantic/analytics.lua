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

-- Shared dataset resolution for analytical procedures executed by PySpark.
local symbols=require('sas2pyspark.semantic.symbols')
local M={}

local function dataset_ref(tokens,index,st)
  local function identifier(i)
    local t=tokens[i]
    if t and t.type=='word' then return symbols.identifier(t.raw) end
  end
  local parts={identifier(index)}
  if not parts[1] then return end
  index=index+1
  if tokens[index] and tokens[index].raw=='.' then
    parts[2]=identifier(index+1)
    if not parts[2] then return end
    index=index+2
  end
  return {parts=parts,span=st.span},index
end

function M.destinations(ast,mark)
  local function scan(tokens,keys,st)
    for i,t in ipairs(tokens) do
      if keys[t.key] and tokens[i+1] and tokens[i+1].raw=='=' then
        local ref=dataset_ref(tokens,i+2,st)
        if ref then mark(ref) end
      end
    end
  end
  scan(ast.header_tokens,{OUTEST=true,OUTP=true,OUTSURV=true},ast)
  for _,st in ipairs(ast.statements) do
    local key=st.tokens[1].key
    if key=='OUTPUT' or key=='FORECAST' then scan(st.tokens,{OUT=true},st) end
  end
end

function M.build(ast,ctx,core)
  local code='SEM-'..ast.procedure
  local function fail(st,msg) core.reject(st,code,msg) end
  local options,warnings={},{}
  for _,o in ipairs(ast.options) do
    local key=o.name.key
    if options[key] then fail(o,'Repeated '..key..'= option') end
    options[key]=o.dataset
  end
  if not options.DATA then fail(ast,'PROC '..ast.procedure..' requires DATA=') end
  local function fields(ref)
    local name=core.dataset(ref,ctx,true)
    local projection=core.options(ref,ctx,false)
    if projection.where then fail(ref,'Apply WHERE in an upstream DATA step') end
    local cols=core.project(core.columns(name,ref,ctx),projection,ref,ctx)
    return name,cols
  end
  local source,columns=fields(options.DATA)
  local target=options.OUT and core.dataset(options.OUT,ctx,true)
  local api={source=source,columns=columns,target=target,reject=core.reject}
  if options.SCORE then api.score,api.score_columns=fields(options.SCORE) end
  local scope={}
  for _,c in ipairs(columns) do scope[c.name:lower()]=c end
  function api.column(token,st)
    local key=token and symbols.identifier(token.raw).key
    if not scope[key] then fail(st or ast,'Unknown input column '..tostring(token and token.raw or '(missing)')) end
    return scope[key]
  end
  function api.order() return core.order(source,ast,ctx) end
  function api.dataset(tokens,index,st)
    local ref,after=dataset_ref(tokens,index,st)
    if not ref then fail(st,'Expected an ordinary dataset name') end
    return core.dataset(ref,ctx),after
  end
  function api.warn(node,id,message)
    warnings[id]=warnings[id] or {}
    table.insert(warnings[id],message)
    ctx.report({span=node.span,code=id,message=message,severity='warning'})
  end
  local spec=require('sas2pyspark.semantic.'..ast.analytical).build(ast,ctx,api)
  if target and target~=spec.target then fail(ast,'Unsupported or conflicting OUT=') end
  target=spec.target
  local output=spec.columns
  if target then
    local key=symbols.dataset_key(target)
    if key==symbols.dataset_key(source) or api.score and key==symbols.dataset_key(api.score) then
      fail(ast,'Write procedure results to a separate output dataset')
    end
    if not output or #output==0 then fail(ast,'Missing output descriptor') end
    local cols,seen={},{}
    for i,c in ipairs(output) do
      if seen[c.name:lower()] then fail(ast,'Duplicate output column '..c.name) end
      seen[c.name:lower()]=true
      cols[i]={name=c.name,type=c.type,attributes=c.attributes}
    end
    output=core.project(cols,options.OUT and core.options(options.OUT,ctx,true) or {},options.OUT or ast,ctx)
  end
  local plan={kind='analytics',procedure_name=ast.procedure,module=spec.module or ast.analytical,fn=spec.fn,
    source=source,inputs=columns,score=api.score,score_columns=api.score_columns,
    args=spec.args or {},target=target,report=not target,projection=target and output}
  return {kind='proc',proc_kind='procedure',plan=plan,output_target=target,
    warnings=warnings,span=ast.span},target,output
end
return M
