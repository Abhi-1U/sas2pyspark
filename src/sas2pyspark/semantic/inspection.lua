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

-- Resolve metadata and paired comparison variables before generating SQL.
local symbols=require('sas2pyspark.semantic.symbols')
local M={}

local function field(name,width)
  return {name=name,type=width and {kind='character',length=width} or {kind='numeric'}}
end

local function contents(p,opts,source)
  p.descriptor=source
  p.varnum=opts.VARNUM~=nil
  p.short=opts.SHORT~=nil and p.report
  local ref=opts.DATA.dataset
  p.library=(#ref.parts==2 and symbols.identifier(ref.parts[1].raw).value or 'WORK'):upper()
  p.member=symbols.identifier(ref.name.raw).value:upper()
  if p.short then return {field('NAME',32)} end
  return {field('LIBNAME',8),field('MEMNAME',32),field('MEMTYPE',8),field('NAME',32),
    field('TYPE'),field('LENGTH'),field('VARNUM'),field('LABEL',256),
    field('FORMAT',32),field('FORMATL'),field('FORMATD'),field('INFORMAT',32),
    field('INFORML'),field('INFORMD'),field('NOBS'),field('NVAR')}
end

local function compare(p,opts,body,base,other,ast,ctx,api)
  local function fail(node,message) api.reject(node,'SEM-COMPARE',message) end
  local method=opts.METHOD and (opts.METHOD.value or ''):upper() or
    (opts.CRITERION and 'RELATIVE' or 'EXACT')
  if method~='EXACT' and method~='ABSOLUTE' and method~='RELATIVE' and method~='PERCENT' then
    fail(opts.METHOD,'Expected METHOD=EXACT, ABSOLUTE, PERCENT or RELATIVE')
  end
  p.method=method
  if opts.CRITERION and not opts.METHOD then
    ctx.report({code='SAS-COMPARE-RELATIVE',severity='warning',span=opts.CRITERION.span,
      message='Implicit METHOD uses relative tolerance with zero offset. Specify METHOD=ABSOLUTE for an absolute threshold near zero.'})
  end
  p.criterion=tonumber(opts.CRITERION and opts.CRITERION.value or '0.00001')
  if not p.criterion or p.criterion<0 or p.criterion>=math.huge then
    fail(opts.CRITERION,'Expected a finite nonnegative CRITERION=')
  end
  p.base=opts.OUTBASE~=nil or opts.OUTALL~=nil or p.report
  p.comp=opts.OUTCOMP~=nil or opts.OUTALL~=nil or p.report
  p.dif=opts.OUTDIF~=nil or opts.OUTALL~=nil or p.report or not (p.base or p.comp)
  p.percent=opts.OUTPERCENT~=nil or opts.OUTALL~=nil
  if p.percent and not (opts.OUTBASE or opts.OUTCOMP or opts.OUTALL or opts.OUTDIF) then p.dif=false end
  p.unequal=opts.OUTNOEQUAL~=nil or p.report
  local a,b,used={},{},{}
  for _,c in ipairs(base) do a[c.name:lower()]=c end
  for _,c in ipairs(other) do b[c.name:lower()]=c end
  local function names(st)
    local result={}
    if st then
      if not st.explicit_names or #st.items==0 then fail(st,'Expected explicit names') end
      for i,item in ipairs(st.items) do result[i]=symbols.identifier(item.identifier.raw).key end
    end
    return result
  end
  local columns={}
  local function pair(left,right,st)
    local x,y=a[left],b[right]
    if not x or not y then fail(st,'Missing comparison field '..(not x and left or right)) end
    if x.type.kind~=y.type.kind then fail(st,'Different variable types for '..left..' and '..right) end
    if used[left] or left=='_obs_' or left=='_type_' then fail(st,'Repeated or reserved name '..left) end
    used[left]=true
    local width=x.type.kind=='character' and math.max(x.type.length,y.type.length) or nil
    local output=field(x.name,width)
    output.attributes={}
    for k,v in pairs(x.attributes or {}) do output.attributes[k]=v end
    if width then output.attributes.length=width end
    columns[#columns+1]=output
    return {left=x,right=y,width=width,name=x.name}
  end
  p.keys,p.values={},{}
  if body.BY then
    if body.BY.notsorted or #body.BY.variables==0 then fail(body.BY,'Use ordinary PROC COMPARE BY columns') end
    for _,item in ipairs(body.BY.variables) do
      local key=item.name.key
      local col=pair(key,key,body.BY)
      col.descending=item.descending
      p.keys[#p.keys+1]=col
    end
  end
  p.by_count=#p.keys
  for _,key in ipairs(names(body.ID)) do p.keys[#p.keys+1]=pair(key,key,body.ID) end
  -- A bare sequence is meaningful only when both datasets have a declared order.
  if not body.ID then
    local function sequence(name,scope)
      local meta=api.order(name,ast,ctx)
      local seq=meta.sequence
      if not seq and type(meta.key)=='string' and meta.unique and meta.stable then seq={{name=meta.key}} end
      if not seq or #seq==0 then
        fail(ast,'Positional comparison requires ID or --observation-order for '..name)
      end
      local order={}
      for _,term in ipairs(seq) do
        local col=scope[term.name:lower()]
        if not col then fail(ast,'Missing observation sequence in '..name) end
        order[#order+1]={column=col,descending=term.descending}
      end
      return order
    end
    p.left_order,p.right_order=sequence(p.source,a),sequence(p.compare,b)
  end
  columns[#columns+1]=field('_TYPE_',8)
  columns[#columns+1]=field('_OBS_')
  local vars,with=names(body.VAR),names(body.WITH)
  if body.WITH and #vars~=#with then fail(body.WITH,'VAR and WITH require equally long lists') end
  if not body.VAR then
    local unmatched={}
    for _,col in ipairs(base) do
      local key=col.name:lower()
      if not b[key] then unmatched[#unmatched+1]=col.name
      elseif not used[key] then vars[#vars+1]=key end
    end
    for _,col in ipairs(other) do if not a[col.name:lower()] then unmatched[#unmatched+1]=col.name end end
    if #unmatched>0 then
      ctx.report({code='SAS-COMPARE-SCHEMA',severity='warning',span=ast.span,
        message='Comparing shared variables only. Unmatched names: '..table.concat(unmatched,', ')})
    end
  end
  for i,key in ipairs(vars) do p.values[i]=pair(key,with[i] or key,body.VAR or ast) end
  return columns
end

function M.build(ast,ctx,api)
  local opts,body={},{}
  local proc=ast.procedure
  local function fail(node,msg) api.reject(node,'SEM-'..proc,msg) end
  for _,o in ipairs(ast.options) do
    local key=o.name.key
    if key=='COMP' then key='COMPARE' end
    if o.kind~='ProcOption' or opts[key] then fail(o,'Unsupported or repeated option '..key) end
    opts[key]=o
  end
  for _,st in ipairs(ast.statements) do
    local key=st.name and st.name.key
    if st.kind~='ProcStatement' or not key or body[key] then fail(st,'Unsupported or repeated statement') end
    body[key]=st
  end
  local function input(key)
    local o=opts[key]
    if not o or not o.dataset then fail(o or ast,'Expected '..key..'= dataset') end
    local ref=o.dataset
    local name=api.dataset(ref,ctx,true)
    local options=api.options(ref,ctx,false)
    if options.where then fail(ref,'Apply WHERE in a preceding DATA step') end
    return name,api.project(api.columns(name,ref,ctx),options,ref,ctx)
  end
  local p={kind=proc:lower(),procedure_name=proc,report=not opts.OUT}
  if p.report and opts.NOPRINT then fail(ast,'NOPRINT requires an OUT= destination') end
  local cols
  if proc=='CONTENTS' then
    local name,source=input('DATA')
    p.source=name
    cols=contents(p,opts,source)
  else
    local name,base=input('BASE')
    local name2,other
    if opts.COMPARE then name2,other=input('COMPARE')
    elseif body.WITH then name2,other=name,base
    else fail(ast,'Expected COMPARE= or VAR and WITH for a comparison within BASE=') end
    p.source,p.compare=name,name2
    cols=compare(p,opts,body,base,other,ast,ctx,api)
  end
  if opts.OUT then
    local ref=opts.OUT.dataset
    if not ref then fail(opts.OUT,'Expected OUT= dataset') end
    p.target=api.dataset(ref,ctx,true)
    local key=symbols.dataset_key(p.target)
    if key==symbols.dataset_key(p.source) or p.compare and key==symbols.dataset_key(p.compare) then
      fail(ref,'Procedure output cannot overwrite an input')
    end
    cols=api.project(cols,api.options(ref,ctx,true),ref,ctx)
    p.projection=cols
  end
  return {kind='proc',proc_kind='procedure',span=ast.span,plan=p,output_target=p.target},p.target,cols
end
return M
