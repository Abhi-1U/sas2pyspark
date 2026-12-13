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

-- Dependency analysis for a constrained SAS DATA-step AST.
-- `kind` tags; assignment {target,expression}; expressions are typed AST nodes.
-- Variable model resolves stable symbol ids, and optionally is_input/is_retained.
local D={}
local lookup=setmetatable({}, {__mode='k'})
local last_model
local function kind(n) return type(n)=='table' and (n.kind or n.type or n.tag) or '' end
local function low(x) return tostring(x):lower() end
local function name(n)
  if type(n)=='string' then return n end
  if type(n)~='table' then return nil end
  return name(n.key or n.raw or n.name or n.value)
end
local function copy(t) local r={} for k,v in pairs(t or {}) do r[k]=v end return r end
local function listcopy(t) local r={} for i,v in ipairs(t or {}) do r[i]=v end return r end
local function sorted(t)
  local r={} for k in pairs(t) do r[#r+1]=k end
  table.sort(r,function(a,b) return tostring(a)<tostring(b) end);return r
end
local function call(model,method,arg)
  if model and type(model[method])=='function' then return model[method](model,arg) end
end
local function diagnostic(m,code,message,node)
  m.diagnostics[#m.diagnostics+1]={code=code,severity='error',message=message,
    span=node and node.span,notes={},hints={}}
end
local function identity(m,n)
  local spelling=name(n)
  if not spelling then diagnostic(m,'SEM-DEP-001','Missing variable identifier',n);return end
  local resolved=call(m.variable_model,'resolve',n)
  if not resolved then resolved=call(m.variable_model,'resolve',spelling) end
  if not resolved then resolved=(m.variable_model and m.variable_model.by_name or {})[low(spelling)] end
  resolved=resolved or low(spelling)
  local id=type(resolved)=='table' and (resolved.id or resolved.symbol_id or resolved.key) or resolved
  if not id then diagnostic(m,'SEM-DEP-002','Unstable variable identity: '..spelling,n);return end
  id=tostring(id)
  if not m.identities[id] then m.identities[id]={id=id,name=spelling,symbol=resolved} end
  return id
end
local function version(m,id,origin,node,source_index)
  m.counter=m.counter+1
  local v={id='v'..m.counter,variable_id=id,variable=m.identities[id],
    origin=origin,source_index=source_index or m.sequence,span=node and node.span,
    node=node,dependencies={}}
  m.versions[#m.versions+1]=v;m.version_by_id[v.id]=v;m.graph[v.id]={}
  return v
end
local function initial(m,id,node)
  if m.initial[id] then return m.initial[id] end
  local symbol=m.identities[id]
  local inp=call(m.variable_model,'is_input',symbol.symbol)
  if inp==nil then inp=call(m.variable_model,'is_input',symbol.name) end
  if inp==nil and type(symbol.symbol)=='table' then
    inp=symbol.symbol.input or symbol.symbol.origin=='input' or symbol.symbol.source=='input'
  end
  local retained=m.retained[id] or call(m.variable_model,'is_retained',symbol.symbol)
  local origin=inp and 'input' or retained and 'retained_initial' or 'missing_reset'
  local v=version(m,id,origin,node,0);m.initial[id]=v;return v
end
local function visible(m,id,node) return m.current[id] or initial(m,id,node) end
local function edge(m,from,to,category,node)
  local e={from=from.id,to=to.id,kind=category,span=node and node.span}
  to.dependencies[#to.dependencies+1]=e
  if category=='cross_row' then m.cross_row[#m.cross_row+1]=e
  else m.graph[to.id][#m.graph[to.id]+1]=e end
end
local function ordered(m,node,reason)
  m.ordering_required=true
  m.order_reasons[#m.order_reasons+1]={node=node,span=node.span,
    construct=kind(node),reason=reason}
end
local refs={variable=true,var=true,identifier=true,name_ref=true,reference=true}
local expressions={literal=true,number=true,string=true,missing=true,boolean=true,
  binary=true,binary_op=true,unary=true,unary_op=true,call=true,function_call=true,
  comparison=true,logical=true,paren=true,array_ref=true,subscript=true,
  case=true,conditional=true,list=true,between=true,in_expr=true}
local function use(m,expr,deps,context)
  if not expr then return end
  if type(expr)~='table' then
    diagnostic(m,'SEM-DEP-003','Expected typed expression node',nil);return
  end
  local k=low(kind(expr))
  if refs[k] then
    local id=identity(m,expr.identifier or expr.name or expr.variable or expr)
    if id then
      local v=visible(m,id,expr)
      local u={node=expr,variable_id=id,version=v,version_id=v.id,
        context=context,source_index=m.sequence,span=expr.span}
      m.uses[#m.uses+1]=u;m.use_by_node[expr]=v;lookup[expr]=v;deps[v.id]=v
    end
    return
  end
  if not expressions[k] then
    diagnostic(m,'SEM-DEP-004','Unknown expression kind: '..k,expr);return
  end
  if k=='call' or k=='function_call' then
    local fn=low(name(expr.function_name or expr.name or expr.callee) or '')
    if fn:match('^lag%d*$') or fn:match('^dif%d*$') then
      ordered(m,expr,'LAG/DIF queue requires observation order')
      m.cross_row[#m.cross_row+1]={kind='state_effect',construct=fn,node=expr,span=expr.span}
      if context=='conditional' then diagnostic(m,'SEM-DEP-020',
        'Conditional LAG/DIF requires explicit queue-state IR',expr) end
    end
  end
  for _,field in ipairs({'left','right','operand','expression','expr','condition',
      'test','index','base','start','finish','step'}) do
    if type(expr[field])=='table' then use(m,expr[field],deps,context) end
  end
  for _,field in ipairs({'args','arguments','items','values','indices','elements'}) do
    for _,child in ipairs(expr[field] or {}) do use(m,child,deps,context) end
  end
end
local function event(m,k,node)
  m.sequence=m.sequence+1
  local e={kind=k,node=node,source_index=m.sequence}
  m.events[#m.events+1]=e;return e
end
local function stage(m,e,deps,force)
  local s=m.active;local maximum=0
  for _,v in pairs(deps or {}) do maximum=math.max(maximum,v.stage or 0) end
  if force or m.barrier or not s or maximum>=s.index then
    s={index=#m.stages+1,definitions={},events={}}
    m.stages[#m.stages+1]=s;m.active=s
  end
  e.stage=s.index;s.events[#s.events+1]=e;m.barrier=false;return s
end
local function fence(m,e) stage(m,e,{},true);m.barrier=true end
local function define(m,node,id,deps,origin,e,prior,stateful)
  local v=version(m,id,origin,node,e.source_index)
  m.defs[#m.defs+1]={version=v,node=node,source_index=e.source_index}
  m.definition_by_node[node]=v;lookup[node]=v
  local s=stage(m,e,deps,false);s.definitions[#s.definitions+1]=v;v.stage=s.index
  for _,dep in pairs(deps) do edge(m,dep,v,'row_local',node) end
  -- Cross-observation linkage begins at the iteration boundary, not at the
  -- previous statement's same-row version. Only emit an edge if that value
  -- is actually consumed (sum statements always consume accumulator state).
  if stateful and (origin=='sum_statement' or deps[prior.id]) then
    edge(m,initial(m,id,node),v,'cross_row',node)
  end
  m.current[id]=v;e.version=v;return v
end
local process
local function statements(n) return n.statements or n.body or {} end
local function branch(m,items,before)
  m.current=copy(before)
  for _,s in ipairs(items or {}) do process(m,s,'conditional') end
  return copy(m.current)
end
process=function(m,n,context)
  local k=low(kind(n))
  if k=='assignment' or k=='assign' or k=='sum_statement' then
    m.executed=true
    local id=identity(m,n.target or n.variable or n.lhs)
    local e=event(m,k,n);if not id then return end
    local previous=visible(m,id,n)
    local deps={};local sum=k=='sum_statement' or n.sum_statement==true
    if sum then
      m.retained[id]=true
      deps[previous.id]=previous
      ordered(m,n,'Sum-statement accumulation across observations')
    end
    use(m,n.expression or n.expr or n.rhs or n.value,deps,context)
    local stateful=sum or m.retained[id] or
      call(m.variable_model,'is_retained',m.identities[id].symbol)
    if stateful and not sum then ordered(m,n,'Retained assignment carries state') end
    return define(m,n,id,deps,sum and 'sum_statement' or 'assignment',e,previous,stateful)
  elseif k=='retain' then
    local e=event(m,k,n)
    for _,entry in ipairs(n.variables or n.names or {}) do
      local id=identity(m,entry);if id then m.retained[id]=true end
    end
    ordered(m,n,'RETAIN persists across observations');fence(m,e)
  elseif k=='where' then
    local e=event(m,k,n);local deps={}
    use(m,n.condition or n.expression or n.expr,deps,'input_filter')
    if m.executed then diagnostic(m,'SEM-DEP-010',
      'WHERE is not valid after DATA-step executable statements',n) end
    for _,v in pairs(deps) do
      if v.origin~='input' then diagnostic(m,'SEM-DEP-011',
        'WHERE requires an input dataset variable, not a computed PDV value',n) end
    end
    e.dependencies=deps;e.placement='input';m.input_filters[#m.input_filters+1]=e
  elseif k=='subsetting_if' or k=='output' or k=='delete' then
    m.executed=true
    local e=event(m,k,n);local deps={}
    use(m,n.condition or n.expression or n.expr,deps,context)
    e.dependencies=deps;e.placement='after_computation';fence(m,e)
  elseif k=='if' then
    m.executed=true
    local e=event(m,k,n);local deps={}
    use(m,n.condition or n.test,deps,context);e.dependencies=deps
    fence(m,e)
    local before=copy(m.current)
    local te=branch(m,n.then_body or n.then_statements or n.then_branch,before)
    local ee=branch(m,n.else_body or n.else_statements or n.else_branch,before)
    m.current=copy(before)
    local changed={}
    for id,v in pairs(te) do if v~=before[id] then changed[id]=true end end
    for id,v in pairs(ee) do if v~=before[id] then changed[id]=true end end
    for _,id in ipairs(sorted(changed)) do
      local tv=te[id] or visible(m,id,n);local ev=ee[id] or visible(m,id,n)
      if tv==ev then m.current[id]=tv else
        local phi=event(m,'phi',n);local all=copy(deps)
        all[tv.id]=tv;all[ev.id]=ev
        local v=define(m,n,id,all,'phi',phi,nil,false)
        v.incoming={then_version=tv.id,else_version=ev.id,
          condition=n.condition or n.test};phi.guarded=true
      end
    end
    m.barrier=true
  elseif k=='set' or k=='merge' or k=='by' then
    local e=event(m,k,n)
    -- SET establishes the input stream; a WHERE following SET still runs
    -- before the DATA-step computation, not at its source-text position.
    if k~='set' then m.executed=true end
    if k=='merge' or k=='by' then
      ordered(m,n,'BY/merge traversal requires verified source order')
      m.cross_row[#m.cross_row+1]={kind='state_effect',construct=k,node=n,span=n.span}
      if k=='merge' then diagnostic(m,'SEM-DEP-030',
        'MERGE semantics require specialized validated state IR',n) end
    end
    fence(m,e)
  elseif k=='block' or k=='do' then
    for _,s in ipairs(statements(n)) do process(m,s,context) end
  else
    diagnostic(m,'SEM-DEP-005','Unsupported DATA-step statement kind: '..k,n)
  end
end
local function validate(m)
  local marking={}
  local function dfs(id)
    if marking[id]==1 then return true end
    if marking[id]==2 then return false end
    marking[id]=1
    for _,e in ipairs(m.graph[id] or {}) do
      if dfs(e.from) then return true end
    end
    marking[id]=2;return false
  end
  for _,v in ipairs(m.versions) do
    if dfs(v.id) then
      diagnostic(m,'SEM-DEP-040','Cycle in row-local dependencies',v.node);break
    end
  end
end
function D.analyze(ast,variable_model,type_info,opts)
  local m={versions={},defs={},uses={},graph={},stages={},cross_row={},
    ordering_required=false,order_reasons={},input_filters={},events={},
    diagnostics={},version_by_id={},identities={},initial={},current={},retained={},
    counter=0,sequence=0,barrier=false,executed=false,
    variable_model=variable_model or {},type_info=type_info,options=opts or {},
    use_by_node=setmetatable({},{__mode='k'}),
    definition_by_node=setmetatable({},{__mode='k'})}
  function m:version_for(n) return self.use_by_node[n] or self.definition_by_node[n] end
  function m:dependencies_of(v) return D.dependencies_of(v,self) end
  function m:topological_stages() return D.topological_stages(self) end
  local root=low(kind(ast))
  if root~='data_step' and root~='data' and root~='block' then
    diagnostic(m,'SEM-DEP-006','Expected DATA-step AST',ast)
  else
    for _,s in ipairs(statements(ast)) do process(m,s,nil) end
  end
  if m.ordering_required and not (m.options.observation_order or
      m.options.order_key_provided) then
    diagnostic(m,'SEM-DEP-050',
      'Stateful operation requires verified observation order; do not invent an order key',
      m.order_reasons[1] and m.order_reasons[1].node)
  end
  validate(m);last_model=m
  return m,m.diagnostics
end
function D.version_for(node,model)
  return model and model:version_for(node) or lookup[node]
end
function D.dependencies_of(v,model)
  model=model or last_model
  if type(v)=='string' then v=model and model.version_by_id[v] end
  return v and listcopy(v.dependencies) or nil
end
function D.topological_stages(model)
  model=model or last_model
  return model and listcopy(model.stages) or {}
end
return D
