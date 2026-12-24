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

--- SQL emitter for analyzed/lowered PROC SQL plans.
-- No parser strings or dialect-specific SQL are accepted as IR.
--
-- This file is deliberately independent of concrete dialect modules. A caller
-- supplies ctx.dialect explicitly; test-only adapters exercise the contract.
-- See PROC_SQL_CONTRACT.md for the normalized plan, proof flags, and adapters.
---@module sas2pyspark.transpilers.proc_sql
local E = require('sas2pyspark.transpilers.expressions')
local macro_parameters = require('sas2pyspark.transpilers.macro_parameters')
local Q = {}

local blocked_kinds = {
  connect=true, pass_through=true, passthrough=true, macro=true,
  raw=true, sas_sql=true, raw_sql=true, ['macro_ref']=true,
  Connect=true, PassThrough=true, Macro=true,
}
local blocked_fields = {
  dataset_options=true, data_set_options=true, unlowered_options=true,
  pass_through=true, passthrough=true, connect=true, macro_dependent=true,
  macro_required=true, unsupported=true, raw_sql=true, sas_source=true,
}
local join_types = {inner='INNER',left='LEFT',right='RIGHT',full='FULL',cross='CROSS',left_semi='LEFT SEMI',left_anti='LEFT ANTI'}
local aggregate_names = {SUM=true,COUNT=true,AVG=true,MIN=true,MAX=true}

local function span(n)
  return type(n)=='table' and (n.span or (n.origin and n.origin.span)) or nil
end
local function diagnostic(code, message, node, hints)
  return {code=code,severity='error',support_level=3,message=message,
    span=span(node),notes={},hints=hints or {}}
end
local function add(s, code, message, node, hints)
  s.diagnostics[#s.diagnostics+1]=diagnostic(code,message,node,hints)
  return nil
end
local function append(s, ds)
  for _,d in ipairs(ds or {}) do s.diagnostics[#s.diagnostics+1]=d end
end
local function has_errors(ds)
  for _,d in ipairs(ds) do if d.severity=='error' then return true end end
  return false
end
local function name_of(id)
  if type(id)=='string' then return id end
  if type(id)=='table' then return id.name or id.raw or id.key end
end
local function key_of(id)
  local n=name_of(id)
  return type(n)=='string' and n:lower() or nil
end
local function shallow(t)
  local out={}
  for k,v in pairs(t or {}) do out[k]=v end
  return out
end
local function child_ctx(s, bindings)
  local result=shallow(s.ctx)
  result.columns=bindings
  result.column_bindings=bindings
  return result
end

-- Dot-call method signatures match expressions.lua. Never auto-switch to
-- colon calls: accidentally passing a dialect object as an identifier can
-- otherwise hide a broken adapter.
local function adapter(s, method, node, ...)
  local fn=s.dialect and s.dialect[method]
  if type(fn)~='function' then
    return add(s,'DIA-001','Dialect lacks required '..method..' adapter',node)
  end
  local ok, value=pcall(fn,...)
  if not ok or type(value)~='string' or value=='' then
    return add(s,'DIA-002','Dialect '..method..' failed or returned empty SQL',node)
  end
  return value
end
local function ident(id,s)
  local sql,ds=E.emit_identifier(id,s.ctx)
  append(s,ds)
  return sql
end
local function path(id,s)
  if type(id)=='table' and id.parts then
    if #id.parts==0 then return add(s,'SQL-002','Empty multipart name',id) end
    local out={}
    for _,p in ipairs(id.parts) do
      local part=ident(p,s); if not part then return nil end
      out[#out+1]=part
    end
    return table.concat(out,'.')
  end
  -- A single name literal containing a dot is ONE quoted identifier.
  return ident(id,s)
end
local function scalar(node,s,ctx,predicate)
  if type(node)~='table' then
    return add(s,'SQL-003','Expected typed SQL-neutral expression node',node)
  end
  if s.ctx.macro_parameters then
    node=macro_parameters.expression(node,s.ctx)
  end
  local sql, ds
  local ok, a, b=pcall(predicate and E.emit_predicate or E.emit,node,ctx or s.ctx)
  if not ok then return add(s,'SQL-004','Shared expression emitter failed: '..tostring(a),node) end
  sql,ds=a,b
  append(s,ds)
  if type(sql)~='string' or sql=='' then
    if not has_errors(ds or {}) then add(s,'SQL-005','Shared expression emitter returned no SQL',node) end
    return nil
  end
  return sql
end
local function unsafe(node,s)
  local seen={}
  local function walk(n)
    if type(n)~='table' or seen[n] then return true end
    seen[n]=true
    if n.support_level==3 or blocked_kinds[n.kind] then
      return add(s,'SQL-011','Unsupported PROC SQL construct: '..tostring(n.kind),n)
    end
    for field in pairs(blocked_fields) do
      -- An empty table is still unlowered syntax; false flags are not.
      if n[field]~=nil and n[field]~=false then
        return add(s,'SQL-011','Unlowered/unsafe PROC SQL field: '..field,n)
      end
    end
    for k,v in pairs(n) do
      if k~='origin' and k~='span' and k~='schema' and k~='context' then
        if type(v)=='table' and not walk(v) then return nil end
      end
    end
    return true
  end
  return walk(node)
end
local function projection(c,s,ctx)
  if type(c)~='table' or c.expr==nil then
    return add(s,'SQL-021','Projection must contain an expr IR node',c)
  end
  local sql=scalar(c.expr,s,ctx); if not sql then return nil end
  local alias=c.alias
  if (ctx.distinct or c.set_key) and s.dialect.render_partition_key and c.expr.type then
    sql=s.dialect.render_partition_key(sql,c.expr.type)
    alias=alias or c.expr.output_name
  elseif ctx.group_keys then
    alias=alias or c.expr.output_name
  end
  if alias then
    local a=ident(alias,s); if not a then return nil end
    sql=sql..' AS '..a
  end
  return sql
end
local function projections(items,s,ctx)
  if type(items)~='table' or #items==0 then
    return add(s,'SQL-021','SELECT requires explicit projections',items)
  end
  local out={}
  for _,p in ipairs(items) do
    local sql=projection(p,s,ctx); if not sql then return nil end
    out[#out+1]=sql
  end
  return table.concat(out,', ')
end
local emit_query -- forward
local function table_ref(t,s)
  if type(t)~='table' then return add(s,'SQL-012','Expected lowered table reference',t) end
  -- Dataset option keywords on a table reference are not portable query clauses.
  -- Lowering must have applied KEEP/DROP/RENAME/WHERE/OBS/FIRSTOBS already.
  for _,option in ipairs({'keep','drop','rename','where','obs','firstobs','in','idxname','idxwhere'}) do
    if t[option]~=nil then
      return add(s,'SQL-011','Unlowered table dataset option: '..option,t)
    end
  end
  local result
  if t.query then
    if not t.alias then return add(s,'SQL-012','Derived tables need an explicit alias',t) end
    local query=emit_query(t.query,s); if not query then return nil end
    result='('..query..')'
  elseif t.name then
    result=path(t.name,s); if not result then return nil end
  else return add(s,'SQL-013','Table reference requires name or query',t) end
  if t.alias then
    local a=ident(t.alias,s); if not a then return nil end
    result=result..' AS '..a
  end
  return result
end
local function from_and_where(q,s,ctx)
  local out={}
  if q.from then
    local ref=table_ref(q.from,s); if not ref then return nil end
    out[#out+1]='FROM '..ref
  end
  if q.joins and #q.joins>0 and not q.from then
    return add(s,'SQL-022','JOIN without a FROM source',q)
  end
  for _,j in ipairs(q.joins or {}) do
    local jt=join_types[type(j.type)=='string' and j.type:lower() or '']
    if not jt then return add(s,'SQL-022','Unsupported JOIN type',j) end
    local src=table_ref(j.source,s); if not src then return nil end
    local frag=jt..' JOIN '..src
    if jt=='CROSS' then
      if j.on then return add(s,'SQL-023','CROSS JOIN must not have ON',j) end
    else
      if not j.on then return add(s,'SQL-023','JOIN requires an ON predicate',j) end
      local on=scalar(j.on,s,ctx,true); if not on then return nil end
      frag=frag..' ON '..on
    end
    out[#out+1]=frag
  end
  if q.where then
    local pred=scalar(q.where,s,ctx,true); if not pred then return nil end
    out[#out+1]='WHERE '..pred
  end
  return out
end
local function add_order(parts,order,s,ctx)
  if order==nil or #order==0 then return true end
  local items={}
  for _,o in ipairs(order) do
    if type(o)~='table' or not o.expr then
      return add(s,'SQL-025','ORDER BY entry needs typed expr',o)
    end
    local sql=scalar(o.expr,s,ctx); if not sql then return nil end
    local dir=(o.direction or 'asc'):lower()
    if dir~='asc' and dir~='desc' then
      return add(s,'SQL-025','ORDER BY requires ASC or DESC',o)
    end
    if o.nulls~=nil then
      -- SQL Server and other targets differ; let a dialect decide.
      sql=adapter(s,'render_null_order',o,sql,dir,o.nulls,o)
      if not sql then return nil end
    else sql=sql..' '..dir:upper() end
    items[#items+1]=sql
  end
  parts[#parts+1]='ORDER BY '..table.concat(items,', ')
  return true
end
local function limit(sql,q,s)
  if q.limit==nil then return sql end
  if type(q.limit)~='number' or q.limit<0 or q.limit%1~=0 then
    return add(s,'SQL-020','LIMIT requires a validated nonnegative integer',q)
  end
  return adapter(s,'render_limit',q,sql,q.limit,q)
end
-- In a trusted Spark SELECT the wildcard columns already have the storage
-- schema. Project computed fields here so an outer SELECT need not list them all.
local function native_projections(q,s,ctx,target)
  local fields,skip={},0
  for i,p in ipairs(q.columns) do
    if i>skip then
      local node=p.expr
      local sql
      if p.wildcard_width then
        local qualifier=p.qualified_star and node.identifier.qualifier
        sql=qualifier and s.dialect.quote_identifier(qualifier)..'.*' or '*'
        skip=i+p.wildcard_width-1
      elseif target and (node.kind~='identifier' or not node.column_id) then
        local value=scalar(node,s,ctx); if not value then return end
        sql=s.dialect.project_output_field(target,i,p.alias or node.output_name,value)
      else
        sql=projection(p,s,ctx)
      end
      if not sql then return end
      fields[#fields+1]=sql
    end
  end
  return table.concat(fields,', ')
end
local function regular(q,s,options)
  options=options or {}
  local source=options.ctx or s.ctx
  local ctx=shallow(source)
  ctx.distinct=q.distinct
  local keys={}
  for i,g in ipairs(q.group_by or {}) do
    local raw=scalar(g,s,source); if not raw then return nil end
    keys[i]=s.dialect.render_partition_key and g.type and s.dialect.render_partition_key(raw,g.type) or raw
    if keys[i]~=raw then
      ctx.ungrouped=source
      ctx.group_keys=ctx.group_keys or {}
      ctx.group_keys[raw]=keys[i]
    end
  end
  local cols
  if options.native then
    cols=native_projections(q,s,ctx,options.target)
  else
    cols=projections(q.columns,s,ctx)
  end
  if not cols then return nil end
  local parts={'SELECT '..(q.distinct and 'DISTINCT ' or '')..cols}
  local fw=from_and_where(q,s,source); if not fw then return nil end
  for _,v in ipairs(fw) do parts[#parts+1]=v end
  if #keys>0 then
    parts[#parts+1]='GROUP BY '..table.concat(keys,', ')
  end
  if q.having then
    local expr=scalar(q.having,s,ctx,true); if not expr then return nil end
    parts[#parts+1]='HAVING '..expr
  end
  if not add_order(parts,q.order_by,s,ctx) then return nil end
  return limit(table.concat(parts,'\n'),q,s)
end

local function search_kind(root, wanted)
  local out, seen={},{}
  local function walk(n)
    if type(n)~='table' or seen[n] then return end
    seen[n]=true
    if wanted[n.kind] then out[#out+1]=n end
    for k,v in pairs(n) do
      if k~='origin' and k~='span' and k~='semantics' and k~='type' then walk(v) end
    end
  end
  walk(root)
  return out
end
local function references(expr, kind_set)
  return search_kind(expr,kind_set)
end
local function replace_refs(expr, kind_set, resolver)
  if type(expr)~='table' then return expr end
  if kind_set[expr.kind] then return resolver(expr) end
  local out={}
  for k,v in pairs(expr) do
    if k=='origin' or k=='span' or k=='semantics' or k=='type' then
      out[k]=v
    elseif type(v)=='table' then
      if #v>0 then
        local array={}
        for i,x in ipairs(v) do array[i]=replace_refs(x,kind_set,resolver) end
        out[k]=array
      else out[k]=replace_refs(v,kind_set,resolver) end
    else out[k]=v end
  end
  return out
end
local function verify_source_columns(q,s)
  if type(q.source_columns)~='table' or #q.source_columns==0 then
    return add(s,'SQL-033','Staging requires explicit source_columns from lowering',q)
  end
  local fields, versions, taken={}, {}, {}
  for _,p in ipairs(q.source_columns) do
    local a=key_of(p.alias)
    if not a or taken[a] then
      return add(s,'SQL-034','Every staged source column needs a unique explicit alias',p)
    end
    if type(p.expr)~='table' or p.expr.kind~='Column' or type(p.expr.version_id)~='string' then
      return add(s,'SQL-034','Source column needs a resolved Column version',p)
    end
    if versions[p.expr.version_id] then
      return add(s,'SQL-034','Duplicate version in source_columns',p)
    end
    fields[#fields+1]=p.alias
    taken[a]=true
    versions[p.expr.version_id]=p.alias
  end
  return fields,versions,taken
end
local function bindings_for(s,versions,derived,qualifier)
  local bindings={}
  for version,a in pairs(versions) do bindings[version]={identifier=a,qualifier=qualifier} end
  for key,a in pairs(derived) do bindings['__sas_internal_ref:'..key]={identifier=a,qualifier=qualifier} end
  return child_ctx(s,bindings)
end
local function normalize_refs(expr,s,kind_set,lookups)
  local missing
  local result=replace_refs(expr,kind_set,function(ref)
    local k=key_of(ref.alias or ref.name)
    local alias=k and lookups[k]
    if not alias then missing=ref; return ref end
    return {kind='Column',version_id='__sas_internal_ref:'..k,
      origin=ref.origin,span=ref.span}
  end)
  if missing then
    add(s,'SQL-031','Alias reference has no resolved staged producer',missing)
    return nil
  end
  return result
end
local function ensure_versions(expr, versions,s)
  for _,c in ipairs(search_kind(expr,{Column=true})) do
    if not versions[c.version_id] then
      return add(s,'SQL-035','Stage cannot resolve Column version '..tostring(c.version_id),c)
    end
  end
  return true
end
local function stage_carry(fields,s,stage_alias)
  local items={}
  for _,a in ipairs(fields) do
    local q=ident(a,s); if not q then return nil end
    local alias=ident(stage_alias,s); if not alias then return nil end
    items[#items+1]=alias..'.'..q..' AS '..q
  end
  return items
end
local function stage_select(q,s)
  local kind={calculated=true,CalculatedRef=true}
  local refs=references({q.columns,q.order_by},kind)
  if #refs==0 then return regular(q,s) end
  if (q.group_by and #q.group_by>0) or q.having or q.remerge then
    return add(s,'SQL-030','CALCULATED with GROUP BY/HAVING/remerge must be lowered earlier',q)
  end
  if not q.from then return add(s,'SQL-030','CALCULATED staging requires FROM',q) end
  if #references({q.where,q.joins},kind)>0 then
    return add(s,'SQL-030','CALCULATED in WHERE/JOIN needs prior semantic lowering',q)
  end
  local fields,versions,taken=verify_source_columns(q,s)
  if not fields then return nil end
  local producers={}
  for _,p in ipairs(q.columns) do
    if p.alias then
      local key=key_of(p.alias)
      if producers[key] then return add(s,'SQL-032','Duplicate SELECT alias',p) end
      producers[key]=p
    end
  end
  local visited, active, order={}, {}, {}
  local function visit(ref)
    local key=key_of(ref.alias or ref.name)
    local producer=key and producers[key]
    if not producer then return add(s,'SQL-031','Unknown CALCULATED alias',ref) end
    if active[key] then return add(s,'SQL-032','CALCULATED alias dependency cycle',ref) end
    if visited[key] then return true end
    if taken[key] then return add(s,'SQL-032','CALCULATED alias collides with staged source name',ref) end
    active[key]=true
    for _,dep in ipairs(references(producer.expr,kind)) do
      if not visit(dep) then return nil end
    end
    active[key]=nil;visited[key]=true
    order[#order+1]={key=key,alias=producer.alias,expr=producer.expr}
    return true
  end
  for _,r in ipairs(refs) do if not visit(r) then return nil end end
  -- Base scan happens exactly once. Stages evaluate dependent aliases in
  -- topological order, never assuming same-SELECT alias visibility.
  local base={columns=q.source_columns,from=q.from,joins=q.joins,where=q.where}
  local current=regular(base,s); if not current then return nil end
  local derived={}
  local current_fields={}
  for i,a in ipairs(fields) do current_fields[i]=a end
  for idx,task in ipairs(order) do
    local inner_alias='__sas_calc_stage_'..idx
    local c=bindings_for(s,versions,derived,inner_alias)
    local expr=normalize_refs(task.expr,s,kind,derived); if not expr then return nil end
    local known=shallow(versions)
    for k in pairs(derived) do known['__sas_internal_ref:'..k]=true end
    if not ensure_versions(expr,known,s) then return nil end
    local value=scalar(expr,s,c); if not value then return nil end
    local keep=stage_carry(current_fields,s,inner_alias); if not keep then return nil end
    local outname=ident(task.alias,s);if not outname then return nil end
    keep[#keep+1]=value..' AS '..outname
    local qualifier=ident(inner_alias,s);if not qualifier then return nil end
    current='SELECT '..table.concat(keep,', ')..'\nFROM ('..current..') AS '..qualifier
    current_fields[#current_fields+1]=task.alias
    derived[task.key]=task.alias
  end
  local outer_alias='__sas_calc_final'
  local ctx=bindings_for(s,versions,derived,outer_alias)
  ctx.distinct=q.distinct
  local cols={}
  local known=shallow(versions)
  for k in pairs(derived) do known['__sas_internal_ref:'..k]=true end
  for _,p in ipairs(q.columns) do
    local expr=normalize_refs(p.expr,s,kind,derived);if not expr then return nil end
    if not ensure_versions(expr,known,s) then return nil end
    local pr=projection({expr=expr,alias=p.alias},s,ctx);if not pr then return nil end
    cols[#cols+1]=pr
  end
  local parts={'SELECT '..(q.distinct and 'DISTINCT ' or '')..table.concat(cols,', ')}
  local alias=ident(outer_alias,s);if not alias then return nil end
  parts[#parts+1]='FROM ('..current..') AS '..alias
  local order_by={}
  for _,o in ipairs(q.order_by or {}) do
    local expr=normalize_refs(o.expr,s,kind,derived);if not expr then return nil end
    if not ensure_versions(expr,known,s) then return nil end
    local copy=shallow(o); copy.expr=expr;order_by[#order_by+1]=copy
  end
  if not add_order(parts,order_by,s,ctx) then return nil end
  return limit(table.concat(parts,'\n'),q,s)
end

local function remerge_select(q,s)
  local r=q.remerge
  if type(r)~='table' or r.validated~=true or r.strategy~='window' or
      r.window_lowered~=true or r.partition_matches_group~=true or
      r.row_cardinality_preserved~=true then
    return add(s,'SQL-040','Remerge needs validated window strategy and semantic proofs',q)
  end
  if q.having or q.distinct or (q.order_by and #q.order_by>0) then
    return add(s,'SQL-041','Remerge HAVING/DISTINCT/ORDER needs prior lowering',q)
  end
  if #references(q.columns,{calculated=true,CalculatedRef=true})>0 then
    return add(s,'SQL-041','Combined CALCULATED/remerge must be normalized upstream',q)
  end
  if not q.from then return add(s,'SQL-041','Remerge needs FROM',q) end
  if type(r.aggregates)~='table' or #r.aggregates==0 then
    return add(s,'SQL-042','Validated remerge must supply aggregate specifications',r)
  end
  local fields,versions,taken=verify_source_columns(q,s)
  if not fields then return nil end
  local first=projections(q.source_columns,s,s.ctx);if not first then return nil end
  local cols={first};local agg_aliases={}
  for _,a in ipairs(r.aggregates) do
    local key=key_of(a.alias)
    if not key or taken[key] then return add(s,'SQL-042','Remerge aggregate needs unique alias',a) end
    if a.distinct or a.filter or a.frame then
      return add(s,'SQL-043','Window DISTINCT/FILTER/frame requires prior normalization',a)
    end
    local fn=type(a.function_id)=='string' and a.function_id:upper()
    if not aggregate_names[fn] then
      return add(s,'SQL-043','Unsupported/unanalyzed window aggregate function',a)
    end
    if type(a.partition_by)~='table' or
        #(q.group_by or {})~=#a.partition_by then
      return add(s,'SQL-043','Aggregate partitions must match validated grouping width',a)
    end
    local args={}
    if a.star and fn=='COUNT' and #(a.args or {})==0 then
      -- COUNT(*) is an aggregate form, not a scalar expression.
    elseif not a.star and type(a.args)=='table' and #a.args==1 then
      local arg=scalar(a.args[1],s);if not arg then return nil end
      args[1]=arg
    else return add(s,'SQL-043','Aggregate requires one argument or COUNT(*)',a) end
    local partition={}
    for _,x in ipairs(a.partition_by) do
      local e=scalar(x,s); if not e then return nil end
      partition[#partition+1]=e
    end
    local sql=adapter(s,'render_window_aggregate',a,fn,args,partition,a)
    if not sql then return nil end
    local alias=ident(a.alias,s);if not alias then return nil end
    cols[#cols+1]=sql..' AS '..alias
    agg_aliases[key]=a.alias
    taken[key]=true
    fields[#fields+1]=a.alias
  end
  local fw=from_and_where(q,s,s.ctx);if not fw then return nil end
  local base='SELECT '..table.concat(cols,', ')..
    (#fw>0 and '\n'..table.concat(fw,'\n') or '')
  local alias='__sas_remerge_detail'
  local ctx=bindings_for(s,versions,agg_aliases,alias)
  ctx.distinct=q.distinct
  local known=shallow(versions)
  for k in pairs(agg_aliases) do known['__sas_internal_ref:'..k]=true end
  local out={}
  for _,p in ipairs(q.columns or {}) do
    local expr=normalize_refs(p.expr,s,{RemergeRef=true},agg_aliases)
    if not expr then return nil end
    if not ensure_versions(expr,known,s) then return nil end
    local proj=projection({expr=expr,alias=p.alias},s,ctx)
    if not proj then return nil end
    out[#out+1]=proj
  end
  if #out==0 then return add(s,'SQL-021','Remerge needs projections',q) end
  local qa=ident(alias,s);if not qa then return nil end
  return limit('SELECT '..table.concat(out,', ')..'\nFROM ('..base..') AS '..qa,q,s)
end

emit_query=function(q,s,target)
  if type(q)~='table' then return add(s,'SQL-010','Expected query expression IR',q) end
  if not unsafe(q,s) then return nil end
  if q.kind=='RelationalQuery' then
    if q.input~=nil then
      return add(s,'SQL-052','RelationalQuery.input DAG must be lowered into plan before SQL emission',q)
    end
    return emit_query(q.plan,s,target)
  elseif q.kind=='select' then
    if q.remerge then return remerge_select(q,s) end
    if #references({q.columns,q.order_by},{calculated=true,CalculatedRef=true})>0 then
      return stage_select(q,s)
    end
    if #references({q.where,q.joins,q.group_by,q.having},{calculated=true,CalculatedRef=true})>0 then
      return add(s,'SQL-030','Unlowered CALCULATED outside SELECT/ORDER BY',q)
    end
    if not q.distinct and not q.hidden_join_columns and s.ctx.options and s.ctx.options.spark_native_inputs and #(q.group_by or {})==0
        and (not target or s.dialect.create_projected_table_as) then
      for _,field in ipairs(q.columns) do
        if field.wildcard_width then
          return regular(q,s,{native=true,target=target}),true
        end
      end
    end
    return regular(q,s)
  elseif q.kind=='set_operation' then
    local op=({union='UNION',union_all='UNION ALL'})[q.op]
    if not op then return add(s,'SQL-050','Only UNION and UNION ALL are supported',q) end
    local left=emit_query(q.left,s);if not left then return nil end
    local right=emit_query(q.right,s);if not right then return nil end
    -- No SQL interpolation: both operands come from validated query IR.
    return limit('('..left..')\n'..op..'\n('..right..')',q,s)
  end
  return add(s,'SQL-051','Unsupported query expression kind: '..tostring(q.kind),q)
end
local function emit_statement(n,s)
  if type(n)~='table' then return add(s,'SQL-010','Expected statement IR',n) end
  if not unsafe(n,s) then return nil end
  if n.kind=='select' or n.kind=='set_operation' or n.kind=='RelationalQuery' then
    return emit_query(n,s)
  elseif n.kind=='Emit' then
    if type(n.input)~='table' or n.input.kind~='RelationalQuery' then
      return add(s,'SQL-060','Emit requires lowered RelationalQuery as input',n)
    end
    local name=n.target and n.target.name
    if not name then return add(s,'SQL-060','Emit target requires resolved name',n) end
    return emit_statement({kind='create_table',name=name,query=n.input,origin=n.origin},s)
  elseif n.kind=='create_table' then
    local target=path(n.name,s);if not target then return nil end
    local q,projected=emit_query(n.query,s,target);if not q then return nil end
    return adapter(s,projected and 'create_projected_table_as' or 'create_table_as',n,target,q,n)
  end
  return add(s,'SQL-060','Unsupported PROC SQL statement kind: '..tostring(n.kind),n)
end
local function resolve(s)
  local dialect=s.ctx and s.ctx.dialect
  if type(dialect)=='table' then return dialect end
  if type(dialect)=='string' and dialect:match('^[A-Za-z_][A-Za-z0-9_]*$') then
    local ok,d=pcall(require,'sas2pyspark.dialects.'..dialect)
    if ok and type(d)=='table' then return d end
  end
  return add(s,'DIA-001','A concrete dialect adapter must be supplied in ctx.dialect')
end
local function run(ctx,fn)
  local s={ctx=type(ctx)=='table' and ctx or {}, diagnostics={}}
  s.dialect=resolve(s)
  if not s.dialect then return nil,s.diagnostics end
  s.ctx=shallow(s.ctx)
  s.ctx.dialect=s.dialect
  local result=fn(s)
  if has_errors(s.diagnostics) then return nil,s.diagnostics end
  return result,s.diagnostics
end
function Q.emit_select(select_ir,ctx)
  return run(ctx,function(s)
    if type(select_ir)~='table' or select_ir.kind~='select' then
      return add(s,'SQL-061','Expected normalized SELECT IR',select_ir)
    end
    return emit_query(select_ir,s)
  end)
end
function Q.emit_query_expr(query_ir,ctx)
  return run(ctx,function(s) return emit_query(query_ir,s) end)
end

-- A predicate on the sole grouping key can be applied to the input and again
-- to the grouped rows. Require the key to be exposed without a transformation.
function Q.group_filter(root,ctx)
  local q=root.input and root.input.plan
  if root.kind~='Emit' or not q or q.kind~='select' or not q.from or not q.from.name or
      q.from.alias or #(q.joins or {})~=0 or #(q.group_by or {})~=1 or q.having or
      q.distinct or q.limit or #(q.order_by or {})~=0 then return end
  local key,where=q.group_by[1],q.where
  if key.kind~='identifier' or not key.column_id or key.type.kind~='character' or not where or
      where.kind~='binary' or where.operator~='=' or where.character_mode~='padded' or
      where.left.kind~='identifier' or where.left.column_id~=key.column_id or
      where.right.kind~='literal' or where.right.type.kind~='character' or not where.right.macro_parts then return end
  for _,expr in ipairs(search_kind(q.columns,{call=true,Call=true})) do
    if not (expr.semantics and expr.semantics.replay_safe) then return end
  end
  local name
  for _,field in ipairs(q.columns) do
    if field.expr.kind=='identifier' and field.expr.column_id==key.column_id then
      name=field.alias or field.expr.output_name
      break
    end
  end
  if not name then return end
  local predicate=run(ctx,function(s) return scalar(where,s,s.ctx,true) end)
  if not predicate then return end
  return {predicate=predicate, key=name, parameter=macro_parameters.expression(where.right,ctx).parameter,
    input=table.concat(q.from.name.parts,'.'):lower()}
end
function Q.emit(proc_sql_ir,ctx)
  return run(ctx,function(s)
    if type(proc_sql_ir)~='table' then
      return add(s,'SQL-010','PROC SQL bundle must be an IR table',proc_sql_ir)
    end
    local statements
    if proc_sql_ir.kind=='IRProgram' then
      if proc_sql_ir.validated~=true then
        return add(s,'IR-010','Unvalidated lowered program cannot be emitted',proc_sql_ir)
      end
      statements={}
      for _,g in ipairs(proc_sql_ir.subgraphs or {}) do
        for _,root in ipairs(g.roots or {}) do
          statements[#statements+1]=root
        end
      end
    else statements=proc_sql_ir.statements or {proc_sql_ir} end
    if type(statements)~='table' or #statements==0 then
      return add(s,'SQL-060','PROC SQL bundle contains no statements',proc_sql_ir)
    end
    local emitted={}
    -- Errors in one statement do not hide independent later statements.
    for _,stmt in ipairs(statements) do
      local sql=emit_statement(stmt,s)
      if sql then emitted[#emitted+1]=sql end
    end
    if has_errors(s.diagnostics) then return nil end
    local sql=table.concat(emitted,';\n')..';'
    return {kind='SqlBundle',statements=emitted,sql=sql,
      dialect=s.ctx.dialect,authoritative=true}
  end)
end
return Q
