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

--- Recover a list-driven Python function only after checking every expanded
--- statement against the same typed query and target substitution.
local py=require('sas2pyspark.transpilers.python')
local query=require('sas2pyspark.transpilers.dataframe_query')
local M={}

function M.candidate(graph,group,plan,ctx,schema)
  local target=graph.origin.span.list_target
  if not target or not plan.where then return end
  local parts=plan.where.right.macro_parts
  if not parts or #parts~=3 or parts[1]~='' or parts[3]~='' or
      parts[2].name~=target.variable or group.parameter~='sas_'..target.variable then return end
  local item=parts[2].text
  if not item:match('^[%w_]+$') or target.prefix..item..target.suffix~=group.target then return end
  local copy={}
  for k,v in pairs(plan) do copy[k]=v end
  copy.where=nil
  local parameters={}
  local context=setmetatable({parameter_names=parameters},{__index=ctx})
  local lines,frame=query.emit(copy,context,schema,{list_filter=true})
  if lines then
    return {target=target,scan=target.scan,item=item,parameters=parameters,
      input=table.concat(plan.from.name.parts,'.'),lines=lines,frame=frame}
  end
end

function M.parameter(bundle,scan,values)
  local state=bundle.macro_parameters
  state.lists=state.lists or {}
  local key='sas_'..scan.list
  if state.lists[key] then return key end
  local literals={}
  for i,value in ipairs(values) do literals[i]=py.literal(value) end
  state.lists[key]=true
  state.ordered[#state.ordered+1]={name=key,items='('..table.concat(literals,', ')..',)'}
  return key
end

function M.helper(bundle,base,definition)
  bundle.macro_helpers=bundle.macro_helpers or {}
  local name='macro_'..base
  local i=1
  while bundle.macro_helpers[name] and bundle.macro_helpers[name]~='def '..name..definition do
    i=i+1
    name='macro_'..base..'_'..i
  end
  bundle.macro_helpers[name]='def '..name..definition
  return name
end

function M.emit(steps,first,bundle,profile)
  local group=steps[first].group
  local macro=group and group.list
  if not macro or macro.scan.position~=1 then return end
  local state=bundle.macro_parameters
  if state.fields['sas_'..macro.scan.list] then return end
  local values,seen={},{}
  local last=first+macro.scan.count-1
  for j=first,last do
    local g=steps[j] and steps[j].group
    local m=g and g.list
    if not m or m.scan.loop~=macro.scan.loop or m.scan.position~=j-first+1 or
        m.target.prefix~=macro.target.prefix or m.target.suffix~=macro.target.suffix or
        g.before~=group.before or g.after~=group.after or g.key~=group.key or
        seen[m.item:lower()] then return end
    values[#values+1]=m.item
    seen[m.item:lower()]=true
  end
  -- The target reference and the exact WHERE literal are the only uses
  -- of each local. Neither needs an independent command-line parameter.
  for j=first,last do
    local key=steps[j].group.parameter
    state.fields[key],state.parameters[key]=nil,nil
  end
  local list=M.parameter(bundle,macro.scan,values)
  local keys={}
  for name in pairs(macro.parameters) do keys[#keys+1]=name end
  table.sort(keys)
  local args={'spark',list}
  args[3]=profile=='minio-delta' and 'write_table=lambda frame, name: sas.write(frame, name, mode="replace")'
    or 'write_table=lambda frame, name: write_output(frame, name, layouts)'
  local signature={'spark','items','*','write_table'}
  for _,key in ipairs(keys) do
    signature[#signature+1]=key
    args[#args+1]=key..'=sql_parameters['..py.literal(key)..']'
  end
  local target=macro.target
  local body={
    '"""Aggregate once and write one table per SAS list item, including empty groups."""',
    'items = SAS.macro_items(items)',
    'if not items:\n    return',
    'targets = '..py.call('SAS.macro_tables',{'items',py.literal(target.prefix),py.literal(target.suffix),
      'exclude='..py.literal(macro.input)}),
  }
  for _,line in ipairs(macro.lines) do body[#body+1]=line end
  body[#body+1]='summary = '..macro.frame..'.persist()'
  body[#body+1]='try:'
  body[#body+1]='    for item, target in zip(items, targets):'
  body[#body+1]='        matches = SAS.text_eq(F.col('..py.literal('`'..group.key:gsub('`','``')..'`')..'), F.lit(item))'
  body[#body+1]='        write_table(summary.filter(matches), target)'
  body[#body+1]='finally:'
  body[#body+1]='    summary.unpersist()'
  local definition='('..table.concat(signature,', ')..'):\n    '..table.concat(body,'\n'):gsub('\n','\n    ')..'\n\n\n'
  local name=M.helper(bundle,macro.scan.macro,definition)
  local label=steps[first].label:match('^.-:') or '# SAS'
  return {label..' %'..macro.scan.macro,py.call(name,args)},last
end
-- A macro-built SET list is reusable only when every input is a plain
-- scan and alignment is the same identity projection on all iterations.
function M.stack(graph,bundle,tables,ctx)
  local info=graph.origin.span.list_inputs
  if not info or #graph.roots~=1 or #tables~=1 then return end
  local root=graph.roots[1]
  local project=root.input
  if root.guard or project.phase~='final_output' then return end
  local union=project.input
  local inputs=union.kind=='UnionAll' and union.inputs or {union}
  if #inputs~=#info.items or #project.columns~=#tables[1].columns then return end
  for i,input in ipairs(inputs) do
    local scan=input
    if union.kind=='UnionAll' then
      if input.phase~='set_alignment' or #input.columns~=#project.columns then return end
      scan=input.input
    end
    if scan.kind~='Scan' or scan.slice or scan.count_name or scan.dataset~=info.prefix..info.items[i] or #scan.columns~=#project.columns then return end
    for j,c in ipairs(scan.columns) do
      local field=project.columns[j]
      if (c.source_name or c.name)~=field.name or tables[1].columns[j].name~=field.name then return end
      if union.kind=='UnionAll' then
        local e=input.columns[j].expression
        if e.kind~='variable' or e.version_id~=c.version_id or union.schema[j].version_id~=field.version_id then return end
      elseif field.version_id~=c.version_id then return end
    end
  end
  if bundle.macro_parameters.fields['sas_'..info.scan.list] then return end
  local list=M.parameter(bundle,info.scan,info.items)
  local ntz=ctx.options.spark_timestamp_mode=='ntz'
  local aligned=ctx.options.spark_native_inputs and
    require('sas2pyspark.transpilers.idiomatic').align_columns(
      '[spark.table(source) for source in sources]',tables[1].columns,{native_temporal=ntz,ntz=ntz})
  local body
  if aligned then
    body='return '..aligned
  else
    local fields={}
    for i,c in ipairs(tables[1].columns) do
      local ref=py.literal(ctx.dialect.quote_identifier(c.name))
      local unit=ntz and c.sas.temporal and c.sas.temporal.kind
      local dtype=unit=='datetime' and 'timestamp_ntz' or unit=='date' and 'date' or c.spark_type:lower()
      fields[i]='F.col('..ref..').cast('..py.literal(dtype)..').alias('..py.literal(c.name)..')'
    end
    local frame='spark.table(source)'
    if ntz then
      local calendars=require('sas2pyspark.transpilers.temporal_frames')
      frame=calendars.adapt(frame,calendars.fields(tables[1]),false,true)
    end
    local select=py.call(frame..'.select',fields)
    body='result = None\nfor source in sources:\n    rows = '..select:gsub('\n','\n    ')..
      '\n    result = rows if result is None else result.unionByName(rows)\nreturn result'
  end
  local definition=[=[(spark, items, *, target):
    """Stack matching input tables in SAS list order."""
    items = SAS.macro_items(items)
    if not items:
        raise ValueError("SET requires at least one source table")
    sources = SAS.macro_tables(items, ]=]..py.literal(info.prefix)..[=[, "", exclude=target)
    ]=]..body:gsub('\n','\n    ')..'\n\n\n'
  local name=M.helper(bundle,info.scan.macro,definition)
  local lines={'stacked = '..py.call(name,{'spark',list,'target='..py.literal(root.target.name)})}
  lines[2]=py.output_call(ctx.options.spark_profile,'stacked',root.target.name)
  return lines
end
return M
