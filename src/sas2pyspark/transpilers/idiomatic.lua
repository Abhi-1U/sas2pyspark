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

--- Bind immutable SSA versions to Python Column expressions. All references
--- resolve against the same input, even when SAS overwrites a source column.
local ir=require('sas2pyspark.ir.idiomatic')
local py=require('sas2pyspark.transpilers.python')
local expr=require('sas2pyspark.transpilers.dataframe_expressions')
local symbols=require('sas2pyspark.semantic.symbols')
local M={}
local lit=py.literal

local function column(name,macros)
  if macros and macros.names and macros.names.columns[name:lower()] then
    return 'F.col('..py.identifier(macros,'columns',name)..')'
  end
  if not name:match('^[%a_][%w_]*$') then name='`'..name:gsub('`','``')..'`' end
  return 'F.col('..lit(name)..')'
end

local function table_name(ctx,name)
  local parts={}
  for part in name:gmatch('[^.]+') do parts[#parts+1]=ctx.dialect.quote_identifier(part) end
  return table.concat(parts,'.')
end

-- Only a proven left match on numeric keys can use the direct join template.
-- The marker distinguishes a matched NULL key from an absent lookup row.
local function merge(node,ctx,lines,refs,live)
  local plan=node.plan
  if not plan.left_only or plan.left_marker or #node.inputs~=2 then return end
  local keys,fields={},{}
  for i,scan in ipairs(node.inputs) do
    if scan.kind~='Scan' then return end
    local side=i==1 and 'master' or 'lookup'
    local projection={}
    for _,c in ipairs(scan.columns) do
      local name=c.source_name or c.name
      if name:lower()=='__matched' then return end
      projection[#projection+1]=column(name)
      fields[c.version_id]=side..'['..lit(name)..']'
    end
    lines[#lines+1]=side..' = '..py.call(py.input(ctx,scan.dataset,table_name(ctx,scan.dataset))..'.select',projection)
  end
  local tests={}
  for i,key in ipairs(plan.keys) do
    if key.type.kind~='numeric' then return end
    keys[i]=fields[key.right]
    tests[i]=fields[key.left]..'.eqNullSafe('..keys[i]..')'
  end
  if plan.check_right_unique then
    lines[#lines+1]='SAS.assert_unique(lookup, ['..table.concat(keys,', ')..'], '..lit(plan.check_right_unique)..')'
  end
  lines[#lines+1]='lookup = lookup.withColumn("__matched", F.lit(1.0))'
  lines[#lines+1]='rows = '..py.call('master.join',{'lookup',table.concat(tests,' & '),'"left"'})
  for _,f in ipairs(plan.fields) do
    local value=fields[f.left or f.right]
    if not f.left and f.target.type.kind=='character' then
      value='F.when(lookup["__matched"].isNull(), '..lit(string.rep(' ',f.target.type.length))..').otherwise('..value..')'
    end
    refs[f.target.version_id]=value
  end
  for i,flag in pairs(plan.markers or {}) do
    if live[flag.version_id] then
      if i==2 then ctx.predicates[flag.version_id]='lookup["__matched"].isNotNull()' end
      refs[flag.version_id]=i==1 and 'F.lit(1.0)' or 'F.coalesce(lookup["__matched"], F.lit(0.0))'
    end
  end
  return true
end

-- withColumns evaluates all replacements against the same original row.
-- Retain explicit projections for subsets, reordered fields and renames.
local function native_projection(frame,source,columns,outputs,refs,macros,typed)
  local inputs,fields,updates={},{},{}
  local preserve=source.full_width and #outputs>=#source.columns
  for i,c in ipairs(source.columns) do
    local name=c.source_name or c.name
    inputs[c.version_id]=name
    if not outputs[i] or outputs[i].name~=name then preserve=false end
  end
  for i,c in ipairs(columns) do
    local output=outputs[i]
    local name=py.identifier(macros,'columns',output.name)
    local original=inputs[c.version_id]
    local value=refs[c.version_id]
    if original==output.name then
      fields[i]=value
    else
      if not original and not typed[c.version_id] then
        value=value..'.cast('..lit(output.spark_type:lower())..')'
      end
      fields[i]=value..'.alias('..name..')'
      updates[#updates+1]={name,value}
    end
  end
  if not preserve then return py.call(frame..'.select',fields) end
  if #updates==0 then return frame end
  if #updates==1 then return py.call(frame..'.withColumn',updates[1]) end
  local entries={}
  for i,pair in ipairs(updates) do entries[i]=table.concat(pair,': ') end
  return frame..'.withColumns({\n    '..table.concat(entries,',\n    ')..',\n})'
end

function M.emit(graph,context,tables)
  local plan=ir.plan(graph,tables)
  if not plan then return end
  local ctx=setmetatable({nonnull={},predicates={}},{__index=context})
  local lines,refs,seen,names,typed={},{},{},{},{}
  local source=plan.source
  local rows='rows'
  if source.kind=='Scan' then
    local metadata=ctx.options.observation_order
    local facts=type(metadata)=='table' and (metadata[symbols.dataset_key(source.dataset)]
      or metadata[source.dataset:lower()] or metadata) or {}
    local known={}
    if type(facts.nonnull)=='table' then
      for _,name in ipairs(facts.nonnull) do known[name:lower()]=true end
    end
    if facts.key and facts.stable and facts.unique and facts.source=='metadata' then
      known[facts.key:lower()]=true
    end
    local input=py.input(ctx,source.dataset,table_name(ctx,source.dataset))
    if ctx.options.spark_lazy_work then rows=input else lines[1]='rows = '..input end
    for _,c in ipairs(source.columns) do
      local name=c.source_name or c.name
      refs[c.version_id]=column(name,ctx.macro_parameters)
      ctx.nonnull[c.version_id]=known[name:lower()] or (c.attributes and c.attributes.nonnull)
    end
  elseif source.kind=='OneRow' then
    lines[1]='rows = spark.range(1)'
  elseif source.kind~='MatchMerge' or not merge(source,ctx,lines,refs,plan.live) then return end
  local function resolve(node) return refs[node.version_id] end
  local function bind(step)
    local flag=step.name=='IF condition' and step.expr.kind=='conditional'
    local value=(flag and expr.predicate or expr.emit)(step.expr,ctx,resolve)
    if not value then return end
    -- SAS.input builds an already typed Spark Column. Keep a single
    -- conversion inline, and share named expressions in dependent steps.
    if step.expr.function_id=='INPUT' then
      typed[step.id]=true
      if #plan.steps==1 and #graph.roots==1 then refs[step.id]=value;return true end
    end
    local ref=seen[value]
    if not ref and (step.expr.kind=='variable' or step.expr.kind=='missing') then ref=value end
    if not ref then
      local stem='col_'..step.name:lower():gsub('[^%w_]','_')
      local i=1
      ref=stem
      while names[ref] do i=i+1;ref=stem..'_'..i end
      names[ref]=true
      lines[#lines+1]=ref..' = '..value
      seen[value]=ref
    end
    if flag then
      ctx.predicates[step.id]=ref
      refs[step.id]='F.when('..ref..', 1.0).otherwise(0.0)'
    else
      refs[step.id]=ref
    end
    return true
  end
  for _,step in ipairs(plan.steps) do
    if step.filter then
      local test=expr.predicate(step.filter,ctx,resolve)
      if not test then return end
      if ctx.options.spark_lazy_work then
        rows=py.call(rows..'.filter',{test})
      else
        lines[#lines+1]='rows = '..py.call('rows.filter',{test})
      end
    elseif step.used and not bind(step) then return end
  end
  local shared=#graph.roots>1
  local native=ctx.options.spark_native_inputs and not shared and source.kind=='Scan'
  local projections,guards,outputs,aliases,reserved={},{},{},{},{}
  for i in ipairs(graph.roots) do reserved['emit_'..i]=true end
  for i,root in ipairs(graph.roots) do
    local fields={}
    for j,c in ipairs(root.input.columns) do
      local value=resolve(c)
      if not value then return end
      local output=tables[i].columns[j]
      local key=c.version_id
      if shared then
        if not aliases[key] then
          local alias=c.source_name or c.name
          while reserved[alias:lower()] do alias=alias..'_' end
          reserved[alias:lower()]=true
          outputs[#outputs+1]=value..'.alias('..lit(alias)..')'
          aliases[key]=column(alias)
        end
        value=aliases[key]
      end
      if not native then fields[j]=value..'.cast('..lit(output.spark_type:lower())..').alias('..py.identifier(ctx.macro_parameters,'columns',output.name)..')' end
    end
    if root.guard then
      local test=expr.predicate(root.guard,ctx,resolve)
      if not test then return end
      if shared then
        local alias='emit_'..i
        outputs[#outputs+1]=test..'.alias('..lit(alias)..')'
        test=column(alias)
      end
      guards[i]=test
    end
    projections[i]=fields
  end
  if shared then
    lines[#lines+1]='shared = '..py.call(rows..'.select',outputs)..(ctx.options.spark_lazy_work and '' or '.persist()')
    if not ctx.options.spark_lazy_work then lines[#lines+1]='try:' end
  end
  local function add(line)
    lines[#lines+1]=shared and not ctx.options.spark_lazy_work and ('    '..line:gsub('\n','\n    ')) or line
  end
  for i,root in ipairs(graph.roots) do
    local name=root.target.name
    local frame=shared and 'shared' or rows
    if guards[i] then frame=py.call(frame..'.filter',{guards[i]}) end
    local result='df_'..name:lower():gsub('[^%w_]','_')
    local projection=native and native_projection(frame,source,root.input.columns,tables[i].columns,refs,ctx.macro_parameters,typed)
      or py.call(frame..'.select',projections[i])
    if ctx.options.spark_lazy_work then
      add(py.write(ctx,projection,name,table_name(ctx,name)))
    else
      add(result..' = '..projection)
      add(py.write(ctx,result,name,table_name(ctx,name)))
    end
  end
  if shared and not ctx.options.spark_lazy_work then lines[#lines+1]='finally:\n    shared.unpersist()' end
  return lines
end
return M
