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
local spark_output=require('sas2pyspark.dialects.spark_output')
local calendar=require('sas2pyspark.transpilers.native_temporal')
local calendars=require('sas2pyspark.transpilers.temporal_frames')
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

local function collection(items,dict)
  local left,right=dict and '{' or '[',dict and '}' or ']'
  local text=table.concat(items,', ')
  if #text<=80 and not text:find('\n',1,true) then return left..text..right end
  local lines,line={},''
  for _,item in ipairs(items) do
    if line~='' and #line+#item>76 then lines[#lines+1]=line;line='' end
    line=line..(line=='' and '' or ' ')..item..','
  end
  lines[#lines+1]=line
  return left..'\n    '..table.concat(lines,'\n'):gsub('\n','\n    ')..'\n'..right
end

-- Emit each column once, independent of the number of input tables.
function M.align_columns(frames,columns,options)
  options=options or {}
  local resize=options.resize
  local groups={character={},numeric={},longs={},dates={},datetimes={},binary={}}
  for _,field in ipairs(columns) do
    local sas=field.sas
    local temporal=sas.temporal and sas.temporal.kind
    local value=(options.identifier or lit)(field.name)
    local group=groups.numeric
    if field.spark_type=='BIGINT' then group=groups.longs
    elseif field.spark_type=='BINARY' then group=groups.binary
    elseif sas.type=='character' then
      group=groups.character
      value=value..': '..sas.length
    elseif temporal=='date' then group=groups.dates
    elseif temporal=='datetime' then group=groups.datetimes end
    group[#group+1]=value
  end
  local args={type(frames)=='table' and collection(frames) or frames}
  if options.positional then args[#args+1]='positional=True' end
  if options.native_temporal and (#groups.dates>0 or #groups.datetimes>0) then
    args[#args+1]='native_temporal=True'
    if options.ntz and #groups.datetimes>0 then args[#args+1]='timestamp_type="timestamp_ntz"' end
  end
  for _,key in ipairs{'character','numeric','longs','dates','datetimes','binary'} do
    if #groups[key]>0 then args[#args+1]=key..'='..collection(groups[key],key=='character') end
  end
  if resize and #resize>0 then args[#args+1]='resize='..collection(resize,true) end
  return py.call('SAS.align_column_schema',args)
end

local function stack(node,ctx,refs)
  if node.alignment or #node.inputs<2 then return end
  local frames,fields,resize={},{},{}
  for j,c in ipairs(node.schema) do
    local attr=c.attributes or {}
    fields[j]=spark_output.map_column({name=c.name,type=c.type.kind,length=c.type.length,
      semantic_kind=c.type.semantic_kind,format=attr.format,informat=attr.informat},ctx.options.spark_fidelity)
    refs[c.version_id]=column(c.name,ctx.macro_parameters)
  end
  for i,project in ipairs(node.inputs) do
    if project.kind~='Project' or project.phase~='set_alignment' or #project.columns~=#fields then return end
    local scan=project.input
    local filter=scan.kind=='Filter' and scan.condition
    if filter then scan=scan.input end
    if scan.kind~='Scan' then return end
    -- align_column_schema handles declared dates after an unfiltered SET scan.
    local frame=py.scan(ctx,scan,table_name(ctx,scan.dataset),{align_dates=not filter and not scan.slice})
    if not frame then return end
    local input,selected,widths={},{},{}
    local project_input=not scan.full_width
    for j,c in ipairs(scan.columns) do
      local name=c.source_name or c.name
      local value=column(name,ctx.macro_parameters)
      input[c.version_id]=value
      if name~=c.name then
        project_input=true
        value=value..'.alias('..lit(c.name)..')'
      end
      selected[j]=value
    end
    if filter then
      local test=expr.predicate(filter,ctx,function(c) return input[c.version_id] end)
      if not test then return end
      frame=py.call(frame..'.filter',{test})
    end
    if project_input then frame=py.call(frame..'.select',selected) end
    for j,c in ipairs(project.columns) do
      local e=c.expression
      if e.kind=='call' and e.function_id=='SAS_CHAR_PAD' and e.args[1].kind=='variable' then
        widths[#widths+1]=lit(fields[j].name)
      elseif e.kind~='variable' and e.kind~='missing' then return end
    end
    if #widths>0 then resize[#resize+1]=(i-1)..': '..collection(widths) end
    frames[i]=frame
  end
  return M.align_columns(frames,fields,{resize=resize,native_temporal=ctx.native_temporal,ntz=calendars.ntz(ctx)})
end

-- A match merge zips observations within each BY group. Keep each read
-- inside a non-null struct so an explicit missing value overwrites the PDV.
local function sequential_merge(node,ctx,lines,refs)
  local plan,spec=node.plan,node.plan.sequential
  local scans,targets,reads,frames,presence={},{},{},{},{}
  local function flatten(n)
    if n.kind=='MatchMerge' then
      flatten(n.inputs[1])
      flatten(n.inputs[2])
    else scans[#scans+1]=n end
  end
  flatten(node)
  for _,field in ipairs(plan.fields) do
    if not field.indicator then targets[field.target.name:lower()]=field.target end
  end
  local function add(line) lines[#lines+1]=line end
  local repeated=false
  -- Keep each source identifiable even when two input names normalize to
  -- the same Python spelling, or a source is merged with itself. Allocate
  -- read aliases across all inputs since the joined frame contains them all.
  local names,by_names={},{}
  for j,key in ipairs(spec.keys) do by_names[j]=py.private_name(names,'key_'..key) end
  for i,scan in ipairs(scans) do
    local source=spec.sources[i]
    local filter
    if scan.kind=='Filter' and scan.phase=='input_where' then
      filter,scan=scan.condition,scan.input
    end
    if scan.kind~='Scan' then return end
    local input=py.scan(ctx,scan,table_name(ctx,scan.dataset))
    if not input then return end
    local dataset=scan.dataset:lower():gsub('^work%.','')
    frames[i]=py.private_name(names,'input_'..dataset)
    local prefix=frames[i]:gsub('^input_','read_')..'_'
    local columns,values,fields={},{},{}
    for j,c in ipairs(scan.columns) do
      local key=c.name:lower()
      local value=column(c.source_name or c.name,ctx.macro_parameters)
      columns[c.version_id]=value
      values[key]=spark_output.is_text(c.type) and expr.text_key(value) or value
      local target=targets[key]
      if not target then return end
      if spark_output.is_text(c.type) and c.type.length~=target.type.length then
        value='SAS.char_pad('..value..', '..target.type.length..')'
      end
      local name=py.private_name(names,prefix..c.name)
      fields[j]='F.struct('..value..'.alias("value")).alias('..lit(name)..')'
      if j==1 then presence[i]=column(name)..'.isNotNull().cast("double")' end
      reads[key]=reads[key] or {}
      table.insert(reads[key],1,column(name))
    end
    if filter then
      local test=expr.filter(filter,ctx,function(c) return columns[c.version_id] end)
      if not test then return end
      input=py.call(input..'.filter',{test})
    end
    local keys={}
    for j,key in ipairs(spec.keys) do keys[j]=values[key]..'.alias('..lit(by_names[j])..')' end
    -- Spark treats a struct containing null keys as a comparable, non-null key.
    add('by_key = '..py.call('F.struct',keys))
    local pos='F.lit(1)'
    if #source.order>0 then
      repeated=true
      local order={}
      for j,term in ipairs(source.order) do
        local value=column(term.name,ctx.macro_parameters)
        if spark_output.is_text(term.type) then value=expr.text_key(value) end
        order[j]=value..(term.descending and '.desc_nulls_last()' or '.asc_nulls_first()')
      end
      add('sequence = '..py.call('Window.partitionBy(by_key).orderBy',order))
      pos='F.row_number().over(sequence)'
    elseif not source.unique then
      local message='Repeated MERGE BY keys in '..scan.dataset..' require --observation-order order.csv with a stable sequence. Recompile the SAS source using this compiler option.'
      pos='F.when(F.count("*").over(Window.partitionBy(by_key)) == 1, 1).otherwise(F.raise_error('..lit(message)..'))'
    end
    table.insert(fields,1,pos..'.alias("position")')
    table.insert(fields,1,'by_key.alias("by_key")')
    add(frames[i]..' = '..py.call(input..'.select',fields))
  end
  add('rows = '..frames[1])
  for i=2,#frames do
    add('rows = rows.join('..frames[i]..', ["by_key", "position"], "full")')
  end
  if repeated then
    add('by_group = Window.partitionBy("by_key")')
    add('history = by_group.orderBy("position").rowsBetween(Window.unboundedPreceding, Window.currentRow)')
  end
  local output={}
  for i,source in ipairs(spec.sources) do
    if source.marker then
      local value=presence[i]
      if repeated then value='F.max('..value..').over(by_group)' end
      local name=source.marker.name
      output[#output+1]=value..'.alias('..lit(name)..')'
      presence[i]=column(name)
      refs[source.marker.version_id]=presence[i]
    end
  end
  for _,field in ipairs(plan.fields) do
    if not field.indicator then
      local target=field.target
      local events=reads[target.name:lower()]
      local value=#events==1 and events[1] or py.call('F.coalesce',events)
      if field.read_segment then
        -- A new observation resets any earlier DATA step update, even
        -- when the value just read is missing.
        local segment=field.read_segment
        local last='F.last(F.when('..value..'.isNotNull(), F.col("position")), ignorenulls=True).over(history)'
        output[#output+1]=last..'.alias('..lit(segment.name)..')'
        refs[segment.version_id]=column(segment.name)
      end
      -- When no contributor read a new observation, retain its last write
      -- (including a write of missing) until the BY group changes.
      if repeated and #events<#scans then value='F.last('..value..', ignorenulls=True).over(history)' end
      value=value..'["value"]'
      if spark_output.is_text(target.type) and #events<#scans then
        value='F.coalesce('..value..', F.lit('..lit(string.rep(' ',target.type.length))..'))'
      end
      local name=target.name
      output[#output+1]=value..'.alias('..lit(name)..')'
      refs[target.version_id]=column(name)
    end
  end
  if spec.position then
    local name=spec.position.name
    while targets[name] do name=name..'_' end
    output[#output+1]='F.col("position").alias('..lit(name)..')'
    refs[spec.position.version_id]=column(name)
  end
  add('rows = '..py.call('rows.select',output))
  if plan.left_only then add('rows = rows.filter('..presence[1]..' == 1.0)')
  elseif plan.right_only then add('rows = rows.filter('..presence[1]..' == 0.0)') end
  return true
end

-- Each pair is many-to-one. Project intermediate pairs before joining the
-- next lookup so right-only keys and IN= values survive a full match.
function M.merge(node,ctx,lines,refs,live)
  local plan=node.plan
  if plan.sequential then return sequential_merge(node,ctx,lines,refs) end
  local fields,tests,keys={},{},{}
  local left=plan.left_only and not plan.left_marker
  local anti=plan.right_only
  local right_flag=plan.markers[2]
  local marker=not left or right_flag and (not live or live[right_flag.version_id])
  for _,f in ipairs(plan.fields) do
    if not f.left and f.target.type.kind=='character' and (not live or live[f.target.version_id]) then
      marker=true
    end
  end
  local function add(line) lines[#lines+1]=line end
  for i,scan in ipairs(node.inputs) do
    local side=i==1 and 'master' or 'lookup'
    local projection={}
    local filter
    if scan.kind=='Filter' and scan.phase=='input_where' then
      filter,scan=scan.condition,scan.input
    end
    if i==1 and scan.kind=='MatchMerge' then
      local prior={}
      if not M.merge(scan,ctx,lines,prior) then return end
      local function carry(c)
        local name='field_'..c.version_id
        projection[#projection+1]=prior[c.version_id]..'.alias('..lit(name)..')'
        fields[c.version_id]=side..'['..lit(name)..']'
      end
      for _,f in ipairs(scan.plan.fields) do carry(f.target) end
      for j=1,2 do if scan.plan.markers[j] then carry(scan.plan.markers[j]) end end
      add('master = '..py.call('rows.select',projection))
    elseif scan.kind=='Scan' then
      local columns={}
      for _,c in ipairs(scan.columns) do
        local name=c.source_name or c.name
        if name:lower()=='__matched' then return end
        columns[c.version_id]=column(name)
        projection[#projection+1]=columns[c.version_id]
        fields[c.version_id]=side..'['..lit(name)..']'
      end
      local input=py.scan(ctx,scan,table_name(ctx,scan.dataset))
      if not input then return end
      if filter then
        local test=expr.filter(filter,ctx,function(c) return columns[c.version_id] end)
        if not test then return end
        input=py.call(input..'.filter',{test})
      end
      if not (ctx.options.spark_native_inputs and scan.full_width) then
        input=py.call(input..'.select',projection)
      end
      add(side..' = '..input)
    else return end
  end
  for i,key in ipairs(plan.keys) do
    local function normalized(id)
      local value=fields[id]
      if key.type.kind=='character' then return 'F.rtrim(F.coalesce('..value..', F.lit("")))' end
      return value
    end
    keys[i]=normalized(key.right)
    tests[i]=normalized(key.left)..'.eqNullSafe('..keys[i]..')'
  end
  if plan.check_right_unique then
    add('SAS.assert_unique(lookup, ['..table.concat(keys,', ')..'], '..lit(plan.check_right_unique)..')')
  end
  if anti then
    add('rows = '..py.call('lookup.join',{'master',table.concat(tests,' & '),'"left_anti"'}))
    for _,f in ipairs(plan.fields) do
      local typ=f.target.type
      -- Unmatched right rows still expose the left schema. A DOUBLE null
      -- cannot participate in a subsequent date or timestamp expression.
      local unit=ctx.native_temporal and typ.semantic_kind
      local dtype=unit=='date' and 'date' or unit=='datetime' and calendars.timestamp_type(ctx) or 'double'
      refs[f.target.version_id]=fields[f.right] or (typ.kind=='character'
        and 'F.lit('..lit(string.rep(' ',typ.length))..')' or 'F.lit(None).cast('..lit(dtype)..')')
    end
    for i,flag in pairs(plan.markers) do
      refs[flag.version_id]=i==1 and 'F.lit(0.0)' or 'F.lit(1.0)'
    end
    return true
  end
  if not left then add('master = master.withColumn("__matched", F.lit(1.0))') end
  if marker then add('lookup = lookup.withColumn("__matched", F.lit(1.0))') end
  add('rows = '..py.call('master.join',{'lookup',table.concat(tests,' & '),left and '"left"' or '"full"'}))
  for _,f in ipairs(plan.fields) do
    local value=fields[f.left or f.right]
    if f.indicator then
      value='F.coalesce('..value..', F.lit(0.0))'
    elseif f.left and f.right then
      if not left then value='F.when(master["__matched"].isNull(), '..fields[f.right]..').otherwise('..value..')' end
    elseif f.target.type.kind=='character' and (not left or not f.left) then
      local side=f.left and 'master' or 'lookup'
      value='F.when('..side..'["__matched"].isNull(), '..lit(string.rep(' ',f.target.type.length))..').otherwise('..value..')'
    end
    refs[f.target.version_id]=value
  end
  for i,flag in pairs(plan.markers or {}) do
    local marker=(i==1 and 'master' or 'lookup')..'["__matched"]'
    local always=i==1 and left
    if live and live[flag.version_id] and not always then ctx.predicates[flag.version_id]=marker..'.isNotNull()' end
    refs[flag.version_id]=always and 'F.lit(1.0)' or 'F.coalesce('..marker..', F.lit(0.0))'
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

local function summary_aggregate(metric,ctx,resolve)
  local condition
  if metric.test then
    condition=expr.predicate(metric.test,ctx,resolve)
    if not condition then return end
  end
  if metric.kind=='count' then
    local count=condition and py.call('F.count_if',{condition}) or 'F.count("*")'
    return count..'.cast("double")'
  end
  local value=expr.emit(metric.value,ctx,resolve)
  if not value then return end
  if metric.value.type.semantic_kind=='reference_id' or metric.value.type.kind=='boolean' then
    value='('..value..').cast("double")'
  end
  if condition then value=py.call('F.when',{condition,value}) end
  if metric.kind=='sum' then
    if ctx.native_temporal then value=calendar.convert(value,calendar.kind(metric.value),nil) end
    -- As for the original one-total optimization, idiomatic SUM uses
    -- Spark's distributed accumulation and checks the final result. Exact
    -- prefix rounding and recovery after overflow require ordered mode.
    return 'SAS.finite(F.coalesce('..py.call('F.sum',{value},56)..', F.lit(0.0)))'
  end
  local result=py.call('F.'..metric.kind,{value})
  if ctx.native_temporal and calendar.kind(metric.value) then return result end
  return 'SAS.finite('..result..')'
end

local function group_summary(plan,context,name)
  local ctx=setmetatable({data_step=true,native_temporal=context.temporal_sources~=nil},{__index=context})
  local scan,macros=plan.source,ctx.macro_parameters
  local refs,outputs,fields={},{},{}
  for _,c in ipairs(scan.columns) do refs[c.version_id]=column(c.source_name or c.name,macros) end
  local function resolve(c) return refs[c.version_id] end
  for i,c in ipairs(plan.columns) do
    outputs[c.version_id]=c.name
    fields[i]=column(c.name,macros)
  end
  local keys,grouped,stats={},{},{}
  local project,distributed_sum=false,false
  for i,key in ipairs(plan.keys) do
    local value,alias=resolve(key),outputs[key.version_id]
    grouped[key.version_id]=true
    if key.type.kind=='character' then
      -- Compare padded keys as in the boundary window, but keep the raw
      -- spelling (including blanks or null) from the last input row.
      keys[i]='F.rpad(F.coalesce('..value..', F.lit("")), '..key.type.length..', " ")'
      project=true
    elseif alias then
      keys[i]=value==column(alias,macros) and value or value..'.alias('..py.identifier(macros,'columns',alias)..')'
      if not plan.columns[i] or plan.columns[i].version_id~=key.version_id then project=true end
    else
      -- Hidden keys must not shadow a renamed aggregate in the final SELECT.
      keys[i]='F.struct('..value..')'
      project=true
    end
  end

  -- Ignore order terms constant within the group. A nullable tie-breaker
  -- needs a struct: min_by/max_by otherwise skip a null ordering value.
  local function last_value(c)
    local order
    for _,term in ipairs(plan.order) do
      if not grouped[term.version_id] then
        if order or (term.type and term.type.kind~='numeric') then return end
        order=term
      end
    end
    if not order then order=plan.order[1] end
    local value,key=resolve(c),resolve(order)
    if not value or not key then return end
    if not order.loop_index then key='F.struct('..key..')' end
    return py.call(order.descending and 'F.min_by' or 'F.max_by',{value,key})
  end
  local function aggregate_ref(c)
    local output=outputs[c.version_id]
    if output and plan.metrics[c.version_id] then return column(output,macros) end
  end
  for i,c in ipairs(plan.columns) do
    if plan.derived[c.version_id] then
      local value=expr.emit(plan.derived[c.version_id],ctx,aggregate_ref)
      if not value then return end
      fields[i]=value..'.alias('..py.identifier(macros,'columns',c.name)..')'
      project=true
    elseif not grouped[c.version_id] or c.type.kind=='character' then
      local metric=plan.metrics[c.version_id]
      local value
      if not metric or metric.kind=='last' then value=last_value(metric and metric.value or c)
      else
        value=summary_aggregate(metric,ctx,resolve)
        if metric.kind=='sum' then distributed_sum=true end
      end
      if not value then return end
      stats[#stats+1]=value..'.alias('..py.identifier(macros,'columns',c.name)..')'
    end
  end
  if #stats==0 then return end
  local input=py.scan(ctx,scan,table_name(ctx,scan.dataset))
  if not input then return end
  local frame=py.call(py.call(input..'.groupBy',keys)..'.agg',stats)
  if project then frame=py.call(frame..'.select',fields) end
  local lines={}
  if distributed_sum then
    lines[1]='# WARNING SAS-SUM-001 Distributed SUM can change rounding and overflow recovery.'
    lines[2]='# Use --spark-arithmetic strict for ordered DATA-step sums.'
  end
  lines[#lines+1]=py.write(ctx,frame,name,table_name(ctx,name))
  return lines
end

-- For independent nested DO loops, each OUTPUT snapshots a prefix of
-- the same row expansion. Reuse the SQL planner's dependency checks.
local function loop_outputs(graph,context)
  if #graph.roots<2 or context.options.spark_loop_strategy=='fold' then return end
  local root=graph.roots[1]
  local rows=root.input.input
  if not rows or rows.kind~='LoopRows' then return end
  local loop=rows.input
  local node=loop.input
  local filter=node.kind=='Filter' and node.condition
  if filter then node=node.input end
  while node.kind=='Compute' do
    for _,a in ipairs(node.assignments) do if a.expression.kind~='missing' then return end end
    node=node.input
  end
  if node.kind~='Scan' then return end
  local ctx=setmetatable({data_step=true,native_temporal=context.temporal_sources~=nil},{__index=context})
  local refs,used,lines={},{},{}
  local function resolve(c) return refs[c.version_id] end
  for _,c in ipairs(node.columns) do
    local name=c.source_name or c.name
    refs[c.version_id]=column(name)
    used[name:lower()]=true
  end
  local input=py.scan(ctx,node,table_name(ctx,node.dataset))
  if not input then return end
  if filter then
    local condition=expr.predicate(filter,ctx,resolve)
    if not condition then return end
    input=py.call(input..'.filter',{condition})
  end
  lines[1]='rows = '..input
  local prior,targets={},{}
  for _,out in ipairs(graph.roots) do
    local project,name=out.input,out.target.name
    local site=project.input
    if out.guard or project.kind~='Project' or site.kind~='LoopRows' or site.input~=loop or targets[name] then return end
    targets[name]=true
    local plan=require('sas2pyspark.transpilers.datastep').expansion(loop.plan,site,project.columns)
    if not plan then return end
    for i,op in ipairs(prior) do
      local current=plan.steps[i]
      if not current or (op~=current and (not op.bounds or op.bounds~=current.bounds)) then return end
    end
    for i=#prior+1,#plan.steps do
      local op=plan.steps[i]
      if op.site then
        if op.guard then return end
      else
        local target,value
        if op.bounds then
          local b=op.bounds
          target=b.index
          if ctx.native_temporal and calendar.kind(target) then return end
          local args={}
          for j,k in ipairs{'start','stop','increment'} do
            args[j]=expr.emit(b[k],ctx,resolve)
            if ctx.native_temporal then args[j]=calendar.convert(args[j],calendar.kind(b[k]),nil) end
            if not args[j] then return end
          end
          value=py.call('F.explode',{py.call('SAS.do_sequence',args)})
        else
          target=op.target
          value=expr.emit(op.expression,ctx,resolve)
          if ctx.native_temporal then value=calendar.convert(value,calendar.kind(op.expression),calendar.kind(target),ctx) end
        end
        if not value or op.temporary or used[target.name:lower()] then return end
        used[target.name:lower()]=true
        refs[target.version_id]=column(target.name)
        lines[#lines+1]='rows = '..py.call('rows.withColumn',{lit(target.name),value})
        prior[i]=op
      end
    end
    local fields={}
    for _,entry in ipairs(plan.snapshot) do refs[entry.column.version_id]=refs[entry.source] end
    for j,c in ipairs(project.columns) do
      local value=resolve(c)
      if not value then return end
      fields[j]=value==column(c.name) and c.name:match('^[%a_][%w_]*$') and lit(c.name) or value..'.alias('..lit(c.name)..')'
    end
    lines[#lines+1]=py.write(ctx,py.call('rows.select',fields),name,table_name(ctx,name))
  end
  return lines
end

function M.emit(graph,context,tables)
  if context.options.spark_native_inputs then
    local lines=loop_outputs(graph,context)
    if lines then return lines end
  end
  local summary=context.options.spark_native_inputs and ir.group_summary(graph,context.options.spark_arithmetic)
  if summary then
    local lines=group_summary(summary,context,graph.roots[1].target.name)
    if lines then return lines end
  end
  local plan=ir.plan(graph,tables)
  if not plan then return end
  tables=plan.tables
  local ctx=setmetatable({data_step=true,nonnull={},predicates={}},{__index=context})
  local lines,refs,seen,names,typed={},{},{},{},{}
  local source=plan.source
  ctx.native_temporal=ctx.temporal_sources~=nil
  local native_source,unused_count
  local date_refs={}
  local rows='rows'
  if source.kind=='Scan' then
    native_source=source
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
    -- Use day counts in expressions, but project the original physical values
    -- for unchanged fields when updating the same native WORK table.
    local preserve=ctx.work_update and ctx.options.spark_native_inputs and not source.slice
    local input=py.scan(ctx,source,table_name(ctx,source.dataset),
      {inline_count=true,date_refs=preserve and date_refs})
    if not input then return end
    if ctx.options.spark_lazy_work then rows=input else lines[1]='rows = '..input end
    -- The final select omits the temporary day-count columns.
    if next(date_refs) then native_source={columns=source.columns,full_width=false} end
    for _,c in ipairs(source.columns) do
      local name=c.source_name or c.name
      -- The temporary count is a scalar. Dead assignments will never
      -- reference it and therefore need no Spark action.
      if c.nobs then
        unused_count=not plan.live[c.version_id]
        refs[c.version_id]='F.lit(_sas_set_count).cast("double")'
        typed[c.version_id]=true
      else
        refs[c.version_id]=column(name,ctx.macro_parameters)
        if ctx.native_temporal and calendar.kind(c) then typed[c.version_id]=true end
      end
      ctx.nonnull[c.version_id]=known[name:lower()] or (c.attributes and c.attributes.nonnull)
    end
  elseif source.kind=='UnionAll' and ctx.options.spark_native_inputs then
    local aligned=stack(source,ctx,refs)
    if not aligned then return end
    native_source={columns=source.schema,full_width=true}
    if ctx.native_temporal then
      for _,c in ipairs(source.schema) do
        if calendar.kind(c) then typed[c.version_id]=true end
      end
    end
    if #graph.roots==1 then rows=aligned
    else lines[1]='rows = '..aligned end
  elseif source.kind=='OneRow' then
    lines[1]='rows = spark.range(1)'
  elseif source.kind~='MatchMerge' or not M.merge(source,ctx,lines,refs,plan.live) then return end
  if ctx.native_temporal and source.kind=='MatchMerge' then
    -- Preserve calendar fields even under explicit projections, including
    -- when a later assignment copies a MERGE column to another name.
    for _,field in ipairs(source.plan.fields) do
      if calendar.kind(field.target) then typed[field.target.version_id]=true end
    end
  end
  if source.kind=='MatchMerge' and source.plan.sequential and ctx.options.spark_native_inputs then
    native_source={full_width=not source.plan.sequential.position,columns={}}
    for _,input in ipairs(source.plan.sequential.sources) do
      if input.marker then native_source.full_width=false end
    end
    for _,field in ipairs(source.plan.fields) do
      if not field.indicator then native_source.columns[#native_source.columns+1]=field.target end
    end
  end
  local function resolve(node) return date_refs[node.version_id] or refs[node.version_id] end
  local function bind(step)
    -- Inline one-use replacements. Keep a named Column when later expressions
    -- also read it, so the generated code does not duplicate the expression.
    local e=step.expr
    if e.kind=='missing' or e.kind=='variable' and typed[e.version_id] then typed[step.id]=true end
    if not (ctx.native_temporal and calendar.kind(step)) and plan.live[step.id]==1 and e.kind=='conditional' and e.if_false.kind=='variable'
        and (e.if_true.kind=='literal' or e.if_true.kind=='missing') and not e.if_true.macro_parts then
      local test=e.test
      if test.kind=='conditional' and test.if_true.value==1 and test.if_false.value==0 then test=test.test end
      local equal=test.kind=='binary' and test.operator=='='
      if equal and e.type.kind=='numeric' and test.left.kind=='variable' and test.left.version_id==e.if_false.version_id
          and test.right.kind=='missing' and e.if_true.kind=='literal' then
        local original,replacement=resolve(e.if_false),expr.emit(e.if_true,ctx,resolve)
        if original and replacement then
          refs[step.id]=py.call('F.coalesce',{original,replacement})
          typed[step.id]=ctx.options.spark_native_inputs
          return true
        end
      elseif step.name~='IF condition' and (e.if_true.kind=='missing' or
          equal and test.right.kind=='literal' and test.right.type.kind=='character' and
          test.right.value:match('^ *$') and not test.right.macro_parts) then
        local value=expr.emit(e,ctx,resolve)
        if value then
          refs[step.id]=value
          typed[step.id]=ctx.options.spark_native_inputs
          return true
        end
      end
    end
    local flag=step.name=='IF condition' and step.expr.kind=='conditional'
    local value=(flag and expr.predicate or expr.emit)(step.expr,ctx,resolve)
    if not value then return end
    if ctx.native_temporal and not flag then
      local target=calendar.kind(step)
      value=calendar.convert(value,calendar.kind(e),target,ctx)
      if target then typed[step.id]=true end
    end
    if #graph.roots>1 and (step.expr.kind=='variable' or step.expr.function_id=='UPCASE' or
        step.expr.kind=='binary' and step.expr.type.kind=='numeric') then typed[step.id]=true end
    if (step.expr.kind=='conditional' or step.expr.kind=='case') and step.expr.type.kind=='character' and
        step.expr.type.semantic_kind~='digest' then typed[step.id]=true end
    -- SAS.input and SAS.put return typed Spark Columns. Keep a single
    -- conversion inline, and share named expressions in dependent steps.
    if step.expr.function_id=='INPUT' or step.expr.function_id=='PUT' then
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
    if step.reference_id then
      -- Inline only a single final assignment. The general DataFrame
      -- emitter binds the key once before filters, copies or branching.
      local copy=plan.steps[2]
      if #plan.steps~=2 or #graph.roots~=1 or not copy.expr or copy.expr.version_id~=step.id
          or plan.live[copy.id]~=1 or graph.roots[1].guard then return end
      refs[step.id],typed[step.id]=py.reference_id,true
    elseif step.filter then
      local filtered
      if step.filter.kind=='literal' and step.filter.value==0 and not step.filter.macro_parts then
        filtered=rows..'.limit(0)'
      else
        local test=expr.filter(step.filter,ctx,resolve)
        if not test then return end
        filtered=py.call(rows..'.filter',{test})
      end
      if ctx.options.spark_lazy_work then rows=filtered
      else lines[#lines+1]='rows = '..filtered end
    elseif step.used and not bind(step) then return end
  end
  local shared=#graph.roots>1
  local native=ctx.options.spark_native_inputs and not shared and native_source
  local projections,guards,outputs,aliases,reserved={},{},{},{},{}
  local compact=shared and ctx.options.spark_native_inputs
  if compact then
    for _,c in ipairs(native_source and native_source.columns or {}) do typed[c.version_id]=true end
  end
  local merged=source.kind=='MatchMerge' and not native and ctx.options.spark_native_inputs and not shared
  if merged or compact and source.kind=='MatchMerge' then
    for _,f in ipairs(source.plan.fields) do typed[f.target.version_id]=true end
  end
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
          if compact and not typed[key] then value=value..'.cast('..lit(output.spark_type:lower())..')' end
          outputs[#outputs+1]=value..'.alias('..lit(alias)..')'
          aliases[key]=column(alias)
        end
        value=aliases[key]
      end
      local name=py.identifier(ctx.macro_parameters,'columns',output.name)
      if compact then
        fields[j]=value==column(output.name) and name==lit(output.name) and output.name:match('^[%a_][%w_]*$')
          and name or value..'.alias('..name..')'
      elseif merged and typed[key] then
        fields[j]=(value=='master['..name..']' or value=='lookup['..name..']') and value
          or value..'.alias('..name..')'
      elseif not native then
        if not typed[key] then value=value..'.cast('..lit(output.spark_type:lower())..')' end
        fields[j]=value..'.alias('..name..')'
      end
    end
    -- A left join retains the complete, ordered master prefix when no
    -- input column has been renamed, replaced or removed.
    if merged and source.plan.left_only and source.inputs[1].kind=='Scan' then
      local scan=source.inputs[1]
      local complete=scan.full_width
      for j,c in ipairs(scan.columns) do
        if fields[j]~='master['..lit(c.source_name or c.name)..']' then complete=false end
      end
      if complete then
        local reduced={'master["*"]'}
        for j=#scan.columns+1,#fields do reduced[#reduced+1]=fields[j] end
        fields=reduced
      end
    end
    projections[i]=fields
  end
  for i,root in ipairs(graph.roots) do
    if root.guard then
      -- Prefer filtering on the projected result over repeating its entire
      -- expression or exposing a temporary predicate in each output.
      local projected=compact and not next(ctx.predicates) and expr.predicate(root.guard,ctx,function(c) return aliases[c.version_id] end)
      if projected then
        guards[i]=projected
      else
        local test=expr.predicate(root.guard,ctx,resolve)
        if not test then return end
        if shared then
          local alias='emit_'..i
          outputs[#outputs+1]=test..'.alias('..lit(alias)..')'
          test=column(alias)
        end
        guards[i]=test
      end
    end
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
    local projection=native and native_projection(frame,native_source,root.input.columns,tables[i].columns,refs,ctx.macro_parameters,typed)
      or py.call(frame..'.select',projections[i])
    if ctx.options.spark_lazy_work then
      if graph.reference_id then projection=projection..'.localCheckpoint(eager=True)' end
      add(py.write(ctx,projection,name,table_name(ctx,name)))
    else
      add(result..' = '..projection)
      add(py.write(ctx,result,name,table_name(ctx,name)))
    end
  end
  if shared and not ctx.options.spark_lazy_work then lines[#lines+1]='finally:\n    shared.unpersist()' end
  return lines,unused_count
end
return M
