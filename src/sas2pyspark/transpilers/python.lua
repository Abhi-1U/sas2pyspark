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

--- Render an ordered mixture of DataFrame operations and Spark SQL statements.
local spark_layout=require('sas2pyspark.transpilers.spark_layout')
local schema_key=require('sas2pyspark.semantic.symbols').dataset_key
local calendars=require('sas2pyspark.transpilers.temporal_frames')
local M = {}

-- Private Python identifiers and Spark struct fields derived from SAS labels.
-- Callers supply a fixed prefix for keywords and a scope shared by every
-- reference to the same temporary. Distinct labels can normalize identically.
function M.private_name(used,stem)
  local base=stem:lower():gsub('[^a-z0-9_]','_')
  local candidate,i=base,1
  while used[candidate] do i=i+1;candidate=base..'_'..i end
  used[candidate]=true
  return candidate
end

function M.literal(value,readable)
  local escapes=readable and {['\n']='\\n',['\r']='\\r',['\t']='\\t'} or {}
  return '"'..value:gsub('[%z\1-\31\\"]',function(c)
    if c=='"' or c=='\\' then return '\\'..c end
    return escapes[c] or ('\\x%02x'):format(c:byte())
  end)..'"'
end

local function indent(text,spaces)
  local padding=string.rep(' ',spaces)
  return padding..text:gsub('\n','\n'..padding)
end

function M.call(name,args,width)
  local joined=name..'('..table.concat(args,', ')..')'
  if #joined<=(width or 92) and not joined:find('\n',1,true) then return joined end
  return name..'(\n'..indent(table.concat(args,',\n')..',',4)..'\n)'
end

-- Python concatenates adjacent strings without introducing indentation into SQL.
function M.sql_literal(sql)
  local chunks={}
  local start=1
  while start<=#sql do
    local finish=sql:find('\n',start,true) or #sql
    chunks[#chunks+1]=M.literal(sql:sub(start,finish),true)
    start=finish+1
  end
  return #chunks>0 and table.concat(chunks,'\n') or '""'
end

function M.sql_string(sql,clean,as_block)
  local literal=clean and M.sql_literal or M.literal
  local parts=spark_layout.runtime_parts(sql)
  if not parts then
    if clean and as_block and sql:find('\n',1,true) and spark_layout.can_indent(sql) then
      return '"""\n'..sql:gsub('[\\"]','\\%0')..'\n"""'
    end
    return literal(sql)
  end
  local rendered={}
  for _,part in ipairs(parts) do
    if type(part)=='number' then rendered[#rendered+1]='macro_values['..part..']'
    elseif part~='' then
      local text=literal(part)
      rendered[#rendered+1]=text:find('\n',1,true) and '('..text..')' or text
    end
  end
  return '('..table.concat(rendered,' + ')..')'
end

-- Only bind names whose source tokens were traced to %LET by the parser.
function M.identifier(macros,kind,name,fallback)
  local lets=macros and macros.names
  local template=lets and lets[kind][name:lower()]
  if not template then return M.literal(fallback or name) end
  local parts={}
  for i,part in ipairs(template) do
    if i%2==0 then
      local key='sas_'..part
      macros.identifiers=macros.identifiers or {}
      macros.identifiers[key]=true
      parts[#parts+1]=key
    elseif part~='' then parts[#parts+1]=M.literal(part) end
  end
  return table.concat(parts,' + ')
end

-- Allocate Python identifiers once per job. One-level names and WORK names
-- share a binding. Keep library prefixes elsewhere and disambiguate e.g.
-- work.lib_orders vs lib.orders after normalizing Python identifiers.
local function dataset_key(name)
  return name:lower():gsub('^work%.','')
end

local function frame_name(key)
  return 'df_'..key:gsub('[^%w_]','_')
end

local function variable(state,key,suffix)
  local base=frame_name(key)..(suffix or '')
  local var,i=base,1
  while state.used[var] or (suffix and state.reserved[var]) do i=i+1;var=base..'_'..i end
  state.used[var]=true
  return var
end

-- Allocate intermediate names only for repeated, statically bound datasets.
-- The final frame keeps its public spelling. A real target such as sales_v1
-- has priority over a generated version of sales, even if it appears later.
function M.plan_versions(state,ir)
  local versions,reserved,opaque={},{},{}
  if ir.macro_stubs then return end
  for _,graph in ipairs(ir.subgraphs) do
    local root=graph.roots[1]
    local op=root and (root.input or root)
    local p=op and op.kind=='Procedure' and op.plan
    if p and (p.kind=='mutation' or p.kind=='append') then
      -- Catalog changes and append targets have their own snapshot and
      -- transaction handling. Keep their established binding lifetimes.
      if p.target then opaque[dataset_key(p.target)]=true end
      if p.to then opaque[dataset_key(p.to)]=true end
    end
    local names=ir.lets and ir.lets.steps[graph.origin.span.let_step]
    for _,output in ipairs(graph.output_schemas or {}) do
      local key=dataset_key(output.name)
      reserved[frame_name(key)]=true
      if names and names.tables[output.name:lower()] then opaque[key]=true end
      local v=versions[key] or {count=0,current=0}
      v.count=v.count+1
      versions[key]=v
    end
  end
  for key in pairs(opaque) do versions[key]=nil end
  state.versions,state.reserved=versions,reserved
end

-- Keep trusted physical types, but never expose unmodeled fields through
-- withColumn, a wildcard, a MERGE or a direct copy of the input frame.
local function declared_input(frame,name,schemas,qualifier)
  local fields=schemas and schemas[schema_key(name)]
  if not fields then return frame end
  local columns={}
  -- A retained column selector can change which field an expression reads.
  -- It cannot rename the fields in the source descriptor.
  for i,column in ipairs(fields) do columns[i]=M.literal(column) end
  local suffix=qualifier and ', '..M.literal(qualifier) or ''
  local list=table.concat(columns,', ')
  if #list>60 then
    -- Wide inputs need an auditable column list without one enormous line.
    local lines,line={},''
    for _,value in ipairs(columns) do
      if #line>0 and #line+#value>76 then
        lines[#lines+1]=line..','
        line=''
      end
      line=line=='' and value or line..', '..value
    end
    lines[#lines+1]=line..','
    list='\n    '..table.concat(lines,'\n    ')..'\n'
  end
  return frame..'.transform(SAS.declared_input, ['..list..']'..suffix..')'
end

function M.bind_inputs(macros,relations,tables,schemas)
  local state=macros.lazy_work
  local keys={}
  for relation in pairs(relations) do keys[#keys+1]=relation end
  table.sort(keys)
  state.sources={}
  for _,relation in ipairs(keys) do
    local name=relations[relation]
    local key=dataset_key(name)
    local var=state.outputs[key]
    if not var then
      local dynamic=macros.names and macros.names.tables[name:lower()]
      local argument=dynamic and M.identifier(macros,'tables',name) or M.literal(key)
      var=state.inputs[argument]
      if not var then
        -- A first-step SET of an external table may itself be an update.
        -- Reserve the public local for the output in that case too.
        var=variable(state,key,state.versions and state.versions[key] and '_input')
        state.inputs[argument]=var
        state.reads[#state.reads+1]=var..' = '..declared_input('io.read('..argument..')',name,schemas)
      end
    end
    state.sources[key]=var
    relations[relation]=var
  end
  -- Resolve all reads first, then publish the new bindings together. Keep
  -- the step's targets for SQL fallbacks emitted after this planning pass.
  local bindings={}
  for _,output in ipairs(tables or {}) do
    local key=dataset_key(table.concat(output.name_parts,'.'))
    local version=state.versions and state.versions[key]
    if version then
      version.current=version.current+1
      local suffix=version.current<version.count and '_v'..version.current or nil
      state.outputs[key]=variable(state,key,suffix)
    else
      state.outputs[key]=state.outputs[key] or variable(state,key)
    end
    bindings[key]=state.outputs[key]
  end
  return bindings
end

-- A lazy step can be a standalone transformation when all its results are
-- local DataFrames. Snapshot the bindings now: later steps may replace them.
function M.work_builder(macros,tables,inputs)
  for _,templates in pairs(macros.names or {}) do
    for _,template in pairs(templates) do
      if template then return end
    end
  end
  local outputs={}
  for i,output in ipairs(tables) do
    local name=table.concat(output.name_parts,'.'):lower()
    local key=dataset_key(name)
    if key:find('.',1,true) then return end
    outputs[i]=assert(macros.lazy_work.outputs[key])
  end
  if #outputs==0 then return end
  local frames={}
  for _,var in pairs(inputs) do frames[var]=true end
  local first=dataset_key(table.concat(tables[1].name_parts,'.'))
  return {outputs=outputs,frames=frames,arguments={},update=macros.lazy_work.sources[first]~=nil}
end

-- Use the allocator's collision-free frame names, including when a WORK
-- name and a library table normalize to the same Python identifier.
local function build_work(lazy,lines)
  local builder=lines.builder
  local target=builder.outputs[1]
  local prefix=builder.update and 'update_' or 'build_'
  local stem=prefix..target:sub(4)
  if #builder.outputs==2 then stem=stem..'_and_'..builder.outputs[2]:sub(4) end
  local name,i=stem,1
  while lazy.used[name] do i=i+1;name=stem..'_'..i end
  lazy.used[name]=true
  local args,params={},{}
  for var in pairs(builder.frames) do args[#args+1]=var end
  for var in pairs(builder.arguments) do
    if var~='spark' then params[#params+1]=var end
  end
  table.sort(args)
  table.sort(params)
  if #args==0 or builder.arguments.spark then table.insert(args,1,'spark') end
  for _,var in ipairs(params) do args[#args+1]=var end
  local results=table.concat(builder.outputs,', ')
  if builder.ordered_output then results=results..', '..builder.ordered_output end
  local definition=M.call('def '..name,args)..':\n'..
    indent(table.concat(lines,'\n'),4)..'\n    return '..results
  local invocation={results..' = '..M.call(name,args,88-#results),builder_call=true}
  if builder.notebook_label then table.insert(invocation,1,builder.notebook_label) end
  return definition,invocation
end

function M.input(ctx,name,quoted,inline_order)
  local frame
  if ctx.options.spark_lazy_work then
    frame=assert(ctx.macro_parameters.lazy_work.sources[dataset_key(name)],'Missing input '..name)
    if inline_order then
      if ctx.builder then ctx.builder.frames[frame]=nil end
      frame='_ordered_'..frame
      if ctx.builder then ctx.builder.frames[frame]=true end
    end
  else
    frame='spark.table('..M.identifier(ctx.macro_parameters,'tables',name,quoted)..')'
    frame=declared_input(frame,name,ctx.external_inputs,name:match('[^.]+$'))
  end
  if ctx.temporal_sources and (not ctx.native_temporal or ctx.external_inputs and ctx.external_inputs[schema_key(name)]) then
    frame=calendars.adapt(frame,ctx.temporal_sources[schema_key(name)],not ctx.native_temporal,calendars.ntz(ctx))
  end
  return frame
end

-- Resolve physical Spark types once on the driver, before SAS date arithmetic.
local date_inputs=[=[
def _sas_date_inputs(frame, *names):
    """Normalize dates to SAS days. A (source, temporary) pair keeps the source intact."""
    fields = {name.lower(): (name, dtype) for name, dtype in frame.dtypes}
    updates = {}
    for item in names:
        name, temporary = item if isinstance(item, tuple) else (item, None)
        actual, dtype = fields[name.lower()]
        quoted = "`" + actual.replace("`", "``") + "`"
        value = F.col(quoted)
        if dtype in ("date", "timestamp", "timestamp_ntz"):
            day = value.cast("date")
        elif dtype == "string":
            text = F.trim(value)
            day = F.coalesce(
                F.when(text.rlike(r"^[0-9]{4}-[0-9]{1,2}-[0-9]{1,2}([ T].*)?$"),
                       F.try_to_timestamp(F.split(text, "[ T]")[0], F.lit("yyyy-M-d")).cast("date")),
                F.when(text.rlike(r"^[0-9]{8}$"),
                       F.try_to_timestamp(text, F.lit("yyyyMMdd")).cast("date")),
                F.when(text.rlike(r"^[0-9]{1,2}[a-zA-Z]{3}[0-9]{4}$"),
                       F.try_to_timestamp(text, F.lit("dMMMyyyy")).cast("date")),
            )
        else:
            if temporary:
                updates[temporary] = value
            continue
        days = F.datediff(day, F.lit("1960-01-01")).cast("double")
        if dtype == "string":
            days = F.when(text.rlike(r"^[+-]?[0-9]{1,7}([.][0-9]+)?$"),
                          text.cast("double")).otherwise(days)
        updates[temporary or actual] = days
    return frame.withColumns(updates) if updates else frame

]=]

-- Apply input WHERE and observation bounds on physical columns, before
-- projection or renaming. The SET count is bound once per DATA step.
function M.scan(ctx,scan,quoted,options)
  options=options or {}
  local frame=M.input(ctx,scan.dataset,quoted)
  local dates={frame}
  local reserved={}
  if options.date_refs then
    for _,c in ipairs(scan.columns) do reserved[(c.source_name or c.name):lower()]=true end
  end
  local output=require('sas2pyspark.dialects.spark_output')
  local units=ctx.temporal_sources and ctx.temporal_sources[schema_key(scan.dataset)]
  local introduced={}
  for _,c in ipairs(scan.columns) do
    local kind=output.temporal_kind(c.type.semantic_kind,c.attributes or {},ctx.options.spark_fidelity)
    local source=c.source_name or c.name
    local adapted=units and units[source]
    if ctx.native_temporal and (kind=='date' or kind=='datetime') and not adapted then
      -- A FORMAT on a later SET can establish the unit for an untyped WORK field.
      introduced[source]=kind
    elseif c.type.kind=='numeric' and not adapted
        and (c.date_input or kind=='date' and not options.align_dates) then
      local name=M.literal(c.source_name or c.name)
      if options.date_refs then
        -- Bind each conversion once so nested date functions don't repeatedly
        -- inline the entire string parser into the Spark-generated JVM method.
        local temp='__sas_date_'..(#dates)
        while reserved[temp] do temp=temp..'_' end
        options.date_refs[c.version_id]='F.col('..M.literal(temp)..')'
        name='('..name..', '..M.literal(temp)..')'
      end
      dates[#dates+1]=name
    end
  end
  if #dates>1 then
    ctx.python_helpers.date_inputs=date_inputs
    frame=M.call('_sas_date_inputs',dates)
  end
  if next(introduced) then frame=calendars.adapt(frame,introduced,false,calendars.ntz(ctx)) end
  local slice=scan.slice
  if slice then
    local expressions=require('sas2pyspark.transpilers.dataframe_expressions')
    local function col(name)
      if not name:match('^[%a_][%w_]*$') then name='`'..name:gsub('`','``')..'`' end
      return 'F.col('..M.literal(name)..')'
    end
    if options.predicate then
      frame=M.call(frame..'.filter',{options.predicate})
    elseif slice.condition then
      local refs={}
      for _,c in ipairs(scan.columns) do refs[c.version_id]=col(c.source_name or c.name) end
      local test=expressions.filter(slice.condition,ctx,function(c) return refs[c.version_id] end)
      if not test then return end
      frame=M.call(frame..'.filter',{test})
    end
    local keys={}
    for i,key in ipairs(slice.keys) do
      local value=col(key.name)
      if require('sas2pyspark.dialects.spark_output').is_text(key.type) then value=expressions.text_key(value) end
      keys[i]=value..(key.descending and '.desc_nulls_last()' or '.asc_nulls_first()')
    end
    if #keys>0 then frame=M.call(frame..'.orderBy',keys) end
    if slice.offset>0 then frame=frame..'.offset('..slice.offset..')' end
    if slice.limit then frame=frame..'.limit('..slice.limit..')' end
  end
  if scan.count_name and not options.inline_count then
    frame=M.call(frame..'.withColumn',{M.literal(scan.count_name),'F.lit(_sas_set_count).cast("double")'})
  end
  return frame
end

-- Spark returns a signed Long. An integer offset keeps the key integral.
M.reference_id='(F.monotonically_increasing_id() + 1)'

-- Each write uses its own descriptor, even if a later step redefines the table.
local function date_arguments(args,tables,key)
  for _,output in ipairs(tables or {}) do
    if dataset_key(table.concat(output.name_parts,'.'))==key then
      for _,field in ipairs(output.columns) do
        local temporal=field.sas.temporal
        if temporal and temporal.kind=='date' then args[#args+1]=M.literal(field.name) end
      end
      break
    end
  end
  return args
end

function M.output_call(profile,frame,name,macros,work_update,tables,defer_write,bindings)
  local args={frame,M.identifier(macros,'tables',name)}
  if macros and macros.lazy_work then
    local state=macros.lazy_work
    local key=dataset_key(name)
    local var=assert((bindings or state.outputs)[key],'Missing output '..name)
    local assignment=var..' = '..frame
    if state.persist and state.persist[schema_key(name)] then
      -- Spark may reuse a cache owned by a caller with an equivalent plan.
      -- Only register cleanup if this invocation created the cache.
      state.cache_scope=true
      assignment=assignment..'\nif '..var..'.storageLevel == StorageLevel.NONE:\n'..
        '    '..var..'.persist()\n    _sas_cache.callback('..var..'.unpersist)'
    end
    if defer_write then return assignment end
    local dynamic=macros.names and macros.names.tables[name:lower()]
    if not dynamic and not key:find('.',1,true) then
      -- A delayed SQL step may have been superseded or dropped already.
      if state.outputs[key]==var then state.work[key]=var end
      return assignment
    end
    if dynamic then state.dynamic=true end
    return assignment..'\n'..M.call(state.revision and 'io.stage' or 'io.write',date_arguments({var,args[2]},tables,key))
  end
  if profile=='minio-delta' then
    args[3]='mode="replace"'
    if work_update then args[4]='allow_work_additions=True' end
    return M.call('sas.write',args)
  end
  args[3]='layouts'
  return M.call('write_output',args)
end

function M.write(ctx,frame,name,quoted,inline_order)
  local profile=ctx.options.spark_profile
  if ctx.temporal_sources and not ctx.native_temporal then
    frame=calendars.output(frame,ctx.output_tables,name,calendars.ntz(ctx))
  end
  -- A straight copy of an existing frame is clearer as one assignment.
  if ctx.builder and #ctx.builder.outputs==1 then ctx.builder.alias=ctx.builder.frames[frame] end
  if profile=='minio-delta' or profile=='minio-hive' then
    if inline_order then
      local ordered='_ordered_'..assert(ctx.macro_parameters.lazy_work.outputs[dataset_key(name)])
      if ctx.builder then ctx.builder.ordered_output=ordered end
      local public=ordered..'.drop('..M.literal(inline_order.name)..')'
      return ordered..' = '..frame..'\n'..M.output_call(profile,public,name,ctx.macro_parameters,ctx.work_update,ctx.output_tables)
    end
    return M.output_call(profile,frame,name,ctx.macro_parameters,ctx.work_update,ctx.output_tables,ctx.defer_write)
  end
  return frame..'.write.format('..M.literal(ctx.options.spark_table_provider or 'parquet')..
    ').mode("error").saveAsTable('..M.identifier(ctx.macro_parameters,'tables',name,quoted)..')'
end

function M.append(ctx,frame,name,quoted,schema,create,external)
  local macros=ctx.macro_parameters
  local lazy=macros and macros.lazy_work
  local key=dataset_key(name)
  if ctx.temporal_sources then frame=calendars.adapt(frame,calendars.fields(schema),false,calendars.ntz(ctx)) end
  if lazy and not key:find('.',1,true) then
    if external then
      return M.output_call('minio-delta',M.call('io.append_work',{M.literal(key),frame}),name,macros)
    end
    if create then return M.output_call('minio-delta',frame,name,macros) end
    local base=assert(lazy.sources[key],'Missing PROC APPEND BASE input')
    local columns={}
    for i,output in ipairs(schema.columns) do
      local quoted=ctx.dialect.quote_identifier(output.name)
      local unit=ctx.temporal_sources and output.sas.temporal
      local dtype=unit and ({date='date',datetime=calendars.timestamp_type(ctx)})[unit.kind] or output.spark_type:lower()
      columns[i]='F.col('..M.literal(quoted)..').cast('..M.literal(dtype)..
        ').alias('..M.literal(output.name)..')'
    end
    return M.output_call('minio-delta',M.call(M.call(base..'.select',columns)..'.unionByName',{frame}),name,macros)
  end
  local target=M.identifier(macros,'tables',name,lazy and key or name)
  if ctx.options.spark_profile=='minio-delta' then
    macros.append_runtime=true
    local transaction='append_run_id + ":'..ctx.stage_step..'"'
    local args={frame,target}
    if lazy then date_arguments(args,{schema},key) end
    args[#args+1]='txn_id='..transaction
    if lazy then
      return assert(lazy.outputs[key])..' = '..M.call('io.append',args)
    end
    args[#args+1]='mode="append"'
    return M.call('sas.write',args)
  end
  if create then
    return frame..'.write.format('..M.literal(ctx.options.spark_table_provider or 'parquet')..
      ').mode("append").saveAsTable('..M.identifier(macros,'tables',name,quoted)..')'
  end
  return frame..'.write.mode("append").insertInto('..M.identifier(macros,'tables',name,quoted)..')'
end

-- Render both the module default and the per-call expression from the
-- same dependency, using the binding selected when the LET executed.
local function date_expression(item,active,global)
  local function ref(key)
    local name='sas_'..key
    return global and name:upper() or name
  end
  local date=item.derived
  if date then
    if date.alias then return ref(date.base) end
    local option=date.shift and 'months='..date.shift or 'day='..date.day
    return 'SAS.macro_date('..ref(date.base)..', '..option..')'
  end
  local link=item.date_link
  local typ=active['sas_'..item.name].type
  if link.alias then
    local value=ref(link.alias)
    if typ~=active['sas_'..link.alias].type then value=typ..'('..value..')' end
    return value
  end
  local function component(index)
    local key=link.parts[index]
    if type(key)=='number' then return tostring(key) end
    local value=ref(key)
    return active['sas_'..key].type=='int' and value or 'int('..value..')'
  end
  local value='date('..component(3)..', '..component(1)..', '..component(2)..')'
  if item.sys_mdy then
    value='('..value..' - date(1960, 1, 1)).days'
    if typ=='str' then value='str('..value..')' end
  end
  return value
end

-- Present consistent Spark text to callers. Day numbers are preserved in WORK.
local function work_results(lazy)
  local text,results={},{}
  for _,output in ipairs(lazy.trim_work or {}) do
    local key=dataset_key(table.concat(output.name_parts,'.'))
    for _,field in ipairs(output.columns) do
      if field.spark_type=='STRING' then text[key]=true; break end
    end
  end
  for key,var in pairs(lazy.work) do
    results[#results+1]=M.literal(key)..': '..(text[key] and 'io.output_frame('..var..')' or var)
  end
  table.sort(results)
  if lazy.dynamic then
    results[#results+1]=lazy.trim_work and '**{k: io.output_frame(v) for k, v in io.work.items()}' or '**io.work'
  end
  return results
end

local function revision_job(lazy)
  local expected={}
  for _,output in ipairs(lazy.revision.outputs) do
    local key=schema_key(table.concat(output.name_parts,'.'))
    local fields={}
    for _,column in ipairs(output.columns) do
      fields[#fields+1]='('..M.literal(column.name)..', '..M.literal(column.spark_type:lower())..')'
    end
    local text=table.concat(fields,', ')
    if #key+#text>65 then text='\n'..indent(table.concat(fields,',\n')..',',4)..'\n' end
    expected[#expected+1]=M.literal(key)..': ['..text..'],'
  end
  local init=M.call('RevisionJob',{'spark','inputs=inputs','partitions=partitions',
    'schema='..(lazy.schema and M.literal(lazy.schema) or 'None'),'pipeline=pipeline',
    'reporting_period=reporting_period','environment=environment','run_type=run_type','reason=reason',
    'expected={\n'..indent(table.concat(expected,'\n'),4)..'\n}'})
  return indent('io = '..init,4)
end

function M.emit(steps,clean,runtime,profile,macros,helpers,functions,patterns,temporary_views,native_columns,has_export,has_mutations,standalone_warnings)
  local lazy=macros and macros.lazy_work
  local revision=lazy and lazy.revision
  local deployment=profile=='minio-hive' or profile=='minio-delta'
  local delta=profile=='minio-delta'
  local lines={'from pyspark.sql import functions as F', '', '',
    'def run(spark):', '    """Execute the SAS program and return query DataFrames in order."""',
    '    queries = []'}
  local parameters=macros and require('sas2pyspark.transpilers.macro_parameters').describe(macros) or {}
  local defaults,signature,checks,dependent={},{},{},{}
  if revision then
    signature={'pipeline='..(revision.pipeline and M.literal(revision.pipeline) or 'None'),
      'reporting_period=None','environment="prod"','run_type="scheduled"','reason=None'}
  end
  local needs_calendar,optional=false,false
  local active={}
  for _,parameter in ipairs(parameters) do active[parameter.name]=parameter end
  if macros and macros.lets then
    for _,item in ipairs(macros.lets.values) do
      local name='sas_'..item.name
      local constant=name:upper()
      local value=M.literal(item.text)
      if macros.identifiers and macros.identifiers[name] then
        if not active[name] then
          parameters[#parameters+1]={name=name,type='str',default=value}
          active[name]=parameters[#parameters]
        end
        local pattern=item.text:find('.',1,true) and '[A-Za-z_][A-Za-z_0-9]*[.][A-Za-z_][A-Za-z_0-9]*' or '[A-Za-z_0-9]+'
        active[name].type='str'
        active[name].default=value
        checks[#checks+1]='    if not isinstance('..name..', str) or not re.fullmatch("'..pattern..'", '..name..'):'
        checks[#checks+1]='        raise ValueError("Invalid SAS identifier for '..name..'")'
      end
      if item.derived or item.date_link and active[name] then
        local default=date_expression(item,active,true)
        local expr=date_expression(item,active,false)
        if item.derived then
          needs_calendar=true
          dependent[#dependent+1]=constant..' = '..default
          checks[#checks+1]='    '..name..' = '..expr
        else
          optional=true
          active[name].dependent=true
          dependent[#dependent+1]=constant..': '..active[name].type..' = '..default
          checks[#checks+1]='    if '..name..' is None:'
          checks[#checks+1]='        '..name..' = '..expr
        end
      end
      if active[name] and not active[name].list and
          (item.structural or macros.fixed_names and macros.fixed_names[name]) then
        checks[#checks+1]='    if '..name..' != '..active[name].default..':'
        checks[#checks+1]='        raise ValueError("Recompile SAS after changing '..constant..'")'
      elseif not active[name] and not item.derived then
        defaults[#defaults+1]=constant..': str = '..value..'  # Compiled into the plan. Recompile to change.'
        checks[#checks+1]='    if '..constant..' != '..value..':'
        checks[#checks+1]='        raise ValueError("Recompile SAS after changing '..constant..'")'
      end
    end
  end
  local has_run_day=false
  for _,parameter in ipairs(parameters) do
    local constant=parameter.name:upper()
    if parameter.run_day then
      if not has_run_day then
        checks[#checks+1]='    run_date = date.today()'
        has_run_day=true
      end
      optional,parameter.dependent,parameter.needs_date=true,true,true
      checks[#checks+1]='    if '..parameter.name..' is None:'
      local value='(run_date - date(1960, 1, 1)).days'
      if parameter.run_day=='date9' then
        checks[#checks+1]='        month = "JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split()[run_date.month - 1]'
        value='f"{run_date.day:02d}{month}{run_date.year:04d}"'
      elseif parameter.type=='str' then value='str('..value..')' end
      checks[#checks+1]='        '..parameter.name..' = '..value
    end
    if parameter.reference_id then
      local name=parameter.name
      local value=parameter.type=='str' and 'int('..name..')' or name
      checks[#checks+1]='    if type('..name..') is not '..parameter.type..' or not -(2**63) <= '..value..' < 2**63:'
      checks[#checks+1]='        raise ValueError("Expected an exact signed 64-bit ID for '..name..'")'
    end
    if parameter.dependent then
      signature[#signature+1]=parameter.name..': Optional['..parameter.type..'] = None'
    else
      defaults[#defaults+1]=constant..': '..parameter.type..' = '..parameter.default
      signature[#signature+1]=parameter.name..': '..parameter.type..' = '..constant
    end
  end
  for _,line in ipairs(dependent) do defaults[#defaults+1]=line end
  local append=macros and macros.append_runtime
  if append then
    signature[#signature+1]='append_run_id=None'
    checks[#checks+1]='    if not isinstance(append_run_id, str) or not append_run_id.strip():'
    checks[#checks+1]='        raise ValueError("Persistent Delta APPEND and INSERT require append_run_id")'
  end
  local function names_list(names)
    local values={}
    for name in pairs(names) do values[#values+1]=M.literal(name) end
    table.sort(values)
    return '['..table.concat(values,', ')..']'
  end
  if macros and macros.insert_targets then
    checks[#checks+1]='    '..(lazy and 'io' or 'sas')..'.protect_replacements(append_run_id, '..
      names_list(macros.insert_targets)..')'
  end
  if lazy and next(lazy.changes) then
    checks[#checks+1]='    io.snapshot_inputs('..names_list(lazy.changes)..')'
  end
  local block=#defaults>0 and '# Editable job defaults. CLI flags override them for one run.\n'..
    table.concat(defaults,'\n')..'\n\n\n' or ''
  if macros and macros.lets then block=table.concat(defaults,'\n')..'\n\n\n' end
  if (clean or macros and macros.lets) and #defaults>0 then block='# %% SAS macro defaults\n'..block end
  if lazy then
    local io_import=revision and 'from sas_runtime.revisions import RevisionJob' or 'from sas_runtime.session import JobIO'
    local doc=revision and '    """Submit a private revision and return (work, query_results, revision)."""'
      or '    """Build lazy WORK DataFrames and return (work, query_results)."""'
    local init=revision and revision_job(lazy) or '    io = JobIO(spark, inputs, outputs, partitions'..
      (lazy.schema and ', schema='..M.literal(lazy.schema) or '')..')'
    lines={([=[from pyspark.sql import Window, functions as F
from sas_runtime import create_delta_session as create_session
from sas_runtime import functions as SAS
]=])..io_import..(block~='' and '\n\n'..block:gsub('\n+$','') or ''),
      '', '', doc, init, '    queries = []'}
  elseif not deployment then
    lines[2]=block~='' and '\n'..block:gsub('\n+$','') or ''
  else
    local preamble=delta and ([=[
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession%s, functions as F
from sas_runtime import SasSession%s
from sas_runtime import functions as SAS


]=]):format(clean and ', Window' or '',clean and not native_columns and '' or ', create_delta_session as create_session')..block or
      native_columns and ([=[
import json
import os
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession, functions as F
from sas_runtime.hive import create_session, write_output


]=])..block or require('sas2pyspark.transpilers.minio_hive')(block,clean)
    if delta and clean and not native_columns then
      preamble='import os\n'..preamble..[=[# %% Spark and MinIO connection
def create_session() -> SparkSession:
    """Connect to Delta Lake using the settings for this job."""
    builder = (
        SparkSession.builder.appName("sas2pyspark-delta")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", os.environ.get("SAS_RUNTIME_TIMEZONE", "UTC"))
    )
    settings = {
        "SAS_RUNTIME_WAREHOUSE": "spark.sql.warehouse.dir",
        "SAS_RUNTIME_METASTORE_URI": "spark.hadoop.hive.metastore.uris",
        "MINIO_ENDPOINT": "spark.hadoop.fs.s3a.endpoint",
    }
    for env, key in settings.items():
        if env in os.environ:
            builder = builder.config(key, os.environ[env])
    endpoint = os.environ.get("MINIO_ENDPOINT")
    if endpoint:
        builder = builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
        if endpoint.startswith("http://"):
            builder = builder.config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    if os.environ.get("SAS_RUNTIME_METASTORE_URI"):
        builder = builder.enableHiveSupport()
    return builder.getOrCreate()

]=]
    end
    lines={preamble, '',
      'def run(spark: SparkSession, partitions: Optional[Dict[str, List[str]]] = None) -> List[DataFrame]:',
      '    """Execute the SAS program and return its query DataFrames in order."""',
      '    layouts = partitions if partitions is not None else json.loads(os.environ.get("SAS2SQL_PARTITIONS", "{}"))',
      '    if not isinstance(layouts, dict):',
      '        raise ValueError("SAS2SQL_PARTITIONS must be a JSON object keyed by database.table")',
      '    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")',
      '    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")',
      '    queries = []'}
    if delta then
      lines={preamble,'',lines[3],lines[4],
        '    sas = SasSession(spark, partitions=partitions)',
        '    queries = []'}
    end
  end
  for _,parameter in ipairs(parameters) do
    if parameter.needs_date then lines[1]='from datetime import date\n'..lines[1]; break end
  end
  if macros and macros.identifiers then lines[1]='import re\n'..lines[1] end
  if standalone_warnings and #standalone_warnings>0 then
    lines[#lines+1]='    import warnings'
    for _,message in ipairs(standalone_warnings) do
      lines[#lines+1]='    warnings.warn('..M.literal(message)..', RuntimeWarning)'
    end
  end
  for _,check in ipairs(checks) do lines[#lines+1]=check end
  if #parameters>0 or append or macros and macros.deferred_parameters then
    local bindings=macros.parameters
    local names={}
    -- Native MDY reads the date argument directly. Only SQL fallback and
    -- parameterized helper plans need separate component bindings.
    for name,binding in pairs(bindings) do
      if not binding.after_stub and not binding.after_capture and (not binding.component or macros.needs_date_components) then names[#names+1]=name end
    end
    table.sort(names)
    if #names>0 then lines[#lines+1]='    sql_parameters = {' end
    for _,name in ipairs(names) do
      lines[#lines+1]='        "'..name..'": '..bindings[name].python..','
    end
    if #names>0 then lines[#lines+1]='    }'
    elseif macros.deferred_parameters then lines[#lines+1]='    sql_parameters = {}' end
  end
  if #parameters>0 or append then
    if not deployment then
      lines[4]='def run(\n    spark,\n    *,\n    '..table.concat(signature,',\n    ')..',\n):'
    else
      lines[3]='def run(\n    spark: SparkSession,\n    partitions: Optional[Dict[str, List[str]]] = None,\n    *,\n    '..
      table.concat(signature,',\n    ')..',\n) -> List[DataFrame]:'
    end
  end
  if lazy then
    local args=revision and 'spark, inputs=None, partitions=None' or 'spark, inputs=None, outputs=None, partitions=None'
    if #signature>0 then args='\n    '..args..',\n    *,\n    '..table.concat(signature,',\n    ')..',\n' end
    lines[3]='def run('..args..'):'
  end
  if clean and deployment then lines[3]='# %% SAS job\n'..lines[3] end
  if lazy then
    local builders={}
    for i,step in ipairs(steps) do
      if step.builder then builders[#builders+1],steps[i]=build_work(lazy,step) end
    end
    if #builders>0 then
      table.insert(lines,3,'\n'..table.concat(builders,'\n\n\n')..'\n\n')
    end
  end
  if macros and macros.fixed_text then
    table.insert(lines,3,[=[def fit_sas_text(text: str, width: int) -> str:
    """Truncate at a complete UTF-8 character and pad to the SAS byte width."""
    fitted = text.encode("utf-8")[:width].decode("utf-8", errors="ignore")
    return fitted + " " * (width - len(fitted.encode("utf-8")))


]=])
  end
  if macros and macros.lists then table.insert(lines,1,'from typing import Sequence') end
  if helpers then
    local names={}
    for name in pairs(helpers) do names[#names+1]=name end
    table.sort(names)
    for _,name in ipairs(names) do table.insert(lines,3,helpers[name]) end
  end
  if runtime then
    if lazy then table.insert(lines,1,'from typing import Optional') end
    table.insert(lines,1,'import math')
    if native_columns then lines[#lines+1]='    macro_numbers = {}' end
    lines[#lines+1]='    macro_values = {}'
    if macros and macros.runtime_text then lines[#lines+1]='    macro_text = {}' end
    lines[#lines+1]=''
    lines[#lines+1]=deployment and '    def numeric_sql(value: Optional[float]) -> str:' or '    def numeric_sql(value):'
    if deployment then lines[#lines+1]='        """Render the captured SAS scalar as a typed SQL literal."""' end
    lines[#lines+1]='        if value is None:'
    lines[#lines+1]='            return "CAST(NULL AS DOUBLE)"'
    lines[#lines+1]='        number = float(value)'
    lines[#lines+1]='        if not math.isfinite(number):'
    lines[#lines+1]='            raise ValueError("SELECT INTO requires a finite SAS number")'
    lines[#lines+1]='        return "CAST(" + repr(number) + " AS DOUBLE)"'
    lines[#lines+1]=''
  end
  if has_export then table.insert(lines,1,'from sas_runtime.export import export_file') end
  if has_mutations then table.insert(lines,1,'from sas_runtime import mutations as tables') end
  if optional and (lazy or not deployment) then table.insert(lines,1,'from typing import Optional') end
  if (native_columns or has_export or has_mutations or needs_calendar) and not delta then
    if native_columns then table.insert(lines,1,'from pyspark.sql import Window') end
    if not functions then table.insert(lines,1,'from sas_runtime import functions as SAS') end
  end
  if functions then
    if not delta then table.insert(lines,1,'from sas_runtime import functions as SAS') end
    local names={}
    for i,name in ipairs(functions) do names[i]=M.literal(name) end
    local args={'spark','['..table.concat(names,', ')..']'}
    if patterns then
      local values={}
      for i,pattern in ipairs(patterns) do values[i]=M.literal(pattern,true) end
      args[#args+1]='patterns=['..table.concat(values,', ')..']'
    end
    lines[#lines+1]=indent(M.call('SAS.register_sql',args),4)
  end
  if temporary_views then table.insert(lines,1,'from uuid import uuid4') end
  if lazy and #lazy.reads>0 then
    lines[#lines+1]=''
    for _,read in ipairs(lazy.reads) do lines[#lines+1]=indent(read,4) end
    lines[#lines+1]=''
  end
  local depth=4
  if lazy and lazy.cache_scope then
    table.insert(lines,1,'from contextlib import ExitStack\nfrom pyspark import StorageLevel')
    lines[#lines+1]='    with ExitStack() as _sas_cache:'
    depth=8
  end
  for i,step in ipairs(steps) do
    if step.builder_call and i==1 and lines[#lines]~='' then lines[#lines+1]='' end
    if clean and i>1 and not (step.builder_call and steps[i-1].builder_call) then lines[#lines+1]='' end
    for _,line in ipairs(step) do lines[#lines+1]=indent(line,depth) end
  end
  if lazy then
    if revision then lines[#lines+1]='\n'..indent('revision = io.submit()',depth) end
    local results=work_results(lazy)
    local items=table.concat(results,', ')
    if #items>70 then items='\n'..indent(table.concat(results,',\n')..',',8)..'\n    ' end
    lines[#lines+1]='    return {'..items..'}, queries'..(revision and ', revision' or '')
  else
    lines[#lines+1]='    return queries'
  end
  if deployment then
    lines[#lines+1]='\n\n'..(clean and '# %% Command-line entry point (skip this cell in notebooks)\n' or '')..
      'if __name__ == "__main__":'
    local arguments='session'
    if #parameters>0 or lazy or append then
      table.insert(lines,1,'import argparse')
      if lazy then table.insert(lines,1,'import json') end
      local note=''
      if table.concat(lines,'\n'):find('--observation-order',1,true) then
        note=', epilog="Observation order is fixed during conversion. Pass --observation-order order.csv to the sas2pyspark compiler and regenerate this job."'
      end
      lines[#lines+1]='    parser = argparse.ArgumentParser(description="Run the generated SAS job"'..note..')'
      if lazy then
        lines[#lines+1]='    parser.add_argument("--inputs", type=json.loads, help="JSON mapping of SAS inputs to Delta tables")'
        if revision then
          local pipeline=revision.pipeline and 'default=argparse.SUPPRESS' or 'required=True'
          lines[#lines+1]='    parser.add_argument("--pipeline", '..pipeline..', help="Pipeline identifier")'
          lines[#lines+1]='    parser.add_argument("--reporting-period", required=True, metavar="YYYYMM")'
          lines[#lines+1]='    parser.add_argument("--environment", choices=["prod", "test"], default="prod")'
          lines[#lines+1]='    parser.add_argument("--run-type", choices=["scheduled", "correction", "feature-test"], default="scheduled")'
          lines[#lines+1]='    parser.add_argument("--reason", help="Reason for the new revision")'
        else
          lines[#lines+1]='    parser.add_argument("--outputs", type=json.loads, help="JSON mapping of permanent outputs to Delta tables")'
        end
      end
      if append then
        lines[#lines+1]='    parser.add_argument("--append-run-id", required=True, help="Reuse the same ID on retry")'
      end
      for _,parameter in ipairs(parameters) do
        local name,typ=parameter.name,parameter.type
        local flag='--'..name:gsub('_','-')
        if typ=='date' then typ='date.fromisoformat' end
        local spec=parameter.list and 'nargs="+", type=str' or 'type='..typ
        lines[#lines+1]='    parser.add_argument("'..flag..'", '..spec..', default=argparse.SUPPRESS)'
      end
      lines[#lines+1]='    overrides = vars(parser.parse_args())'
      arguments='session, **overrides'
    end
    lines[#lines+1]='    session = create_session()'
    lines[#lines+1]='    try:'
    if revision then
      lines[#lines+1]='        _, _, revision = run('..arguments..')'
      lines[#lines+1]='        print("Submitted revision", revision)'
    else
      lines[#lines+1]='        run('..arguments..')'
    end
    lines[#lines+1]='    finally:'
    lines[#lines+1]='        session.stop()'
  end
  return table.concat(lines,'\n')..'\n'
end

return M
