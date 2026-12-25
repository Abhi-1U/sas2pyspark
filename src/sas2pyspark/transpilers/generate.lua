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

local data = require('sas2pyspark.transpilers.datastep')
local sql = require('sas2pyspark.transpilers.procsql')
local sort = require('sas2pyspark.transpilers.proc_sort')
local procedures = require('sas2pyspark.transpilers.procedures')
local spark_output = require('sas2pyspark.dialects.spark_output')
local python = require('sas2pyspark.transpilers.python')
local calendars=require('sas2pyspark.transpilers.temporal_frames')
local spark_layout = require('sas2pyspark.transpilers.spark_layout')
local datalines_csv = require('sas2pyspark.transpilers.datalines_csv')
local macro_parameters=require('sas2pyspark.transpilers.macro_parameters')
local runtime_macros=require('sas2pyspark.transpilers.runtime_macros')
local dataframe_query=require('sas2pyspark.transpilers.dataframe_query')
local list_macro=require('sas2pyspark.transpilers.list_macro')
local dataset_key=require('sas2pyspark.semantic.symbols').dataset_key
local M = {}

local function hive_query(statement)
  local target,query=statement:match('^CREATE%s+TABLE%s+(.-)%s+USING%s+PARQUET%s+AS%s+(.-);?%s*$')
  return target and target:gsub('`',''),query
end

local function grouped_step(steps,first,last,profile)
  local group=steps[first].group
  local filters,targets={},{}
  for i=first,last do
    local item=steps[i].group
    filters[#filters+1]='('..item.predicate..')'
    targets[#targets+1]='    ('..python.literal(item.target)..', sql_parameters['..python.literal(item.parameter)..']),'
  end
  local query=spark_layout.format(group.before..'('..table.concat(filters,' OR ')..')'..group.after)
  local col=python.literal('`'..group.key:gsub('`','``')..'`')
  local lines={
    steps[first].label,
    '# Aggregate the requested groups once, then write each target in SAS order.',
    'region_targets = (\n'..table.concat(targets,'\n')..'\n)',
  }
  if group.dataframe then
    lines[#lines+1]='group_values = F.array(*(F.rtrim(F.coalesce(F.lit(value), F.lit(""))) for _, value in region_targets))'
    for _,line in ipairs(group.dataframe.lines) do lines[#lines+1]=line end
    lines[#lines+1]='grouped_rows = '..group.dataframe.frame..'.persist()'
  else
    lines[#lines+1]='grouped_rows = '..python.call('spark.sql',{
      python.sql_string(query,true,true),'args=sql_parameters'})..'.persist()'
  end
  local writes={
    'try:',
    '    for target, group_value in region_targets:',
    '        group_key = F.rtrim(F.coalesce(F.col('..col..'), F.lit("")))',
    '        match = F.rtrim(F.coalesce(F.lit(group_value), F.lit("")))',
    profile=='minio-delta' and '        sas.write(grouped_rows.filter(group_key.eqNullSafe(match)), target, mode="replace")'
      or '        write_output(grouped_rows.filter(group_key.eqNullSafe(match)), target, layouts)',
    'finally:',
    '    grouped_rows.unpersist()',
  }
  for _,line in ipairs(writes) do lines[#lines+1]=line end
  return lines
end

local function shared_step(alternative,bundle,profile,write_query)
  local stage=alternative.metadata.python_stage
  if not stage then return end
  local outputs={}
  for _,statement in ipairs(alternative.statements) do
    local target,query=write_query(statement.sql)
    if not target then return end
    outputs[#outputs+1]={target=target,query=spark_layout.replace_relation(
      query,stage.identifier,'IDENTIFIER(:sas_shared_view)')}
  end
  bundle.temporary_views=true
  local have_parameters=next(bundle.macro_parameters.parameters)~=nil
  local lines={
    '# Compute the shared DATA-step input before splitting its outputs.',
    'shared_input = '..python.call('spark.sql',{
      python.sql_string(spark_layout.format(stage.query),true,true),have_parameters and 'args=sql_parameters' or nil,
    })..'.persist()',
    'shared_view = "__sas_input_" + uuid4().hex',
    'stage_parameters = {'..(have_parameters and '**sql_parameters, ' or '')..'"sas_shared_view": shared_view}',
    'try:',
    '    shared_input.createOrReplaceTempView(shared_view)',
  }
  for _,output in ipairs(outputs) do
    local frame='df_'..output.target:lower():gsub('[^%w_]','_')..'_result'
    local query=python.sql_string(spark_layout.format(output.query),true,true)
    local call=python.call('spark.sql',{query,'args=stage_parameters'})
    lines[#lines+1]='    '..frame..' = '..call:gsub('\n','\n    ')
    lines[#lines+1]='    '..python.output_call(profile,frame,output.target):gsub('\n','\n    ')
  end
  lines[#lines+1]='finally:'
  lines[#lines+1]='    spark.catalog.dropTempView(shared_view)'
  lines[#lines+1]='    shared_input.unpersist()'
  return lines
end

-- Restrict SQL substitutions to the validated sources of this step.
local expensive={WindowState=true,GroupFlag=true,MatchMerge=true,CountedLoop=true,Sort=true,Aggregate=true,Pivot=true}
local function input_relations(graph,dialect)
  local names,seen={},{}
  local costly=false
  local function add(name)
    local parts={}
    for part in name:gmatch('[^.]+') do parts[#parts+1]=dialect.quote_identifier(part) end
    names[table.concat(parts,'.'):lower()]=name
  end
  local function query(plan)
    if plan.kind=='set_operation' then query(plan.left);query(plan.right);return end
    if plan.distinct or #(plan.group_by or {})>0 or #(plan.joins or {})>0 or plan.global_remerge then costly=true end
    local function source(t)
      if t and t.name then add(table.concat(t.name.parts,'.')) end
      if t and t.query then query(t.query) end
    end
    source(plan.from)
    for _,join in ipairs(plan.joins or {}) do source(join.source) end
  end
  local function visit(node)
    if not node or seen[node] then return end
    seen[node]=true
    if expensive[node.kind] or node.kind=='Procedure' and node.plan.kind=='rank' then costly=true end
    if node.kind=='Scan' then
      add(node.dataset)
      for _,lookup in ipairs(node.lookups or {}) do add(lookup.source) end
    elseif node.kind=='RelationalQuery' then query(node.plan)
    elseif node.kind=='Procedure' and node.plan.kind=='mutation' then
      local p=node.plan
      if p.query then query(p.query) end
      if p.work and p.action~='drop' then add(p.target) end
    elseif node.kind=='Procedure' and type(node.plan.source)=='string' then
      local plan=node.plan
      add(plan.source)
      if plan.compare then add(plan.compare) end
      if plan.score then add(plan.score) end
      if plan.kind=='append' and not plan.create and not plan.external and (not plan.target:find('.',1,true) or plan.target:lower():match('^work%.')) then
        add(plan.target)
      end
    else
      visit(node.input)
      for _,input in ipairs(node.inputs or {}) do visit(input) end
    end
  end
  for _,root in ipairs(graph.roots) do visit(root) end
  return names,costly
end

-- Count independent write actions, not references. Two projections consumed
-- by one write, or WORK frames only returned from run(), need no cache.
-- Track each version separately so an in-place update can read its predecessor.
local function reused_frames(ir,dialect)
  local latest,frames,selected={},{},{}
  if ir.macro_stubs then return selected end
  local function demand(frame,sink)
    if not frame.first then frame.first=sink
    elseif frame.first~=sink then frame.second=sink end
  end
  for index,graph in ipairs(ir.subgraphs) do
    local root=graph.roots[1]
    local op=root and (root.input or root)
    local names=ir.lets and ir.lets.steps[graph.origin.span.let_step]
    local opaque=op and op.kind=='Procedure' and (op.plan.kind=='mutation' or op.plan.kind=='append')
    for _,template in pairs(names and names.tables or {}) do
      if template then opaque=true end
    end
    if opaque then
      -- Do not carry reuse assumptions across runtime aliases or catalog changes.
      latest={}
    elseif root and root.kind=='Emit' then
      local inputs,costly=input_relations(graph,dialect)
      local parents={}
      for _,name in pairs(inputs) do
        local prior=latest[dataset_key(name)]
        if prior then parents[prior]=true end
      end
      local deferred=root.target.properties and root.target.properties.defer_write
      for _,output in ipairs(graph.output_schemas or {}) do
        local key=dataset_key(output.name)
        local frame={key=key,index=index,parents=parents,costly=costly}
        latest[key]=frame
        frames[#frames+1]=frame
        if not deferred and not key:match('^work%.') then demand(frame,frame) end
      end
    end
  end
  for i=#frames,1,-1 do
    local frame=frames[i]
    if frame.first then
      if frame.second and frame.costly then
        selected[frame.index]=selected[frame.index] or {}
        selected[frame.index][frame.key]=true
        -- The materialized frame shields its ancestors from repeated use.
        frame.first,frame.second=frame,nil
      end
      for parent in pairs(frame.parents) do
        demand(parent,frame.first)
        if frame.second then demand(parent,frame.second) end
      end
    end
  end
  return selected
end

local function emit_python(steps,bundle,clean,profile,standalone_warnings,logical_sorts,notebook)
  local rendered={}
  local lazy=bundle.macro_parameters and bundle.macro_parameters.lazy_work
  local bound_reads={}
  local calls=bundle.macro_stubs and macro_parameters.stub_calls(bundle) or {}
  local next_call=1
  local function invoke_through(last)
    while next_call<=last do
      rendered[#rendered+1]=calls[next_call]
      next_call=next_call+1
      bound_reads={}
    end
  end
  local function add_step(lines,step,ordinal)
    if step.builder and not (step.native and step.builder.alias) then
      -- Leave the body visible to runtime kernel selection until module layout.
      lines.builder=step.builder
      if notebook then lines.builder.notebook_label=step.label end
      rendered[#rendered+1]=lines
      return
    end
    if lazy or not bundle.step_functions or not clean or profile~='minio-delta' then rendered[#rendered+1]=lines;return end
    local name='build_'..(step.target or 'step'):lower():gsub('[^%w_]','_')..'_'..ordinal
    local definition={}
    if step.label then definition[#definition+1]=step.label end
    definition[#definition+1]='def '..name..'():'
    for _,line in ipairs(lines) do
      if line~=step.label then definition[#definition+1]='    '..line:gsub('\n','\n    ') end
    end
    if step.frame and step.target then
      local result=step.temporal_sources and calendars.output(step.frame,step.output_tables,step.target,step.ntz) or step.frame
      definition[#definition+1]='    return '..result
      definition[#definition+1]=python.output_call(profile,name..'()',step.target,bundle.macro_parameters,step.work_update)
    else
      definition[#definition+1]=name..'()'
    end
    rendered[#rendered+1]=definition
  end
  local next_sort=1
  local function sort_notes(after)
    while logical_sorts and logical_sorts[next_sort] and logical_sorts[next_sort].after<=after do
      local note=logical_sorts[next_sort]
      rendered[#rendered+1]={('# SAS line %s: PROC SORT'):format(note.line),
        '# WARNING SEM-SORT-LOGICAL '..note.message}
      next_sort=next_sort+1
    end
  end
  local i=1
  while i<=#steps do
    sort_notes(i-1)
    local step=steps[i]
    if lazy then lazy.persist=step.persist end
    invoke_through(step.stub_through or 0)
    if step.lazy_reads and #step.lazy_reads>0 then rendered[#rendered+1]=step.lazy_reads end
    if bundle.macro_parameters then bundle.macro_parameters.names=step.names end
    local last=i
    local dynamic,finish=list_macro.emit(steps,i,bundle,profile)
    if step.group and not dynamic then
      local group=step.group
      local targets={[group.target:lower()]=true}
      for j=i+1,#steps do
        local candidate=steps[j].group
        if not candidate or candidate.list or candidate.before~=group.before or candidate.after~=group.after or
            candidate.key~=group.key or targets[candidate.target:lower()] then break end
        last=j
        targets[candidate.target:lower()]=true
      end
    end
    if bundle.macro_parameters and (dynamic or last>i or not step.native) then
      bundle.macro_parameters.needs_date_components=true
    end
    -- Keep static joined inputs in run() so Delta build functions can share
    -- them too. Rebind after non-join steps and any potentially changing write.
    if dynamic or last>i or not step.reads then bound_reads={} end
    if dynamic then
      rendered[#rendered+1]=dynamic
      i=finish+1
    elseif last>i then
      add_step(grouped_step(steps,i,last,profile),{label=step.label},i)
      i=last+1
    else
      local lines=step.native or {}
      if not step.native then
        -- A discarded native plan may have registered different parameters.
        if step.builder then step.builder.arguments={spark=true} end
        if clean and (profile=='minio-delta' or bundle.native_columns) then lines[#lines+1]='# Spark SQL fallback for this SAS plan.' end
        for index=step.first,step.last do
          local statement=bundle.statements[index]
          local source=statement.parameter_sql or statement.sql
          local target,query
          if statement.write_target then
            target=statement.write_target
          elseif profile=='minio-hive' and step.root and step.root.kind~='RelationalQuery' and
              not (step.root.kind=='Procedure' and step.root.plan.report) then
            target,query=hive_query(source)
            assert(target,'Expected generated Parquet table query')
            source=query
          end
          local bindings={}
          if lazy or step.sql_frames then source,bindings=spark_layout.frame_relations(source,step.inputs) end
          local argument=python.sql_string(source,clean,true)
          local args={argument}
          if statement.parameter_sql then
            if step.builder then step.builder.arguments.sql_parameters=true end
            args[2]='args=sql_parameters'
          end
          for _,var in ipairs(bindings) do
            args[#args+1]=var..'='..(step.sql_frames and step.sql_frames[var] or var)
          end
          local call=python.call('spark.sql',args)
          if not clean and #args==1 then call='spark.sql('..argument..')' end
          local root=step.root
          if target then
            local name=target
            if step.temporal_sources then call=calendars.output(call,step.output_tables,name,step.ntz) end
            local frame='df_'..name:lower():gsub('[^%w_]','_')..'_result'
            if lazy then
              call=python.output_call(profile,call,name,bundle.macro_parameters,nil,step.output_tables,step.defer_write,step.output_bindings)
            else
              lines[#lines+1]=frame..' = '..call
              call=python.output_call(profile,frame,name,nil,step.work_update)
            end
          elseif root and (root.macro_capture or step.symputx) then
            step.capture_frame,call=call,nil
          elseif statement.kind=='put_record' or root and (root.kind=='RelationalQuery' and not root.noprint or
              root.kind=='Procedure' and root.plan.report) then
            call=clean and python.call('queries.append',{call}) or 'queries.append('..call..')'
          end
          lines[#lines+1]=call
        end
      end
      if step.capture_frame then runtime_macros.emit(lines,bundle,step.root,step.capture_frame,clean) end
      if step.order_warning then table.insert(lines,1,step.order_warning) end
      if (clean or notebook) and step.label then table.insert(lines,1,step.label) end
      if step.reads then
        local inputs={}
        for var,read in pairs(step.reads) do
          if not bound_reads[var] or bound_reads[var].name~=read.name then
            inputs[#inputs+1]=var..' = '..read.expr
            bound_reads[var]=read
          end
        end
        table.sort(inputs)
        if #inputs>0 then rendered[#rendered+1]=inputs end
        if step.mutation then
          -- INSERT SELECT may have read the same table it just changed.
          bound_reads={}
        elseif step.target then
          local member=step.target:lower():match('[^.]+$')
          local dynamic_target=step.names and step.names.tables[step.target:lower()]
          for var,read in pairs(bound_reads) do
            if dynamic_target or read.member==member then bound_reads[var]=nil end
          end
        end
      end
      if step.persist and step.builder then step.builder.arguments._sas_cache=true end
      add_step(lines,step,i)
      i=i+1
    end
  end
  sort_notes(#steps)
  invoke_through(#calls)
  -- Planning SQL registers candidate kernels even when the final job calls
  -- a Column helper directly. Register only kernels referenced by the job.
  local functions=bundle.runtime_functions
  if functions and bundle.native_columns then
    local referenced,needed={},{}
    for _,block in ipairs(rendered) do
      for _,line in ipairs(block) do
        for kernel in line:gmatch('sasrt_([%w_]+)') do referenced[kernel]=true end
      end
    end
    for _,name in ipairs(functions) do
      if referenced[name] then needed[#needed+1]=name end
    end
    functions=#needed>0 and needed or nil
  end
  return python.emit(rendered,clean,bundle.macro_capture,profile,bundle.macro_parameters,bundle.macro_helpers,
    functions,bundle.runtime_patterns,bundle.temporary_views,bundle.native_columns,bundle.has_export,bundle.has_mutations,standalone_warnings)
end

local function revision_error(message,span)
  return nil,{{code='DELTA-REVISION',severity='error',span=span,message=message}}
end

-- The final Delta manifest already accounts for in-place SAS steps and
-- native dates. A single revision schema must have unique physical members.
local function revision_targets(manifest)
  local targets,members={},{}
  for _,output in ipairs(manifest.tables) do
    local name=dataset_key(table.concat(output.name_parts,'.'))
    if name:match('^temp%.') then
      return revision_error('TEMP is reserved for temporary data. Use WORK or --spark-schema to map TEMP to WORK')
    end
    if not name:match('^work%.') then
      local member=output.name_parts[#output.name_parts]:lower()
      if members[member] then
        return revision_error('Revision targets '..members[member]..' and '..name..' share a table name')
      end
      members[member]=name
      targets[#targets+1]=output
    end
  end
  if #targets==0 then return revision_error('A revision requires at least one permanent output') end
  return targets
end

function M.emit(ir, ctx)
  if not ir.validated or not ir.authoritative then
    return nil,{{code='SQL-IR',severity='error',message='Emission requires validated IR'}}
  end
  local bundle,diagnostics={statements={} },{}
  local advisories={}
  local python_steps=ctx.options.dialect:lower()=='pyspark' and {}
  local clean=ctx.dialect.name=='pyspark' and ctx.options.spark_code_style=='clean'
  if ctx.dialect.name=='pyspark' and ctx.options.spark_datalines_uri then
    local files,artifacts={},{}
    for _,node in ipairs(ir.nodes) do
      if node.kind=='Values' then
        local file=datalines_csv.build(node,ctx.dialect,ctx.options.spark_datalines_uri)
        artifacts[node.id]=file
        files[#files+1]=file
      end
    end
    if #files>0 then
      local context={}
      for k,v in pairs(ctx) do context[k]=v end
      context.datalines=artifacts
      ctx,bundle.datalines_files=context,files
    end
  end
  local profile=ctx.options.spark_profile
  local revision=ctx.options.table_revision_generator and {pipeline=ctx.options.revision_pipeline}
  if revision then
    if ir.macro_stubs then return revision_error('A revision cannot contain unimplemented macro calls') end
    bundle.requires_python=true
  end
  bundle.native_columns=ctx.options.native_columns
  bundle.step_functions=ctx.options.spark_step_functions
  if ctx.options.spark_notebook then
    -- Report normalized settings separately from the user's CLI arguments.
    local options=ctx.options
    bundle.notebook={steps={},settings={
      fidelity=options.spark_fidelity or 'strict',arithmetic=options.spark_arithmetic or 'strict',
      rounding=options.spark_rounding or 'strict',write_order=options.spark_write_order or 'preserve',
      missing=options.missing_policy,temporal=options.spark_temporal_mode or 'sas',
    }}
  end
  bundle.macro_helpers={}
  ctx.python_helpers=bundle.macro_helpers
  if ir.macro_stubs then
    bundle.macro_stubs=ir.macro_stubs
    bundle.requires_python=true
  end
  local captures
  for _,graph in ipairs(ir.subgraphs) do
    local root=graph.roots[1]
    if root and (root.macro_capture or root.target and root.target.properties and root.target.properties.symputx) then
      captures=true
      break
    end
  end
  if profile=='minio-hive' or profile=='minio-delta' or ctx.options.retain_macros or ir.macro_stubs or captures then
    bundle.macro_parameters=macro_parameters.new()
    bundle.macro_parameters.lets=ir.lets
    if ctx.options.spark_lazy_work then
      bundle.macro_parameters.lazy_work={schema=ctx.options.spark_schema,used={},inputs={},outputs={},reads={},work={},revision=revision}
      -- Bind dataset versions independently of notebook or function layout.
      python.plan_versions(bundle.macro_parameters.lazy_work,ir)
    end
  end
  local manifest_positions,replaced,appended={},{},{}
  local temporal=ctx.options.spark_temporal_mode=='native' and {}
  -- Keep short pipelines inline. Runtime captures and stubs share state in
  -- run() and must stay in their original scope.
  local split_work=bundle.step_functions and ctx.options.spark_lazy_work and #ir.subgraphs>=4 and not captures and not ir.macro_stubs
  -- Capture a version before building expressions that need to outlive
  -- a later destructive catalog change. Track the last such change so
  -- that a read of an already updated version can be protected as well.
  local changes,snapshots={},{}
  local persist=ctx.options.spark_persist_reused and reused_frames(ir,ctx.dialect) or {}
  if ctx.options.spark_lazy_work then
    for index,graph in ipairs(ir.subgraphs) do
      local root=graph.roots[1]
      local p=root and root.kind=='Procedure' and root.plan
      if p and p.kind=='mutation' and p.target and not p.work and p.action~='insert' then
        changes[dataset_key(p.target)]=index
      end
    end
    bundle.macro_parameters.lazy_work.changes=changes
  end
  if ctx.dialect.name=='pyspark' then
    bundle.output_manifest={version=1,dialect='spark',tables={}}
  end
  for index,graph in ipairs(ir.subgraphs) do
    local result,issues,tables
    if ctx.options.spark_lazy_work then bundle.macro_parameters.lazy_work.persist=persist[index] end
    local names=ir.lets and ir.lets.steps[graph.origin.span.let_step]
    if bundle.macro_parameters then bundle.macro_parameters.names=names end
    local root=graph.roots[1]
    local properties=root and root.kind=='Emit' and root.target.properties
    local work_update=properties and properties.work_update
    local defer_write=properties and properties.defer_write
    local in_place=work_update or defer_write or properties and properties.permanent_update
    local symputx=root and root.target and root.target.properties and root.target.properties.symputx
    if root and (root.macro_capture or symputx) then bundle.requires_python,bundle.macro_capture=true,true end
    local export=root and root.kind=='Procedure' and root.plan.kind=='export' and root.plan
    if export and not export.skipped then bundle.requires_python,bundle.has_export=true,true end
    local mutation=root and root.kind=='Procedure' and root.plan.kind=='mutation' and root.plan
    if revision then
      local op=root and (root.input or root)
      if export or mutation or op and op.kind=='Procedure' and op.plan.kind=='append' then
        return revision_error('Revision jobs do not support APPEND, table mutations or file exports',graph.origin.span)
      end
      for _,output in ipairs(graph.output_schemas or {}) do
        if names and names.tables[output.name:lower()] then
          return revision_error('Revision jobs require fixed output table names',graph.origin.span)
        end
      end
    end
    if in_place or mutation then
      bundle.requires_python=true
      -- The macro pass records fixed spellings with a false sentinel.
      -- A runtime override could redirect a write or break a chain of updates.
      for _,template in pairs(names and names.tables or {}) do
        if template then
          return nil,{{code=in_place and 'SEM-OVERWRITE' or 'SEM-MUTATION',severity='error',span=graph.origin.span,
            message=in_place and 'In-place DATA steps require fixed dataset names' or 'Table mutations require fixed dataset names'}}
        end
      end
    end
    if mutation then
      bundle.has_mutations=true
      if mutation.action=='drop' or mutation.action=='rename' or mutation.action=='kill' then
        local key=mutation.target and dataset_key(mutation.target)
        local manifest=bundle.output_manifest.tables
        for i=#manifest,1,-1 do
          local name=dataset_key(table.concat(manifest[i].name_parts,'.'))
          if name==key or (not key and name:match('^work%.')) then
            table.remove(manifest,i)
            manifest_positions[name],replaced[name],appended[name]=nil,nil,nil
          end
        end
        for i,t in ipairs(manifest) do manifest_positions[dataset_key(table.concat(t.name_parts,'.'))]=i end
      end
    end
    local is_sort=root and root.input and root.input.kind=='Sort'
    local procedure=root and root.input and root.input.kind=='Procedure' and root.input.plan
    local analytical=root and root.kind=='Procedure' and root.plan or procedure
    analytical=analytical and analytical.kind=='analytics' and analytical
    if analytical then bundle.requires_python=true end
    local is_append=python_steps and procedure and procedure.kind=='append' and profile~='minio-hive'
      and (ctx.options.spark_fidelity=='idiomatic' or procedure.create or procedure.force or profile=='minio-delta')
    local special_append=is_append and (procedure.create or procedure.force or profile=='minio-delta')
    if special_append then bundle.requires_python=true;bundle.has_mutations=true end
    if is_append and ctx.options.spark_lazy_work and names and names.tables[procedure.target:lower()] then
      return nil,{{code='DELTA-APPEND-DYNAMIC-BASE',severity='error',span=graph.origin.span,
        message='Lazy PROC APPEND requires a fixed BASE dataset name'}}
    end
    if is_append and profile=='minio-delta' then
      local key=dataset_key(procedure.target)
      if not ctx.options.spark_lazy_work or not key:match('^work%.') then
        if replaced[key] then
          return nil,{{code='DELTA-APPEND-BASE-REPLACED',severity='error',span=graph.origin.span,
            message='A replayable Delta PROC APPEND requires a BASE table that the job does not replace'}}
        end
        appended[key]=true
      end
    end
    local emission_context=ctx
    local delta_queries,delta_targets={},{}
    if bundle.output_manifest and graph.output_schemas and #graph.output_schemas>0 then
      local dialect=ctx.dialect
      if profile=='minio-delta' then
        local base=dialect
        dialect={}
        for key,value in pairs(base) do dialect[key]=value end
        dialect.create_table_as=function(target,query,...)
          local ddl,issue=base.create_table_as(target,query,...)
          if ddl then delta_queries[ddl:gsub(';%s*$','')]={target=target,query=query} end
          return ddl,issue
        end
      end
      dialect,tables=spark_output.bind(dialect,graph.output_schemas,clean,ctx.options.spark_fidelity)
      emission_context={}
      for key,value in pairs(ctx) do emission_context[key]=value end
      emission_context.dialect=dialect
      emission_context.stage_step=index
      for _,table_schema in ipairs(tables) do
        local key=dataset_key(table.concat(table_schema.name_parts,'.'))
        if not is_append and not mutation then
          if appended[key] then
            return nil,{{code='DELTA-APPEND-BASE-REPLACED',severity='error',span=graph.origin.span,
              message='A replayable Delta PROC APPEND requires a BASE table that the job does not replace'}}
          end
          replaced[key]=true
        end
        if profile=='minio-delta' then
          local quoted={}
          for i,part in ipairs(table_schema.name_parts) do
            if not part:match('^[a-zA-Z_][a-zA-Z_0-9]*$') then
              return nil,{{code='DELTA-TARGET-NAME',severity='error',span=graph.origin.span,
                message='Delta dataset names require ordinary catalog identifiers'}}
            end
            quoted[i]=dialect.quote_identifier(part)
          end
          delta_targets[table.concat(quoted,'.')]=table.concat(table_schema.name_parts,'.')
        end
        local name=table.concat(table_schema.name_parts,'.'):lower()
        if not name:find('.',1,true) then name='work.'..name end
        local i=manifest_positions[name] or #bundle.output_manifest.tables+1
        bundle.output_manifest.tables[i]=table_schema
        manifest_positions[name]=i
      end
    end
    if is_append and not tables then
      local schema={name_parts={},columns={}}
      for part in procedure.target:gmatch('[^.]+') do
        if profile=='minio-delta' and not part:match('^[a-zA-Z_][a-zA-Z_0-9]*$') then
          return nil,{{code='DELTA-TARGET-NAME',severity='error',span=graph.origin.span,
            message='Delta dataset names require ordinary catalog identifiers'}}
        end
        schema.name_parts[#schema.name_parts+1]=part
      end
      for i,field in ipairs(procedure.fields) do
        local c=field.target
        schema.columns[i]=spark_output.map_column({name=c.name,type=c.type.kind,
          length=c.type.length,semantic_kind=c.type.semantic_kind},ctx.options.spark_fidelity)
      end
      tables={schema}
      emission_context=setmetatable({stage_step=index},{__index=ctx})
    end
    if temporal then
      if emission_context==ctx then emission_context=setmetatable({},{__index=ctx}) end
      emission_context.temporal_sources=calendars.bind(temporal,graph.external_inputs,tables,
        input_relations(graph,ctx.dialect))
    end
    emission_context.requires_column_fold=false
    emission_context.window_usage={}
    emission_context.external_inputs=graph.external_inputs
    emission_context.output_tables=tables
    emission_context.work_update=work_update
    emission_context.defer_write=defer_write
    emission_context.macro_parameters=bundle.macro_parameters
    if graph.sequential_merge or graph.reference_id or (is_sort and root.input.plan.inline_order) then
      -- These operators require native DataFrames. Standalone SQL cannot
      -- reproduce a volatile key or read an ordinal hidden from WORK.
      bundle.requires_python=true
      result,issues={statements={} },{}
    elseif analytical or export or mutation or special_append then
      result,issues={statements={} },{}
    elseif root and root.kind=='Procedure' and root.plan.report then
      result,issues=procedures.emit(root.plan,emission_context)
    elseif graph.source_kind=='data_step' then
      result,issues=data.emit(graph,emission_context)
    elseif is_sort then
      result,issues=sort.emit(root.input.plan,emission_context)
    elseif root and root.input and root.input.kind=='Procedure' then
      result,issues=procedures.emit(root.input.plan,emission_context)
    else
      result,issues=sql.emit({statements=graph.roots},emission_context)
    end
    for _,d in ipairs(issues) do diagnostics[#diagnostics+1]=d end
    if not result then return nil,diagnostics end
    for _,d in ipairs(issues) do
      if d.severity=='error' or d.severity=='fatal' then return nil,diagnostics end
    end
    local function write_query(statement)
      if profile~='minio-delta' then return hive_query(statement) end
      local record=delta_queries[statement:gsub(';%s*$','')]
      if record then return delta_targets[record.target],record.query end
    end
    local group
    if clean and python_steps and not ctx.options.spark_lazy_work and (profile=='minio-hive' or profile=='minio-delta') and #graph.roots==1 and
        #result.statements==1 and type(result.statements[1])=='string' then
      local eligible=sql.group_filter(root,emission_context)
      if eligible then
        local target,query=write_query(result.statements[1])
        if target and query and target:lower():match('[^.]+$')~=eligible.input:match('[^.]+$') then
          local predicate='\nWHERE '..eligible.predicate..'\nGROUP BY '
          local from,to=query:find(predicate,1,true)
          if from and not query:find(predicate,to+1,true) then
            group={target=target,key=eligible.key,parameter=eligible.parameter,predicate=eligible.predicate,
              before=query:sub(1,from)..'WHERE ',after='\nGROUP BY '..query:sub(to+1)}
            if profile=='minio-delta' or bundle.native_columns then
              local plan={}
              for key,value in pairs(root.input.plan) do plan[key]=value end
              group.list=list_macro.candidate(graph,group,plan,emission_context,tables[1])
              local col=plan.where.left.output_name
              if col then
                plan.where=nil
                local filter='F.array_contains(group_values, F.rtrim(F.coalesce(F.col('..
                  python.literal(ctx.dialect.quote_identifier(col))..'), F.lit(""))))'
                local lines,frame=dataframe_query.emit(plan,emission_context,tables[1],{filter=filter})
                if lines then group.dataframe={lines=lines,frame=frame} end
              end
            end
          end
        end
      end
    end
    local first=#bundle.statements+1
    local bound=false
    for _,stmt in ipairs(result.statements) do
      if type(stmt)=='string' then
        if (is_sort or ctx.dialect.name=='pyspark') and not stmt:match(';%s*$') then stmt=stmt..';' end
        stmt={sql=stmt,source_span=graph.origin.span}
      end
      local write=delta_queries[stmt.sql:gsub(';%s*$','')]
      if write and delta_targets[write.target] then
        stmt.write_target=delta_targets[write.target]
        stmt.sql=write.query..";"
      elseif profile=='minio-delta' and tables and not is_append then
        return nil,{{code='DELTA-WRITE-PLAN',severity='error',span=graph.origin.span,
          message='Delta output requires a resolved write target and SELECT query'}}
      end
      if bundle.macro_parameters and stmt.sql:find(':sas_',1,true) then
        local concrete,matched=spark_layout.parameter_defaults(stmt.sql,bundle.macro_parameters.parameters)
        if matched then
          bound=true
          stmt.parameter_sql=clean and spark_layout.format(stmt.sql) or stmt.sql
          stmt.sql=concrete
        end
      end
      if clean then stmt.sql=spark_layout.format(stmt.sql) end
      bundle.statements[#bundle.statements+1]=stmt
    end
    if python_steps then
      if ctx.options.spark_fidelity=='idiomatic' then emission_context.udf_candidates={} end
      local operation=export and 'EXPORT' or root and (root.procedure or root.input and root.input.procedure)
      if root and root.kind=='Procedure' and root.plan.report then operation=root.plan.procedure_name end
      if root and root.input and root.input.kind=='Procedure' then operation=root.input.plan.procedure_name or operation end
      local line=graph.origin.span.start_line
      local label=line and ('# SAS line %d: %s'):format(line,
        graph.source_kind=='data_step' and 'DATA step' or 'PROC '..(operation or 'SQL'):upper())
      if (clean or ctx.options.spark_notebook) and tables and #tables>0 then
        local names={}
        for _,t in ipairs(tables) do names[#names+1]=table.concat(t.name_parts,'.') end
        label=(label or '# SAS step')..' -> '..table.concat(names,', ')
      end
      local inputs=ctx.options.spark_lazy_work and input_relations(graph,ctx.dialect)
      local lazy_reads,builder,output_bindings
      if inputs then
        local bindings=tables
        if mutation and not bindings and mutation.target and mutation.action~='drop' then
          bindings={{name_parts={mutation.to or mutation.target}}}
        end
        local lazy=bundle.macro_parameters.lazy_work
        if ir.macro_stubs and graph.origin.span.stub_through~=lazy.stub_through then
          lazy.inputs={}
          lazy.stub_through=graph.origin.span.stub_through
        end
        output_bindings=python.bind_inputs(bundle.macro_parameters,inputs,bindings,graph.external_inputs)
        if split_work and tables and not (is_append or mutation or analytical or export) then
          builder=python.work_builder(bundle.macro_parameters,tables,inputs)
          emission_context.builder=builder
        end
        -- A preceding macro may prepare the source table. Keep reads at
        -- the consuming step instead of moving them above that call.
        if ir.macro_stubs then lazy_reads,lazy.reads=lazy.reads,{} end
        -- JobIO pins external catalog reads (including runtime aliases).
        -- An earlier mutation can also have bound a new catalog frame.
        local pins={}
        for key,var in pairs(lazy.sources) do
          if lazy.outputs[key]==var and (changes[key] or 0)>index and not snapshots[var] then
            pins[#pins+1]=var..' = tables.snapshot('..var..')'
            snapshots[var]=true
          end
        end
        if #pins>0 then
          table.sort(pins)
          lazy_reads=lazy_reads or {}
          for _,pin in ipairs(pins) do lazy_reads[#lazy_reads+1]=pin end
        end
        for _,output in ipairs(bindings or {}) do
          local var=lazy.outputs[dataset_key(table.concat(output.name_parts,'.'))]
          if var then snapshots[var]=nil end
        end
      end
      local native,frame,target,reads,unused_count,capture_frame
      local clean_delta=clean and profile=='minio-delta' and not ctx.options.spark_lazy_work
      local delta_builder=clean_delta and bundle.step_functions
      local columns=clean_delta or bundle.native_columns
      if analytical then
        bundle.analytical_imports=bundle.analytical_imports or {}
        native=require('sas2pyspark.transpilers.analytics').emit(analytical,emission_context,
          tables and tables[1],bundle.analytical_imports)
      elseif mutation then
        label=('# SAS line %s: PROC %s %s'):format(line or '?',mutation.procedure_name,mutation.action:upper())
        native,reads=require('sas2pyspark.transpilers.mutations').emit(mutation,emission_context,index)
        if not native then
          return nil,{{code='SEM-MUTATION',severity='error',span=graph.origin.span,
            message='Mutation requires supported PySpark column expressions and queries'}}
        end
      elseif export and export.skipped then
        native={'pass'} -- A Delta step builder needs a body after its warning comment.
      elseif export then
        native=procedures.export_dataframe(export,emission_context)
        if not native then
          return nil,{{code='SEM-EXPORT',severity='error',span=graph.origin.span,
            message='Unsupported export filter. Use a preceding DATA step.'}}
        end
      elseif is_append then
        local frame,quoted=procedures.append_dataframe(procedure,emission_context,tables[1])
        native={'append_rows = '..frame,
          python.append(emission_context,'append_rows',procedure.target,quoted,tables[1],procedure.create,procedure.external)}
      elseif symputx then
        local columns={}
        for i,c in ipairs(root.input.columns) do
          columns[i]={name=c.name,spark_type=c.type.kind=='character' and 'STRING' or 'DOUBLE'}
        end
        if ctx.options.spark_fidelity=='idiomatic' then
          native,capture_frame=data.dataframe(graph,emission_context,{{columns=columns}})
          if native then native[#native]=nil end -- Capture the frame instead of returning a PUT result.
        end
      elseif graph.source_kind=='data_step' and root and root.target.properties and root.target.properties.put_record
          and ctx.options.spark_fidelity=='idiomatic' then
        native=data.dataframe(graph,emission_context,{{columns={{name='line',spark_type='STRING'}}}})
      elseif graph.source_kind=='data_step' and not graph.hash_lookup and tables and (not bound or columns) then
        if ctx.options.spark_fidelity=='idiomatic' and not ctx.options.spark_stage_run_id and
            ctx.options.spark_output_policy~='replace' then
          native=not ctx.options.spark_lazy_work and list_macro.stack(graph,bundle,tables,emission_context)
          if not native then
            native,unused_count=require('sas2pyspark.transpilers.idiomatic').emit(graph,emission_context,tables)
          end
        end
        if not native then
          native,frame=data.dataframe(graph,(columns or names or in_place) and emission_context or ctx,tables)
          if delta_builder and native and frame then
            native[#native]=nil
            target=root.target.name
          else frame=nil end
        end
      elseif columns and root and ctx.options.spark_output_policy~='replace' then
        local query=root.kind=='RelationalQuery' and root or root.input
        local write_ctx
        if query and query.kind=='Procedure' and ctx.options.spark_fidelity=='idiomatic' and tables then
          native,frame,write_ctx=procedures.dataframe(query.plan,emission_context,tables[1])
        elseif query and query.kind=='RelationalQuery' then
          local query_ctx=emission_context
          if temporal and not root.macro_capture and (query.plan.kind=='select' or query.plan.kind=='set_operation') then
            query_ctx=setmetatable({native_temporal=true},{__index=emission_context})
          end
          native,frame,reads=dataframe_query.emit(query.plan,query_ctx,tables and tables[1])
        end
        if native then
          if root.kind=='Emit' then
            target=table.concat(tables[1].name_parts,'.')
            if not delta_builder then
              local parts={}
              for i,part in ipairs(tables[1].name_parts) do parts[i]=ctx.dialect.quote_identifier(part) end
              native[#native+1]=python.write(write_ctx or emission_context,frame,target,table.concat(parts,'.'))
            end
          elseif root.macro_capture then
            capture_frame=frame
          elseif not root.noprint then
            native[#native+1]='queries.append('..frame..')'
          end
        end
      end
      if graph.reference_id and not native then
        return nil,{{code='SEM-REFERENCE-ID',severity='error',span=graph.origin.span,
          message='Generate the reference key in a separate native PySpark DATA step.'}}
      end
      if graph.sequential_merge and not native then
        return nil,{{code='SEM-MERGE-NATIVE',severity='error',span=graph.origin.span,
          message='Sequential MERGE requires a native PySpark plan. Split subsequent operations into a separate DATA step.'}}
      end
      if not native and clean and not ctx.options.spark_lazy_work and (profile=='minio-hive' or profile=='minio-delta') and graph.source_kind=='data_step' and #graph.roots>1 and
          bundle.macro_parameters and not ctx.options.spark_stage_run_id then
        local staged={}
        for key,value in pairs(emission_context) do staged[key]=value end
        staged.python_stage_name='__sas_clean_input_'..index
        local alternative=data.emit(graph,staged)
        if alternative then
          native=shared_step(alternative,bundle,profile,write_query)
          if native then
            bundle.macro_parameters.needs_date_components=true
            -- This native wrapper executes the shared Spark SQL stage.
            emission_context.window_usage.shared_sql=true
          end
        end
      end
      if is_sort and ctx.options.spark_output_policy~='replace' then
        local sort_ctx=emission_context
        if temporal and ctx.options.spark_native_inputs and ctx.options.spark_lazy_work then
          sort_ctx=setmetatable({native_temporal=true},{__index=emission_context})
        end
        native=sort.key_dataframe(root.input.plan,sort_ctx,tables)
      end
      if is_sort and not native and root.input.plan.dupout then
        if profile=='minio-delta' or profile=='minio-hive' or ctx.options.spark_output_policy~='replace' then
          native=sort.split_dataframe(root.input.plan,result.ranked,tables,emission_context,inputs)
          if builder then builder.arguments.spark=true end
        end
      elseif (bundle.macro_parameters or bundle.native_columns and ctx.options.spark_output_policy~='replace') and is_sort and not native and (graph.origin.span.macro_call or columns) and tables then
        local helper,name
        native,helper,name=sort.macro_dataframe(root.input.plan,
          graph.origin.span.macro_call or 'sort_'..index,tables[1],ctx.options.spark_lazy_work and emission_context or ctx)
        if helper then
          bundle.macro_helpers=bundle.macro_helpers or {}
          bundle.macro_helpers[name]=helper
        end
      end
      if emission_context.requires_column_fold and (not native or table.concat(native,'\n'):find('F.expr(',1,true)) then
        return nil,{{code='SPARK-DO-UDF',severity='error',span=graph.origin.span,
          message='Counted DO requires a complete native DataFrame fold for these functions'}}
      end
      -- A failed DataFrame attempt may have registered names before falling
      -- back to static SQL. Do not expose a partial override across steps.
      if names and not native then
        local state=bundle.macro_parameters
        state.fixed_names=state.fixed_names or {}
        for _,templates in pairs(names) do
          for _,parts in pairs(templates) do
            if parts then
              for i=2,#parts,2 do state.fixed_names['sas_'..parts[i]]=true end
            end
          end
        end
      end
      if native and graph.count_sources and not unused_count then
        local counts,uses={},{}
        for _,name in ipairs(graph.count_sources) do
          local parts={}
          for part in name:gmatch('[^.]+') do parts[#parts+1]=ctx.dialect.quote_identifier(part) end
          local frame=python.input(emission_context,name,table.concat(parts,'.'))
          if not uses[frame] then counts[#counts+1]=frame end
          uses[frame]=(uses[frame] or 0)+1
        end
        for i,frame in ipairs(counts) do
          counts[i]=frame..'.count()'..(uses[frame]>1 and ' * '..uses[frame] or '')
        end
        table.insert(native,1,'_sas_set_count = '..table.concat(counts,' + '))
      end
      local warnings={}
      if is_sort then warnings[1]=sort.order_warning(root.input.plan,line) end
      local function advisory(code,message,location)
        message=message:gsub('[%c]',' ')
        -- A single PROC can emit several outputs. Annotate each plan, but
        -- report a given advisory only once at the same source location.
        local span=type(location)=='table' and location or graph.origin.span
        local key=table.concat({code,span.start_line,span.start_col,message},':')
        if not advisories[key] then
          diagnostics[#diagnostics+1]={code=code,severity='warning',message=message,span=span}
          advisories[key]=true
        end
        warnings[#warnings+1]='# WARNING '..code..' '..message
      end
      local query=root and (root.kind=='RelationalQuery' and root or root.input)
      local sql_plan=query and query.kind=='RelationalQuery' and query.plan
      if ctx.options.spark_write_order=='skip' then
        local keys
        if is_sort and not root.input.plan.output_order_contract then
          local terms={}
          for i,key in ipairs(root.input.plan.by) do terms[i]=key.column.raw..' '..key.direction end
          keys=table.concat(terms,', ')
        elseif native and sql_plan and root.kind=='Emit' then
          keys=sql_plan.requested_order
        end
        if keys then
          advisory('SAS-WRITE-ORDER','Skipped final ORDER BY '..keys..' for '..table.concat(tables[1].name_parts,'.')..
            '. Recompile with --spark-write-order preserve to sort the output DataFrame. Sort again when reading stored tables.')
        end
      end
      -- Only the selected rendering matters. SQL emitted while trying the
      -- native path may still contain a global window later made local.
      local usage=emission_context.window_usage
      if not native or usage.shared_sql then
        usage={}
        for i=first,#bundle.statements do
          if spark_layout.global_window(bundle.statements[i].sql) then usage.single=true;break end
        end
      elseif procedure and procedure.kind=='rank' and #procedure.by==0 then
        usage[ctx.options.spark_window_strategy or 'auto']=true
      elseif procedure and procedure.kind=='freq' and #procedure.by==0 then
        usage.single=true
      end
      if usage.single then
        advisory('SAS-WINDOW-001','A global window can move all rows to one partition. Check the Spark plan for large inputs.',usage.single)
      elseif usage.auto then
        advisory('SAS-WINDOW-001','Automatic window planning may use a single partition. Use --spark-window-strategy distributed to force distributed execution.',usage.auto)
      end
      for code,messages in pairs(graph.warnings or {}) do
        for _,message in ipairs(type(messages)=='table' and messages or {messages}) do
          warnings[#warnings+1]='# WARNING '..code..' '..message:gsub('[\r\n]',' ')
        end
      end
      if emission_context.udf_candidates then
        -- Discard candidates from abandoned emission paths and pruned assignments.
        local code=table.concat(native or {},'\n')..'\n'..(frame or '')
        local used={}
        for kernel,id in pairs(emission_context.udf_candidates) do
          if code:find('SAS.'..kernel..'(',1,true) or code:find('sasrt_'..kernel,1,true) then used[id]=true end
        end
        if not native then
          for j=first,#bundle.statements do
            for kernel in bundle.statements[j].sql:gmatch('sasrt_([%w_]+)%(') do used[kernel:upper()]=true end
          end
        end
        local ids={}
        for id in pairs(used) do ids[#ids+1]=id end
        table.sort(ids)
        if #ids>0 then
          warnings[#warnings+1]='# WARNING SAS-UDF-001 Python UDF execution possible for '..table.concat(ids,', ')..
            '. Review the Spark physical plan for high-volume inputs.'
        end
      end
      table.sort(warnings)
      -- A stub can have side effects. Do not combine macro-generated
      -- operations across a call whose implementation is still unknown.
      if ir.macro_stubs then group=nil end
      local sql_frames
      if temporal and not native then
        -- SQL fallback evaluates SAS arithmetic in numeric units. Bind only
        -- temporal sources to adapted DataFrames at this statement.
        inputs=inputs or {}
        for relation,name in pairs(input_relations(graph,ctx.dialect)) do
          local fields=emission_context.temporal_sources[dataset_key(name)]
          if fields then
            sql_frames=sql_frames or {}
            local var=inputs[relation] or ('temporal_'..name:lower():gsub('[^%w_]','_'))
            inputs[relation]=var
            sql_frames[var]=python.input(emission_context,name,relation)
          end
        end
      end
      if ctx.options.spark_notebook and label then
        -- Several statements and macro expansions can share a source line.
        -- Pass an occurrence ID through the Python label, including builders.
        local facts=require('sas2pyspark.notebook_steps').describe(graph,index,tables,output_bindings,defer_write)
        table.insert(bundle.notebook.steps,facts)
        label=label..(' [step %d]'):format(index)
      end
      python_steps[index]={first=first,last=#bundle.statements,root=root,label=label,names=names,work_update=work_update,defer_write=defer_write,
        output_bindings=output_bindings,
        stub_through=graph.origin.span.stub_through,lazy_reads=lazy_reads,capture_frame=capture_frame,symputx=symputx,
        order_warning=#warnings>0 and table.concat(warnings,'\n'),
        native=native,group=group,frame=frame,target=target,reads=reads,inputs=inputs,mutation=mutation,builder=builder,
        persist=persist[index],output_tables=tables,temporal_sources=emission_context.temporal_sources,sql_frames=sql_frames,ntz=calendars.ntz(ctx)}
    end
  end
  local used={}
  for name in pairs(ctx.dialect.runtime_functions or {}) do used[#used+1]=name end
  table.sort(used)
  if #used>0 then bundle.runtime_functions=used end
  local patterns=ctx.dialect.runtime_patterns
  if patterns and #patterns>0 then bundle.runtime_patterns=patterns end
  if python_steps then
    local lazy=bundle.macro_parameters and bundle.macro_parameters.lazy_work
    if temporal or lazy then
      bundle.output_manifest=spark_output.delta_manifest(bundle.output_manifest,ctx.options.spark_temporal_mode=='native',calendars.ntz(ctx))
    end
    if revision then
      local outputs,issues=revision_targets(bundle.output_manifest)
      if not outputs then return nil,issues end
      revision.outputs=outputs
    end
    if lazy then
      if ctx.options.spark_work_format~='sas' then lazy.trim_work=bundle.output_manifest.tables end
    end
    local standalone=ctx.options.standalone and require('sas2pyspark.transpilers.standalone')
    bundle.python=emit_python(python_steps,bundle,clean,profile,standalone and standalone.warnings(ir),
      ir.logical_sorts,ctx.options.spark_notebook)
    if revision and lazy.dynamic then return revision_error('Revision jobs require fixed output table names') end
    if bundle.analytical_imports then
      local imports={}
      for statement in pairs(bundle.analytical_imports) do imports[#imports+1]=statement end
      table.sort(imports)
      bundle.python=table.concat(imports,'\n')..'\n'..bundle.python
    end
    if standalone then
      local job,issue=standalone.inline(bundle.python)
      if not job then return nil,{{code='PY-STANDALONE',severity='error',message=issue}} end
      bundle.python=job
    end
  end
  return bundle,diagnostics
end
return M
