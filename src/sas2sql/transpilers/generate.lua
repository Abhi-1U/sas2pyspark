local data = require('sas2sql.transpilers.datastep')
local sql = require('sas2sql.transpilers.procsql')
local sort = require('sas2sql.transpilers.proc_sort')
local procedures = require('sas2sql.transpilers.procedures')
local spark_output = require('sas2sql.dialects.spark_output')
local python = require('sas2sql.transpilers.python')
local spark_layout = require('sas2sql.transpilers.spark_layout')
local datalines_csv = require('sas2sql.transpilers.datalines_csv')
local macro_parameters=require('sas2sql.transpilers.macro_parameters')
local M = {}

local function postprocess(bundle,ctx,diagnostics)
  local original=bundle.statements
  local input={}
  for i,statement in ipairs(original) do input[i]=statement.sql end
  local replacements,notes=ctx.options.sql_postprocess(input,ctx.options.dialect:lower())
  assert(type(replacements)=='table' and #replacements==#original,
    'SQL post-processor must return one replacement per statement')
  bundle.raw_statements,bundle.statements=original,{}
  for i,statement in ipairs(original) do
    local sql_text=replacements[i]
    assert(type(sql_text)=='string' and sql_text:find('%S'),
      'SQL post-processor must return nonempty SQL for each statement')
    if ctx.dialect.name=='pyspark' and ctx.options.spark_code_style=='clean' and sql_text~=statement.sql then
      sql_text=spark_layout.format(sql_text)
    end
    local output={}
    for field,value in pairs(statement) do output[field]=value end
    output.sql=sql_text
    bundle.statements[i]=output
    if notes and notes[i] then
      diagnostics[#diagnostics+1]={code='SQL-POSTPROCESS-SKIP',severity='info',
        span=statement.source_span,message=('Statement %d. %s'):format(i,notes[i])}
    end
  end
end

local function emit_python(steps,bundle,clean,profile)
  local rendered={}
  for i,step in ipairs(steps) do
    local lines=step.native or {}
    if not step.native then
      for index=step.first,step.last do
        local statement=bundle.statements[index]
        local source=statement.parameter_sql or statement.sql
        local target,query
        if statement.write_target then
          target=statement.write_target
        elseif profile=='minio-hive' and step.root and step.root.kind~='RelationalQuery' then
          target,query=source:match('^CREATE%s+TABLE%s+(.-)%s+USING%s+PARQUET%s+AS%s+(.-);?%s*$')
          assert(target,'Expected generated Parquet table query')
          source=query
        end
        local argument=python.sql_string(source,clean,true)
        local args={argument}
        if statement.parameter_sql then
          args[2]='args=sql_parameters'
        end
        local call=python.call('spark.sql',args)
        if not clean and #args==1 then call='spark.sql('..argument..')' end
        local root=step.root
        if target then
          local name=statement.write_target or target:gsub("`","")
          local frame='df_'..name:lower():gsub('[^%w_]','_')..'_result'
          lines[#lines+1]=frame..' = '..call
          call=python.output_call(profile,frame,name)
        elseif root and root.macro_capture then
          call='macro_values['..root.macro_capture..'] = numeric_sql('..call..'.first()[0])'
        elseif root and root.kind=='RelationalQuery' and not root.noprint then
          call=clean and python.call('queries.append',{call}) or 'queries.append('..call..')'
        end
        lines[#lines+1]=call
      end
    end
    if clean and step.label then table.insert(lines,1,step.label) end
    rendered[i]=lines
  end
  return python.emit(rendered,clean,bundle.requires_python,profile,bundle.macro_parameters,bundle.macro_helpers,bundle.runtime_functions,bundle.runtime_patterns)
end

function M.emit(ir, ctx)
  if not ir.validated or not ir.authoritative then
    return nil,{{code='SQL-IR',severity='error',message='Emission requires validated IR'}}
  end
  local bundle,diagnostics={statements={} },{}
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
  if profile=='minio-hive' or profile=='minio-delta' then
    bundle.macro_parameters=macro_parameters.new()
  end
  local manifest_positions={}
  if ctx.dialect.name=='pyspark' then
    bundle.output_manifest={version=1,dialect='spark',tables={}}
  end
  for index,graph in ipairs(ir.subgraphs) do
    local result,issues,tables
    local root=graph.roots[1]
    if root and root.macro_capture then bundle.requires_python=true end
    local is_sort=root and root.input and root.input.kind=='Sort'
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
      dialect,tables=spark_output.bind(dialect,graph.output_schemas,clean)
      emission_context={}
      for key,value in pairs(ctx) do emission_context[key]=value end
      emission_context.dialect=dialect
      emission_context.stage_step=index
      for _,table_schema in ipairs(tables) do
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
    emission_context.macro_parameters=bundle.macro_parameters
    if graph.source_kind=='data_step' then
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
      elseif profile=='minio-delta' and tables then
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
      local operation=root and (root.procedure or root.input and root.input.procedure)
      local line=graph.origin.span.start_line
      local label=line and ('# SAS line %d: %s'):format(line,
        graph.source_kind=='data_step' and 'DATA step' or 'PROC '..(operation or 'SQL'):upper())
      local native=not bound and graph.source_kind=='data_step' and tables and data.dataframe(graph,ctx,tables)
      if bundle.macro_parameters and is_sort and graph.origin.span.macro_call and tables then
        local helper,name
        native,helper,name=sort.macro_dataframe(root.input.plan,graph.origin.span.macro_call,tables[1],ctx)
        if helper then
          bundle.macro_helpers=bundle.macro_helpers or {}
          bundle.macro_helpers[name]=helper
        end
      end
      python_steps[index]={first=first,last=#bundle.statements,root=root,label=label,
        native=native}
    end
  end
  if ctx.options.sql_postprocess then
    postprocess(bundle,ctx,diagnostics)
    local templates,indices={statements={}},{}
    for index,stmt in ipairs(bundle.statements) do
      if stmt.parameter_sql then
        templates.statements[#indices+1]={sql=stmt.parameter_sql,source_span=stmt.source_span}
        indices[#indices+1]=index
      end
    end
    if #indices>0 then
      postprocess(templates,ctx,{})
      for i,index in ipairs(indices) do bundle.statements[index].parameter_sql=templates.statements[i].sql end
    end
  end
  local used={}
  for name in pairs(ctx.dialect.runtime_functions or {}) do used[#used+1]=name end
  table.sort(used)
  if #used>0 then bundle.runtime_functions=used end
  local patterns=ctx.dialect.runtime_patterns
  if patterns and #patterns>0 then bundle.runtime_patterns=patterns end
  if python_steps then bundle.python=emit_python(python_steps,bundle,clean,profile) end
  return bundle,diagnostics
end
return M
