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
local M = {}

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

local function variable(state,key)
  local base='df_'..key:gsub('[^%w_]','_')
  local var,i=base,1
  while state.used[var] do i=i+1;var=base..'_'..i end
  state.used[var]=true
  return var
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
        var=variable(state,key)
        state.inputs[argument]=var
        state.reads[#state.reads+1]=var..' = '..declared_input('io.read('..argument..')',name,schemas)
      end
    end
    state.sources[key]=var
    relations[relation]=var
  end
  for _,output in ipairs(tables or {}) do
    local key=dataset_key(table.concat(output.name_parts,'.'))
    state.outputs[key]=state.outputs[key] or variable(state,key)
  end
end

function M.input(ctx,name,quoted)
  if ctx.options.spark_lazy_work then
    return assert(ctx.macro_parameters.lazy_work.sources[dataset_key(name)],'Missing input '..name)
  end
  local frame='spark.table('..M.identifier(ctx.macro_parameters,'tables',name,quoted)..')'
  return declared_input(frame,name,ctx.external_inputs,name:match('[^.]+$'))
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
  for _,c in ipairs(scan.columns) do
    local kind=output.temporal_kind(c.type.semantic_kind,c.attributes or {},ctx.options.spark_fidelity)
    if c.type.kind=='numeric' and (c.date_input or kind=='date' and not options.align_dates) then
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
      local test=expressions.predicate(slice.condition,ctx,function(c) return refs[c.version_id] end)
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

function M.output_call(profile,frame,name,macros,work_update)
  local args={frame,M.identifier(macros,'tables',name)}
  if macros and macros.lazy_work then
    local state=macros.lazy_work
    local key=dataset_key(name)
    local var=assert(state.outputs[key],'Missing output '..name)
    local assignment=var..' = '..frame
    local dynamic=macros.names and macros.names.tables[name:lower()]
    if not dynamic and not key:find('.',1,true) then
      state.work[key]=var
      return assignment
    end
    if dynamic then state.dynamic=true end
    return assignment..'\n'..M.call('io.write',{var,args[2]})
  end
  if profile=='minio-delta' then
    args[3]='mode="replace"'
    if work_update then args[4]='allow_work_additions=True' end
    return M.call('sas.write',args)
  end
  args[3]='layouts'
  return M.call('write_output',args)
end

function M.write(ctx,frame,name,quoted)
  local profile=ctx.options.spark_profile
  if profile=='minio-delta' or profile=='minio-hive' then
    return M.output_call(profile,frame,name,ctx.macro_parameters,ctx.work_update)
  end
  return frame..'.write.format('..M.literal(ctx.options.spark_table_provider or 'parquet')..
    ').mode("error").saveAsTable('..M.identifier(ctx.macro_parameters,'tables',name,quoted)..')'
end

function M.append(ctx,frame,name,quoted,schema,create,external)
  local macros=ctx.macro_parameters
  local lazy=macros and macros.lazy_work
  local key=dataset_key(name)
  if lazy and not key:find('.',1,true) then
    if external then
      return M.output_call('minio-delta',M.call('io.append_work',{M.literal(key),frame}),name,macros)
    end
    if create then return M.output_call('minio-delta',frame,name,macros) end
    local base=assert(lazy.sources[key],'Missing PROC APPEND BASE input')
    local columns={}
    for i,output in ipairs(schema.columns) do
      local quoted=ctx.dialect.quote_identifier(output.name)
      columns[i]='F.col('..M.literal(quoted)..').cast('..M.literal(output.spark_type:lower())..
        ').alias('..M.literal(output.name)..')'
    end
    return M.output_call('minio-delta',M.call(M.call(base..'.select',columns)..'.unionByName',{frame}),name,macros)
  end
  local target=M.identifier(macros,'tables',name,lazy and key or name)
  if ctx.options.spark_profile=='minio-delta' then
    macros.append_runtime=true
    local transaction='append_run_id + ":'..ctx.stage_step..'"'
    local args={frame,target, 'txn_id='..transaction}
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

function M.emit(steps,clean,runtime,profile,macros,helpers,functions,patterns,temporary_views,native_columns,has_export,has_mutations,standalone_warnings)
  local lazy=macros and macros.lazy_work
  local deployment=profile=='minio-hive' or profile=='minio-delta'
  local delta=profile=='minio-delta'
  local lines={'from pyspark.sql import functions as F', '', '',
    'def run(spark):', '    """Execute the SAS program and return query DataFrames in order."""',
    '    queries = []'}
  local parameters=macros and require('sas2pyspark.transpilers.macro_parameters').describe(macros) or {}
  local defaults,signature,checks,dependent={},{},{},{}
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
    lines={([=[from pyspark.sql import Window, functions as F
from sas_runtime import create_delta_session as create_session
from sas_runtime import functions as SAS
from sas_runtime.session import JobIO]=])..(block~='' and '\n\n'..block:gsub('\n+$','') or ''),
      '', '', '    """Build lazy WORK DataFrames and return (work, query_results)."""',
      '    io = JobIO(spark, inputs, outputs, partitions'..
        (lazy.schema and ', schema='..M.literal(lazy.schema) or '')..')', '    queries = []'}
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
    local args='spark, inputs=None, outputs=None, partitions=None'
    if #signature>0 then args='\n    '..args..',\n    *,\n    '..table.concat(signature,',\n    ')..',\n' end
    lines[3]='def run('..args..'):'
  end
  if clean and deployment then lines[3]='# %% SAS job\n'..lines[3] end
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
  for i,step in ipairs(steps) do
    if clean and i>1 then lines[#lines+1]='' end
    for _,line in ipairs(step) do lines[#lines+1]=indent(line,4) end
  end
  if lazy then
    local results={}
    for key,var in pairs(lazy.work) do results[#results+1]=M.literal(key)..': '..var end
    table.sort(results)
    if lazy.dynamic then results[#results+1]='**io.work' end
    local items=table.concat(results,', ')
    if #items>70 then items='\n        '..table.concat(results,',\n        ')..',\n    ' end
    lines[#lines+1]='    return {'..items..'}, queries'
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
      lines[#lines+1]='    parser = argparse.ArgumentParser(description="Run the generated SAS job")'
      if lazy then
        lines[#lines+1]='    parser.add_argument("--inputs", type=json.loads, help="JSON mapping of SAS inputs to Delta tables")'
        lines[#lines+1]='    parser.add_argument("--outputs", type=json.loads, help="JSON mapping of permanent outputs to Delta tables")'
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
    lines[#lines+1]='        run('..arguments..')'
    lines[#lines+1]='    finally:'
    lines[#lines+1]='        session.stop()'
  end
  return table.concat(lines,'\n')..'\n'
end

return M
