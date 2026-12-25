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

--- Bridge the source AST to the resolved step contract consumed by ir.lowering.
local symbols = require('sas2pyspark.semantic.symbols')
local verify_schema = require('sas2pyspark.schema').verify
local validate = require('sas2pyspark.semantic.validation').validate_program
local M = {}
local numeric = {kind='numeric'}
local automatic_n = '\0_N_'
local descriptor_scope = '\0DESCRIPTORS'
local array_scope = '\0ARRAYS'
local boolean = {kind='boolean'}
local temporal = require('sas2pyspark.dialects.spark_temporal')
local character = require('sas2pyspark.dialects.spark_character')
local row_functions = require('sas2pyspark.dialects.spark_row_functions')
local spark_formats = require('sas2pyspark.dialects.spark_formats')
local spark_output = require('sas2pyspark.dialects.spark_output')
local procedures = require('sas2pyspark.semantic.procedures')
local inline_data = require('sas2pyspark.semantic.inline_data')
local literals = require('sas2pyspark.lexer.literals')
local numeric_functions = require('sas2pyspark.functions.numeric')
local arrays = require('sas2pyspark.semantic.arrays')
local retained_state = require('sas2pyspark.semantic.retained_state')
local sql_stages = require('sas2pyspark.semantic.sql_stages')
local assignment_types = require('sas2pyspark.semantic.assignment_types')
local spark_numeric = require('sas2pyspark.dialects.spark_numeric')
local spark_runtime = require('sas2pyspark.dialects.spark_runtime')
local spark_scalar_functions = {INT=true,MISSING=true,ROUND=true}
for name in pairs(spark_numeric.functions) do spark_scalar_functions[name]=true end
local function spark(ctx)
  local name=ctx.options.dialect:lower()
  return name=='spark' or name=='pyspark'
end
local comparisons = {eq='=', ne='^=', lt='<', le='<=', gt='>', ge='>=',
  ['=']='=', ['^=']='^=', ['~=']='^=', ['<']='<', ['>']='>', ['<=']='<=', ['>=']='>='}
local arithmetic = {['+']=true, ['-']=true, ['*']=true, ['/']=true}

-- Abort just the current step. The public boundary collects source diagnostics
-- and rethrows implementation errors, keeping the two distinguishable.
local function reject(node, code, message)
  error({source_error=true, severity='error', code=code, message=message,
    span=node.span, hints={}, notes={}}, 0)
end
local function spelling(id, opts)
  local resolved = symbols.identifier(id.raw)
  return opts.preserve_source_names and resolved.value or resolved.key
end
local function with_format(attributes,format)
  if format==nil then return attributes end
  local result={}
  for key,value in pairs(attributes or {}) do result[key]=value end
  result.format=format or nil
  return result
end
local function with_informat(attributes,informat)
  if informat==nil then return attributes end
  local result={}
  for key,value in pairs(attributes or {}) do result[key]=value end
  result.informat=informat or nil
  return result
end

-- Calendar columns are numeric in the SAS type system. Annotate the type
-- before resolving expressions so native Spark projections can distinguish
-- days and seconds from counts, even after aliases discard the descriptor.
local function calendar_type(typ,attributes,ctx)
  if ctx.options.spark_temporal_mode~='native' or typ.kind~='numeric' or typ.semantic_kind then return typ end
  local kind=spark_output.temporal_kind(nil,attributes or {},ctx.options.spark_fidelity)
  if kind=='date' or kind=='datetime' then
    return {kind='numeric',length=typ.length,semantic_kind=kind,representation='sas'}
  end
  return typ
end

-- Only physical input fields have a private binding here. Never attach a
-- guessed unit to the shared numeric type used by literals and arithmetic.
local function calendar_input(ctx,typ,kind,node)
  local field=ctx.calendar_fields and ctx.calendar_fields[typ]
  if not field or kind~='date' and kind~='datetime' then return end
  if typ.semantic_kind and typ.semantic_kind~=kind then
    reject(node,'SEM-TEMPORAL-CONFLICT',field.dataset..'.'..field.name..
      ' is used as both a SAS date (days) and datetime (seconds). Use DATEPART or DHMS to convert explicitly.')
  end
  typ.semantic_kind,typ.representation=kind,'sas'
  field.names.temporal=field.names.temporal or {}
  field.names.temporal[field.name]=kind
  for _,output in ipairs(field.projections or {}) do output.semantic_kind=kind end
  field.projections=nil
  -- A later YEAR/DATEPART call on a merged field can establish its unit
  -- after the input descriptors have already been read. Resolve each
  -- connected set once. Clear the links first to avoid cycles.
  local peers=field.peers
  if peers then
    for other in pairs(peers) do ctx.calendar_fields[other].peers=nil end
    for other in pairs(peers) do
      if other~=typ then calendar_input(ctx,other,kind,node) end
    end
  end
end

-- Inputs sharing a SAS numeric slot must agree on its units before Spark
-- compares or combines them. Only private source types may be annotated.
local function calendar_peers(ctx,left,right,node)
  if not ctx.calendar_fields or left.kind~='numeric' or right.kind~='numeric' then return end
  local a,b=left.semantic_kind,right.semantic_kind
  if a=='date' or a=='datetime' or b=='date' or b=='datetime' then
    if a and b and a~=b then
      reject(node,'SEM-TEMPORAL-CONFLICT','Cannot combine '..a..' and '..b..
        ' values in one column. Use matching units or convert explicitly before combining inputs.')
    end
    if not a then calendar_input(ctx,left,b,node) end
    if not b then calendar_input(ctx,right,a,node) end
    return a or b
  end
  local x,y=ctx.calendar_fields[left],ctx.calendar_fields[right]
  if a or b or not x or not y or x==y then return end
  local peers=x.peers or {[left]=true}
  x.peers=peers
  if y.peers~=peers then
    for other in pairs(y.peers or {[right]=true}) do
      peers[other]=true
      ctx.calendar_fields[other].peers=peers
    end
  end
end

-- When stacking a derived numeric column with an untyped physical input,
-- preserve the input binding for units inferred downstream. Keep the
-- shared type of the numeric producer unchanged.
local function stacked_type(ctx,left,right,node)
  local unit=calendar_peers(ctx,left,right,node)
  if left.semantic_kind or ctx.calendar_fields[left] then return left end
  if ctx.calendar_fields[right] then return right end
  if unit then return {kind='numeric',length=left.length,semantic_kind=unit,representation='sas'} end
  return left
end

-- Copies and extrema retain calendar units even when the source's only
-- date marker is a FORMAT or INFORMAT. Other arithmetic still yields numbers.
local function copied_type(typ,attributes,ctx)
  if ctx.options.spark_lazy_work and attributes and typ.kind=='numeric' and not typ.semantic_kind
      and spark_output.temporal_kind(nil,attributes,ctx.options.spark_fidelity)=='date' then
    return {kind='numeric',length=typ.length,semantic_kind='date',representation='sas'}
  end
  return typ
end
local function dataset(node, ctx, allow_options)
  if not allow_options and #(node.options or node.dataset_options or {}) > 0 then
    reject(node,'SEM-DATASET-OPTION','Dataset options need a resolved input or output projection')
  end
  local names = {}
  if node.parts[#node.parts].key=='_last_' then reject(node,'SEM-DATASET','_LAST_ needs SAS session state') end
  if #node.parts > 2 then reject(node,'SEM-DATASET','Expected member or libref.member') end
  for i,id in ipairs(node.parts) do
    names[i] = spelling(id,ctx.options)
    if names[i]:find('[%.%z]') or names[i]=='' then
      reject(node,'SEM-DATASET','Empty dataset names and embedded dots or NUL are unsupported')
    end
  end
  local name=symbols.spark_dataset(table.concat(names,'.'),ctx.options.spark_schema)
  local existing=ctx.outputs[symbols.dataset_key(name)]
  return existing and existing.name or name
end
-- Lazy WORK binds the input frame before assigning its replacement. The
-- previous frame stays available throughout a MERGE or a nested SQL query.
local function lazy_work(ctx,key)
  return ctx.options.spark_lazy_work and key:match('^work%.')~=nil
end
-- Only a frame built by a preceding DATA step in this job can replace
-- a permanent target. A catalog schema or a logical sort is not a producer.
local function lazy_permanent(ctx,key)
  local previous=ctx.outputs[key]
  return previous and previous.lazy_producer~=nil
end
local function columns_for(name, node, ctx, optional)
  local key=symbols.dataset_key(name)
  if ctx.removed[key] or (ctx.work_cleared and key:match('^work%.') and not ctx.outputs[key]) then
    if optional then return end
    reject(node,'SEM-DELETED','Dataset has been removed: '..name)
  end
  local failed=ctx.failed and ctx.failed[symbols.dataset_key(name)]
  if failed then
    ctx.blocked_by=failed
    reject(node,'SEM-BLOCKED','Skipping step because '..name..' depends on the failed step at line '..failed)
  end
  local cached = ctx.outputs[symbols.dataset_key(name)]
  if cached then return cached.columns end
  local provider = ctx.options.schema_provider
  if type(provider)=='table' and not provider.get_schema then
    local schemas = provider
    provider = function(ref)
      local key=symbols.dataset_key(ref)
      local member=key:match('^work%.(.+)$')
      return schemas[key] or schemas[name:lower()] or (member and schemas[member])
    end
  end
  local ref = symbols.dataset_ref(name)
  ref.span = node.span
  local schema, issues = symbols.load_schema(ref, provider)
  for _,d in ipairs(issues) do
    if not optional or d.code~='SEM-UNKNOWN-SCHEMA' then ctx.report(d) end
  end
  if optional and schema.state=='unknown' then return end
  local fields = schema.columns or schema.variables
  if schema.state ~= 'known' or type(fields)~='table' or #fields==0 then
    reject(node,'SEM-INPUT-SCHEMA','Supply ordered column metadata for '..name)
  end
  local count=0
  for index in pairs(fields) do
    if type(index)~='number' or index<1 or index%1~=0 or index>#fields then
      reject(node,'SEM-INPUT-SCHEMA','Column metadata must be an ordered list for '..name)
    end
    count=count+1
  end
  if count~=#fields then reject(node,'SEM-INPUT-SCHEMA','Sparse column list for '..name) end
  local columns, seen = {}, {}
  for i,field in ipairs(fields) do
    if type(field)~='table' or type(field.name)~='string' or field.name=='' or field.name:find('%z') then
      reject(node,'SEM-INPUT-SCHEMA','Invalid column name in schema for '..name)
    end
    local key = field.name:lower()
    if seen[key] then reject(node,'SEM-INPUT-SCHEMA','Duplicate column '..field.name) end
    seen[key] = true
    local kind = type(field.type)=='table' and field.type.kind or field.type
    local length = field.length or (type(field.type)=='table' and field.type.length or nil)
    if kind~='numeric' and kind~='character' then
      reject(node,'SEM-INPUT-SCHEMA','Expected numeric or character type for '..field.name)
    end
    if kind=='character' and length==nil or
        length~=nil and (type(length)~='number' or length<1 or length%1~=0) then
      reject(node,'SEM-INPUT-SCHEMA','Supply a valid SAS storage length for '..field.name)
    end
    local semantic_kind=field.semantic_kind or (type(field.type)=='table' and field.type.semantic_kind or nil)
    columns[i]={name=ctx.options.preserve_source_names and field.name or key, source_name=field.name,
      type={kind=kind,length=length,semantic_kind=semantic_kind,representation=semantic_kind and 'sas' or nil},
      attributes={label=field.label,format=field.format,informat=field.informat,length=length}}
    columns[i].type=calendar_type(columns[i].type,columns[i].attributes,ctx)
    if ctx.options.native_columns and field.nullable==false then columns[i].attributes.nonnull=true end
  end
  -- Only provider reads cross the input boundary. Record the full schema
  -- before applying KEEP/DROP and before a later step can replace the table.
  if ctx.external_inputs then
    -- Repeated scans share one external DataFrame. A calendar use in a later
    -- step must also reach the first step that binds it.
    local input=ctx.calendar_inputs and ctx.calendar_inputs[key]
    if ctx.calendar_inputs and not input then
      input={names={},types={}}
      ctx.calendar_inputs[key]=input
    end
    local names=input and input.names or {}
    for i,col in ipairs(columns) do
      names[i]=col.source_name
      local kind=col.type.semantic_kind
      if input and col.type.kind=='numeric' and (not kind or kind=='date' or kind=='datetime') then
        local source=col.source_name
        input.types[source]=input.types[source] or col.type
        col.type=input.types[source]
        ctx.calendar_fields[col.type]=ctx.calendar_fields[col.type] or {dataset=key,name=source,names=names}
        calendar_input(ctx,col.type,kind,node)
      end
    end
    ctx.external_inputs[key]=names
  end
  return columns
end
local function bound_date(n)
  local item=n.date_binding
  return {kind='literal',value=item.days,span=n.span,
    type={kind='numeric',semantic_kind='date',representation='sas'},
    macro_parts={{name=item.name,text=tostring(item.days),date_value=true,calendar=item.calendar}}}
end

local function temporal_literal(n)
  local value=n.value
  if n.kind=='datetime' and type(value)=='table' then
    value=value.days*86400+value.seconds+tonumber('0.'..value.fractional_digits)
  end
  return {kind='literal',span=n.span,value=tonumber(value),
    type={kind='numeric',semantic_kind=n.kind,representation='sas'}}
end

local function truth(expr)
  return expr.type.kind=='numeric' or expr.type.kind=='boolean'
end

local function sql_missing(typ,node,length)
  if typ.kind=='character' then
    return {kind='literal',value=string.rep(' ',length or 1),type=typ,span=node.span}
  end
  return {kind='missing',type=typ,missing_kind='.',null_represents_ordinary_missing=true,span=node.span}
end

-- Only a numeric context turns a quoted blank or period into ordinary
-- missing. A character IN list must keep the period as literal text.
local function numeric_missing(value,typ)
  if typ.kind=='numeric' and value.kind=='literal' and value.type.kind=='character'
      and not value.macro_parts and value.value:match('^ *%.? *$') then
    return sql_missing(typ,value)
  end
  return value
end

local function implicit_number(value)
  if value.type.kind~='character' or value.type.semantic_kind=='digest' then return value end
  local converted=numeric_missing(value,numeric)
  if converted~=value then return converted end
  -- Reuse the guarded INPUT implementation so ANSI mode never casts blanks.
  return {kind='call',function_id='INPUT',args={value},type=numeric,span=value.span,
    resolved_signature={family='BEST',width=32,decimals=0},semantics={replay_safe=true}}
end

local date_parts={YEAR=true,MONTH=true,DAY=true,QTR=true,WEEKDAY=true}
local function temporal_call(n, name, args, ctx)
  local function date_argument(i)
    local arg=args[i]
    calendar_input(ctx,arg.type,'date',n)
    if arg.type.kind=='character' and arg.type.semantic_kind~='digest' then
      -- Keep character columns intact. Only parse the date function's argument.
      local fmt={kind='literal',value='ANYDTDTE32.',type={kind='character',length=11},span=n.span}
      args[i]=spark_formats.resolve(n,'INPUT',{arg,fmt},function(x) return x end,ctx,reject)
    elseif ctx.date_inputs and arg.kind=='variable' and arg.version_id then
      ctx.date_inputs[arg.version_id]=true
    end
  end
  if ctx.options.dialect:lower()=='pyspark' then
    if date_parts[name] and #args==1 then
      date_argument(1)
    elseif (name=='INTCK' or name=='INTNX') and (#args==3 or #args==4) then
      local interval=temporal.parse_interval(args[1],args[2])
      if interval and interval.family=='date' then
        date_argument(2)
        if name=='INTCK' then date_argument(3) end
      elseif interval and interval.family=='datetime' then
        calendar_input(ctx,args[2].type,'datetime',n)
        if name=='INTCK' then calendar_input(ctx,args[3].type,'datetime',n) end
      end
    elseif (name=='DATEPART' or name=='TIMEPART') and args[1] then
      calendar_input(ctx,args[1].type,'datetime',n)
    elseif name=='DHMS' and args[1] then
      calendar_input(ctx,args[1].type,'date',n)
    end
  end
  if name=='MDY' and ctx.options.dialect:lower()=='pyspark' then
    for i,arg in ipairs(args) do
      -- Keep common quoted date components as simple numeric constants.
      -- Character columns and retained macro values need runtime conversion.
      if arg.kind=='literal' and arg.type.kind=='character' and not arg.macro_parts
          and #arg.value<=32 and arg.value:match('^ *%d%d?%d?%d? *$') then
        args[i]={kind='literal',type=numeric,value=tonumber(arg.value),span=arg.span}
      else
        args[i]=implicit_number(arg)
      end
    end
  end
  if ctx.options.dialect:lower()=='pyspark' and (name=='INTNX' or name=='INTCK') and
      (#args==3 or #args==4) and (args[1].kind~='literal' or args[4] and args[4].kind~='literal') then
    local result=spark_runtime.resolve(n,'SAS_'..name..'_DYNAMIC',args,function(arg) return arg end,reject)
    -- Alignment can vary by row without changing a literal interval's unit.
    if ctx.options.spark_temporal_mode=='native' and name=='INTNX' and args[1].kind=='literal' then
      local spec=temporal.parse_interval(args[1],args[2])
      if spec then result.type={kind='numeric',semantic_kind=spec.family,representation='sas'} end
    end
    return result
  end
  local signature, issues=temporal.resolve(name,args,n)
  if not signature then
    if issues then reject(n,issues[1].code,issues[1].message) end
    return nil
  end
  local kind=signature.result_type
  return {kind='call',function_id=name,resolved_signature={function_id=name,interval=signature.interval,
      method=signature.method,alignment=signature.alignment},
    type=kind=='integer' and {kind='numeric',integral=name~='SECOND',exact_integer=name~='SECOND' and name~='INTCK'} or {kind='numeric',semantic_kind=kind,representation='sas'},
    args=args,span=n.span,semantics=signature.replay_safe and {replay_safe=true} or nil}
end

local function runtime_scalar(n,ctx)
  local capture=ctx.runtime_bindings[n.runtime_binding]
  if not capture or capture.separator then
    reject(n,'SEM-MACRO-RUNTIME','Expected a preceding scalar assignment. Use lists in IN or double-quoted text.')
  end
  return {kind='call',function_id='SAS_RUNTIME_NUMBER',span=n.span,type=capture.type,
    args={{kind='literal',type=numeric,value=n.runtime_binding,span=n.span}},semantics={replay_safe=true}}
end

local function number_literal(n)
  local value=tonumber(n.value)
  if not value or math.abs(value)==math.huge or (n.numeric_form=='hex' and not n.exact) then
    reject(n,'SEM-NUMERIC','Numeric literal is outside the supported range')
  end
  local item={kind='literal',span=n.span,type=numeric,value=value,macro_parts=n.macro_parts}
  -- The parser treats the unary sign separately. The magnitude of the
  -- smallest BIGINT cannot be represented as a positive Lua integer.
  if math.type(value)=='float' and type(n.value)=='string' and n.value:match('^%d+$') then
    item.magnitude=n.value
  end
  return item
end

-- A DOUBLE in an IN list or comparison rounds adjacent BIGINT keys. Type
-- a fresh node so a shared CALCULATED literal retains its ordinary type.
local function reference_operand(field,other)
  if field.type.semantic_kind~='reference_id' then return other end
  local signed=other.kind=='unary' and (other.operator=='-' or other.operator=='+')
  local item=signed and other.operand or other
  if item.kind~='literal' or item.type.kind~='numeric' then return other end
  local value=math.tointeger(item.value)
  if signed and other.operator=='-' and item.magnitude and not item.macro_parts then
    local negative=tonumber('-'..item.magnitude)
    if math.type(negative)=='integer' then
      return {kind='literal',value=negative,type={kind='numeric',semantic_kind='reference_id'},span=other.span}
    end
  end
  if not value or (math.type(item.value)=='float' and math.abs(item.value)>=9007199254740992) then
    reject(item,'SEM-REFERENCE-ID','Compare a BIGINT reference ID with an exact signed 64-bit integer literal')
  end
  local typ={kind='numeric',semantic_kind='reference_id'}
  if signed and not item.macro_parts then
    return {kind='literal',value=other.operator=='-' and -value or value,type=typ,span=other.span}
  end
  local result={kind='literal',value=value,type=typ,span=item.span,macro_parts=item.macro_parts}
  if signed then return {kind='unary',operator=other.operator,operand=result,type=typ,span=other.span} end
  return result
end

local function membership(node,resolve,diagnostic,allow_missing,ctx,value)
  value=value or resolve(node.value)
  local kind=value.type.kind
  local id=#node.values==1 and node.values[1].runtime_binding
  local capture=id and ctx.runtime_bindings[id]
  if capture and capture.separator then
    if capture.type.kind~=kind or not (capture.separator:match('^%s*,%s*$') or capture.separator:match('^%s+$')) then
      reject(node,diagnostic,'Macro IN requires a comma or space separated list with matching types')
    end
    local item={kind='call',function_id='SAS_RUNTIME_IN',span=node.span,type=boolean,
      args={value,{kind='literal',type=numeric,value=id,span=node.span}},semantics={replay_safe=true}}
    if node.negated then return {kind='unary',operator='not',operand=item,type=boolean,span=node.span} end
    return item
  end
  local result={kind='in_list',value=value,values={},negated=node.negated,type=boolean,
    span=node.span,comparison_semantics='sas',operand_type=kind,
    character_mode=kind=='character' and 'padded' or nil}
  for i,item in ipairs(node.values) do
    local other=resolve(item)
    if allow_missing then other=numeric_missing(other,value.type) end
    if other.type.kind~=kind or (kind~='numeric' and kind~='character') then
      reject(item,diagnostic,'IN requires compatible SAS numeric or character values')
    end
    result.values[i]=reference_operand(value,other)
  end
  return result
end

local function character_width(node,value,width,function_id)
  return {kind='call',function_id=function_id,type={kind='character',length=width},
    args={value,{kind='literal',value=width,type=numeric,span=node.span}},span=node.span,
    semantics={replay_safe=true}}
end

-- Implicit numeric-to-text conversion uses the storage value, including
-- SAS day/second counts. Explicit PUT controls the displayed date format.
local function implicit_text(node,value)
  if value.type.kind~='numeric' then return value end
  return {kind='call',function_id='PUT',args={value},span=node.span,
    type={kind='character',length=12},semantics={replay_safe=true},
    resolved_signature={family='BEST',width=12,decimals=0,integral=value.type.integral}}
end

local function text_arguments(node,resolve)
  return function(arg) return implicit_text(node,resolve(arg)) end
end

local function concatenate(node,left,right)
  local function operand(value)
    value=implicit_text(node,value)
    local typ=value.type
    if typ.kind~='character' or typ.semantic_kind=='digest' or not typ.length then
      reject(node,'SEM-EXPRESSION','Concatenation requires text or numeric operands')
    end
    -- Restore the fixed-width PDV only for stored fields. In particular,
    -- TRIM and STRIP results must keep their actual expression lengths.
    if value.version_id or value.column_id then
      return character_width(node,value,typ.length,'SAS_CHAR_PAD')
    end
    return value
  end
  local a,b=operand(left),operand(right)
  local width=a.type.length+b.type.length
  if width>32767 then reject(node,'SEM-EXPRESSION','Concatenation exceeds 32767 bytes') end
  return {kind='call',function_id='SAS_CONCAT',args={a,b},span=node.span,
    type={kind='character',length=width},semantics={replay_safe=true}}
end

-- Adding an offset to a calendar value preserves its units. Subtracting
-- two calendar values gives a duration in SAS days or seconds.
local function arithmetic_type(op,left,right,ctx)
  if not (ctx and ctx.options.spark_temporal_mode=='native') then return numeric end
  if op=='+' and not left.semantic_kind then left,right=right,left end
  local kind=left.semantic_kind
  if (op=='+' or op=='-') and (kind=='date' or kind=='datetime') and not right.semantic_kind then
    return {kind='numeric',semantic_kind=kind,representation='sas'}
  end
  return numeric
end

local function calendar_choice(values,first)
  local kind
  for i=first,#values do
    local value=values[i]
    if value.kind~='missing' then
      local candidate=value.type.semantic_kind
      if candidate~='date' and candidate~='datetime' or kind and kind~=candidate then return end
      kind=candidate
    end
  end
  if kind then return {kind='numeric',semantic_kind=kind,representation='sas'} end
end

local function binary(n, op, left, right, extended, ctx)
  op=op:lower()
  if extended and op=='||' then return concatenate(n,left,right) end
  local prefix=extended and op:sub(-1)==':'
  if prefix then
    op=op:sub(1,-2)
    local function operand(value)
      if value.type.kind~='character' or value.type.semantic_kind=='digest' then
        reject(n,'SEM-EXPRESSION','The colon comparison modifier requires two character operands')
      end
      local width=character.byte_width(value)
      return width and character_width(n,value,width,'SAS_CHAR_PAD') or value
    end
    left,right=operand(left),operand(right)
  end
  local cmp=comparisons[op] or (extended and ({['<>']='^=', ['!=']='^='})[op])
  if extended and (op=='and' or op=='or') and truth(left) and truth(right) then
    return {kind='binary',span=n.span,left=left,right=right,operator=op,type=boolean}
  end
  local kind=left.type.kind
  if kind==right.type.kind and (
      kind=='numeric' and (cmp or arithmetic[op] or extended and op=='**') or extended and kind=='character' and cmp) then
    if cmp and ctx and ctx.calendar_fields and kind=='numeric' then
      -- A direct comparison with a date or datetime literal establishes the
      -- units of an unformatted input, including in a standalone WHERE.
      local field,bound=left,right
      if left.kind=='literal' then field,bound=right,left end
      local attributes=field.attributes or {}
      if bound.kind=='literal' and (field.kind=='variable' or field.kind=='identifier')
          and not attributes.format and not attributes.informat then
        calendar_input(ctx,field.type,bound.type.semantic_kind,n)
      end
    end
    if cmp then left,right=reference_operand(right,left),reference_operand(left,right) end
    return {kind='binary',span=n.span,left=left,right=right,operator=cmp or op,
      comparison_semantics=cmp and 'sas' or nil, operand_type=cmp and kind or nil,
      character_mode=kind=='character' and (prefix and 'prefix' or 'padded') or nil,
      missing_arithmetic=not cmp and 'sas' or nil, type=cmp and boolean or arithmetic_type(op,left.type,right.type,ctx)}
  end
  reject(n,'SEM-EXPRESSION','Unsupported binary operator or operand types: '..op)
end

local function spark_scalar_function(node,name,arguments,resolve)
  if character.functions[name] and name~='SAS_RESIZE' then
    if name=='COMPRESS' then resolve=text_arguments(node,resolve) end
    local result=character.resolve(node,name,arguments,resolve,reject)
    -- INDEX observes trailing blanks in both stored operands. A direct
    -- expression such as STRIP(code) still has its actual result length.
    if name=='INDEX' then
      for i,arg in ipairs(result.args) do
        local width=character.byte_width(arg)
        if width then result.args[i]=character_width(node,arg,width,'SAS_CHAR_PAD') end
      end
    end
    return result
  end
  if name=='ROUND' then
    local spec=numeric_functions.lookup(name)
    if #arguments<spec.arity.min or #arguments>spec.arity.max then
      reject(node,'FUNC-ARITY','ROUND requires a numeric value and an optional rounding unit')
    end
    local args={}
    for i,argument in ipairs(arguments) do
      local arg=resolve(argument)
      if arg.type.kind~='numeric' then reject(argument,'FUNC-TYPE','ROUND requires numeric arguments') end
      args[i]=arg
    end
    local unit=numeric_functions.constant_numeric(args[2])
    if unit and unit<=0 then reject(arguments[2],'FUNC-008','ROUND requires a positive rounding unit') end
    args[2]=args[2] or {kind='literal',value=spec.semantics.default_unit,type=numeric,span=node.span}
    return {kind='call',function_id=name,args=args,type=numeric,span=node.span,semantics={replay_safe=true}}
  end
  if #arguments~=1 then reject(node,'FUNC-ARITY',name..' requires exactly one argument') end
  local arg=resolve(arguments[1])
  local kind=arg.type.kind
  if name=='INT' or spark_numeric.functions[name] then
    if kind~='numeric' then reject(node,'FUNC-TYPE',name..' requires a numeric argument') end
    return {kind='call',function_id=name,args={arg},type=name=='INT' and {kind='numeric',integral=true} or numeric,span=node.span,
      semantics={replay_safe=true}}
  end
  if kind~='numeric' and kind~='character' then
    reject(node,'FUNC-TYPE','MISSING requires a numeric or character argument')
  end
  return {kind='conditional',test=binary(node,'=',arg,sql_missing(arg.type,node),true),
    if_true={kind='literal',value=1,type=numeric,span=node.span},
    if_false={kind='literal',value=0,type=numeric,span=node.span},type=numeric,span=node.span}
end

local function runtime_supported(ctx,name)
  local dialect=ctx.options.dialect:lower()
  if name=='VNAME' or name=='VLABEL' or name=='VVALUE' or name=='RAND' or
      name=='PUTN' or name=='PUTC' or name=='INPUTN' or name=='INPUTC' then return spark(ctx) end
  return spark_runtime.specs[name] and (dialect=='pyspark' or
    dialect=='spark' and spark_runtime.native[name] and name~='SUBSTR')
end

local mpmath_functions={AIRY=true,BETA=true,DAIRY=true,DIGAMMA=true,LBETA=true,TRIGAMMA=true}
local function runtime_scalar_function(node,name,arguments,resolve,ctx,in_sql)
  if name=='VNAME' or name=='VLABEL' or name=='VVALUE' then
    if #arguments~=1 then reject(node,'FUNC-ARITY',name..' requires one variable') end
    local ref=resolve(arguments[1])
    local field=ref.output_name or ref.name
    if not field or (ref.kind~='variable' and ref.kind~='identifier') then
      reject(node,'FUNC-TYPE',name..' requires a variable reference')
    end
    local key,attr=field:lower(),ref.attributes or {}
    if name~='VVALUE' then
      local label=(ctx.labels or {})[key] or attr.label
      local value=name=='VLABEL' and label and label~='' and label or field
      return {kind='literal',span=node.span,value=value,type={kind='character',length=name=='VNAME' and 32 or 256}}
    end
    local fmt=(ctx.step_formats or {})[key]
    if fmt==nil then fmt=attr.format end
    if not fmt or fmt=='' then
      if ref.type.kind=='character' then return ref end
      fmt='BEST12.'
    end
    local literal={kind='literal',value=fmt,type={kind='character',length=#fmt},span=node.span}
    return spark_formats.resolve(node,'PUT',{ref,literal},function(x) return x end,ctx,reject)
  end
  if name=='COMPRESS' or name=='KCOMPRESS' then
    resolve=text_arguments(node,resolve)
  end
  local result=spark_runtime.resolve(node,name,arguments,resolve,reject)
  local args=result.args
  if name=='QTR' or name=='WEEK' or name=='JULDATE' or name=='JULDATE7' then
    calendar_input(ctx,args[1].type,'date',node)
  elseif name=='DATDIF' or name=='YRDIF' then
    calendar_input(ctx,args[1].type,'date',node)
    calendar_input(ctx,args[2].type,'date',node)
  elseif name=='IFN' and ctx.options.spark_temporal_mode=='native' then
    result.type=calendar_choice(args,2) or result.type
  end
  -- A SAS comparison is always true or false, even on missing operands.
  -- Numeric tests still need IFN/IFC's optional fourth (missing) branch.
  if (name=='IFN' or name=='IFC') and args[1].type.kind=='boolean' then
    if in_sql and args[4] then
      -- Keep aggregate references in the fourth argument visible to
      -- grouping and remerge analysis, even when that branch is unreachable.
      args[1]={kind='conditional',test=args[1],type=numeric,span=node.span,
        if_true={kind='literal',value=1,type=numeric,span=node.span},
        if_false={kind='literal',value=0,type=numeric,span=node.span}}
      return result
    end
    return {kind='conditional',test=args[1],if_true=args[2],if_false=args[3],type=result.type,span=node.span}
  end
  if ctx.options.standalone and mpmath_functions[name] then
    ctx.mpmath_warnings=ctx.mpmath_warnings or {}
    if not ctx.mpmath_warnings[name] then
      local message=name..' requires mpmath. Standalone jobs return numeric NULL for this function.'
      ctx.report({code='SEM-STANDALONE-MPMATH',severity='warning',span=node.span,message=message})
      ctx.mpmath_warnings[name]=message
    end
    local missing=sql_missing(numeric,node)
    if in_sql then
      -- Keep the SQL inputs visible to grouping and remerge analysis.
      -- AIRY(SUM(x)) must still produce one row, even for an empty input.
      for _,arg in ipairs(args) do missing=binary(node,'*',missing,arg,true) end
    end
    return missing
  end
  local first=args[1]
  if name=='MOD' or name=='MODZ' then
    local function exact(arg)
      if arg.macro_parts or arg.operand and arg.operand.macro_parts then return false end
      local n=numeric_functions.constant_numeric(arg)
      if n and n==math.floor(n) and math.abs(n)<=2^53 then return true,n end
      return arg.type.exact_integer
    end
    local left,a=exact(first)
    local right,b=exact(args[2])
    if a and b and b~=0 then
      return {kind='literal',value=math.fmod(a,b),type={kind='numeric',integral=true,exact_integer=true},span=node.span}
    end
    if left and right then
      result.resolved_signature={exact_integer=true}
      result.type={kind='numeric',integral=true,exact_integer=true}
    end
  elseif ({CEIL=true,FLOOR=true,CEILZ=true,FLOORZ=true,INTZ=true})[name] then
    result.type={kind='numeric',integral=true}
  end
  if name=='UUIDGEN' and args[2] then
    local binary=numeric_functions.constant_numeric(args[2])
    if not binary then reject(node,'FUNC-TYPE','UUIDGEN binary flag must be constant') end
    if binary~=0 then
      result.type={kind='character',semantic_kind='digest',length=16}
      result.function_id='SAS_UUID_BINARY'
    end
  end
  if name=='RAND' and #args==1 and first.kind=='literal' and not first.macro_parts then
    local dist=first.value:upper():match('^%s*(.-)%s*$')
    if dist=='UNIFORM' or dist=='UNIF' or dist=='NORMAL' or dist=='NORM' then
      result.function_id=dist:sub(1,1)=='U' and 'SAS_UNIFORM' or 'SAS_NORMAL'
      result.args={}
      return result
    end
  end
  local conversion=name=='INPUTC' or name=='INPUTN' or name=='PUTC' or name=='PUTN'
  if conversion and
      args[2].kind=='literal' and not args[2].macro_parts then
    local fmt=args[2].value:upper():match('^%s*(.-)%s*$')
    if (name:sub(-1)=='C')~=(fmt:sub(1,1)=='$') then
      reject(node,'FUNC-TYPE',name..' format has the wrong type')
    end
    local reading=name:sub(1,1)=='I'
    if fmt=='BEST.' then fmt=reading and 'BEST32.' or 'BEST12.' end
    local constant=true
    if #args>2 then
      local width=numeric_functions.constant_numeric(args[3])
      local decimals=numeric_functions.constant_numeric(args[4])
      local family,d=fmt:match('^(.-)%d*%.(%d*)$')
      if family and width and not args[3].macro_parts and
          (not args[4] or decimals and not args[4].macro_parts) then
        fmt=family..math.floor(width)..'.'..(decimals and math.floor(decimals) or d)
      else constant=false end
    end
    if constant and
        not (reading and fmt:match('^%$?HEX%d*%.$')) then
      local literal={kind='literal',value=fmt,type={kind='character',length=#fmt},span=node.span}
      return spark_formats.resolve(node,name:sub(1,-2),{first,literal},function(x) return x end,ctx,reject)
    end
  end
  if (conversion or name=='RAND') and ctx.options.dialect:lower()=='spark' then
    reject(node,'FUNC-TYPE','This form of '..name..' requires PySpark')
  end
  if name=='LENGTH' or name=='LENGTHN' or name=='LENGTHC' or name=='LENGTHM' then
    if first.type.kind=='numeric' then
      return {kind='literal',value=12,type=numeric,span=node.span}
    end
    if name=='LENGTHC' and first.kind=='call' then
      result.resolved_signature.length=nil
    elseif name=='LENGTHM' and first.kind=='call' and spark_runtime.cat[first.function_id] then
      result.resolved_signature.length=32767
    end
  end
  local function literal(arg)
    return not arg or arg.kind=='literal' and not arg.macro_parts
  end
  if name=='SCAN' or name=='COMPRESS' or name=='COUNTW' then
    local position=name=='SCAN' and 3 or 2
    local chars,mods=args[position],args[position+1]
    local flags=literal(mods) and (mods and mods.value:lower() or '') or nil
    if flags and flags:find('o',1,true) and not literal(chars) then
      reject(node,'FUNC-CHAR-O','Dynamic character lists with the O modifier require ordered SAS state')
    end
    local allowed=name~='COMPRESS' and '[^acdfhiklmnopsuwx]' or '[^acdfhiklnopsuwx]'
    if flags and literal(chars) and not flags:find(allowed) and not flags:find(' ',1,true) and
        (not chars or not chars.value:find('[\128-\255]')) then
      local i=0
      local native=character.resolve(node,name,arguments,function() i=i+1;return args[i] end,reject)
      native.resolved_signature.character_native=true
      return native
    end
  -- Only specialize patterns that cannot raise PatternSyntaxException.
  -- General PySpark patterns use the same cached, error-aware kernel as dynamic ones.
  elseif name=='PRXMATCH' and first.kind=='literal' and not first.macro_parts and
      first.type.kind=='character' and first.value:match('^/[%w_ ]+/[imsx]*$') then
    local i=0
    return character.resolve(node,name,arguments,function() i=i+1;return args[i] end,reject)
  end
  local all=name=='CAT' or name=='CATQ' or name=='KINDEX'
  local pad_source=name=='SUBSTR' or name=='SUBSTRN' or name=='SUBPAD' or name=='KSUBSTR' or
    name=='QUOTE' or name=='REPEAT' or name=='CATX'
  if all or pad_source or name=='SAS_SUBSTR_ASSIGN' then
    for i,arg in ipairs(args) do
      local pad=all or pad_source and i==1 or name=='SAS_SUBSTR_ASSIGN' and i==3
      if pad and arg.type.kind=='character' and arg.type.length and (arg.version_id or arg.column_id) then
        args[i]=character_width(node,arg,arg.type.length,'SAS_CHAR_PAD')
      end
    end
  end
  if in_sql and spark_runtime.cat[name] then
    return character_width(node,result,200,'SAS_CHAR_FIT')
  end
  return result
end

local function array_index(node,expr,array)
  if expr.type.kind~='numeric' or expr.kind=='missing' then
    reject(node,'SEM-ARRAY-INDEX','Array subscript must be a nonmissing number')
  end
  local constant=numeric_functions.constant_numeric(expr)
  if constant then
    local index=constant<0 and math.ceil(constant) or math.floor(constant)
    if index<array.lower or index>array.upper then
      reject(node,'SEM-ARRAY-INDEX','Array subscript is out of range for '..array.name.raw)
    end
    return index-array.lower+1
  end
  return {kind='call',function_id='SAS_ARRAY_INDEX',args={expr},type=numeric,
    span=node.span,resolved_signature={lower=array.lower,upper=array.upper},
    semantics={replay_safe=true}}
end

-- SAS stores the rightmost dimension contiguously. Validate each axis
-- before flattening so an invalid coordinate cannot alias a valid cell.
local function array_position(node,args,array,resolve)
  if #args~=#array.dimensions then
    reject(node,'SEM-ARRAY','Expected '..#array.dimensions..' subscripts for '..array.name.raw)
  end
  local function expr(x)
    if type(x)=='table' then return x end
    return {kind='literal',type=numeric,value=x,span=node.span}
  end
  local index
  for i,dim in ipairs(array.dimensions) do
    local part=array_index(args[i],resolve(args[i]),dim)
    if not index then index=part
    elseif type(index)=='number' and type(part)=='number' then
      index=(index-1)*dim.size+part
    else
      local offset=binary(node,'-',expr(index),expr(1),true)
      index=binary(node,'+',binary(node,'*',offset,expr(dim.size),true),expr(part),true)
    end
  end
  return index
end

local function validate_macro_text(n,ctx)
  local stub,captured
  for _,part in ipairs(n.macro_parts) do
    if type(part)=='table' then
      stub=stub or part.stub
      captured=captured or part.runtime
      if part.runtime and not ctx.runtime_bindings[part.runtime] then
        reject(n,'SEM-MACRO-RUNTIME','Read captured macro values in a subsequent step or SQL statement')
      end
    end
  end
  if stub and captured then
    reject(n,'SEM-MACRO-RUNTIME','Resolve macro stubs before combining their results with runtime captures')
  end
end

-- Multiple comparisons may reference one SAS operand. A new Spark Column
-- for each reference would evaluate a random draw more than once.
local function require_repeatable(node,value)
  if type(value)~='table' then return end
  if value.semantics and value.semantics.volatile then
    reject(node,'SEM-EXPRESSION','Assign the volatile comparison operand to a variable first')
  end
  for key,child in pairs(value) do
    if key~='span' and key~='type' and key~='attributes' then require_repeatable(node,child) end
  end
end

local function data_binary(n,left,right,ctx)
  if ctx.options.dialect=='pyspark' and comparisons[n.operator:lower()] then
    local convert=ctx.options.spark_fidelity=='idiomatic' and implicit_number or numeric_missing
    if left.type.kind=='numeric' then right=convert(right,left.type)
    elseif right.type.kind=='numeric' then left=convert(left,right.type) end
  end
  return binary(n,n.operator,left,right,spark(ctx),ctx)
end

local function data_membership(n,resolve,ctx)
  local allow_missing=ctx.options.spark_fidelity=='idiomatic'
  local ordinary,alternatives={},{}
  local value=resolve(n.value)
  for _,item in ipairs(n.values) do
    if item.tag=='InRange' then
      local low,high=resolve(item.low),resolve(item.high)
      local a,b=numeric_functions.constant_numeric(low),numeric_functions.constant_numeric(high)
      if n.prefix or value.type.kind~='numeric' or not a or not b or a%1~=0 or b%1~=0 or a>b then
        reject(item,'SEM-IN-TYPE','IN ranges require a numeric operand and ascending integer constants')
      end
      alternatives[#alternatives+1]={kind='between',value=value,
        low=reference_operand(value,low),high=reference_operand(value,high),
        comparison_semantics='sas',operand_type='numeric',integer_range=true,type=boolean,span=item.span}
    elseif n.prefix then
      alternatives[#alternatives+1]=binary(item,'=:',value,resolve(item),true)
    else
      ordinary[#ordinary+1]=item
    end
  end
  if #alternatives==0 then return membership(n,resolve,'SEM-IN-TYPE',allow_missing,ctx,value) end
  if not n.prefix or #alternatives>1 then require_repeatable(n.value,value) end
  local function any(first,last)
    if first==last then return alternatives[first] end
    local mid=math.floor((first+last)/2)
    return binary(n,'or',any(first,mid),any(mid+1,last),true)
  end
  local result=any(1,#alternatives)
  -- SAS M:N denotes integers, not a continuous interval. Test integrality
  -- once per list without expanding large ranges or excluding decimal items.
  if not n.prefix and not value.type.integral and value.type.semantic_kind~='reference_id' then
    local truncated={kind='call',function_id='INTZ',args={value},span=n.span,
      type={kind='numeric',integral=true},semantics={replay_safe=true}}
    result=binary(n,'and',binary(n,'=',value,truncated,true),result,true)
  end
  if #ordinary>0 then
    local items={values=ordinary,span=n.span}
    result=binary(n,'or',result,membership(items,resolve,'SEM-IN-TYPE',allow_missing,ctx,value),true)
  end
  if n.negated then return {kind='unary',operator='not',operand=result,type=boolean,span=n.span} end
  return result
end

-- WHERE predicates share comparison, missing and escape semantics with PROC SQL.
local where_predicates={LikeExpression=true,ContainsExpression=true,BetweenExpression=true,IsNullExpression=true}
local function where_predicate(n,kind,resolve,data_step)
  if kind=='LikeExpression' or kind=='ContainsExpression' then
    local value,pattern=resolve(n.value),resolve(n.pattern)
    if value.type.kind~='character' or pattern.type.kind~='character' or
        value.type.semantic_kind=='digest' or pattern.type.semantic_kind=='digest' then
      reject(n,'SEM-SQL-LIKE','LIKE and CONTAINS require character operands')
    end
    if kind=='ContainsExpression' then
      local position=spark_scalar_function(n,'INDEX',{value,pattern},function(item) return item end)
      return binary(n,n.negated and '=' or '>',position,{kind='literal',value=0,type=numeric,span=n.span},true)
    end
    local escape
    if n.escape then
      if (n.escape.kind~='StringLiteral' and n.escape.kind~='string') or #n.escape.value~=1 or n.escape.value:find('%z') or n.escape.macro_parts
          or pattern.kind~='literal' then
        reject(n,'SEM-SQL-LIKE','Use a literal pattern and one literal ASCII escape character')
      end
      escape=n.escape.value
      local pos=1
      while true do
        local found=pattern.value:find(escape,pos,true)
        if not found then break end
        local char=pattern.value:sub(found+1,found+1)
        if char~='%' and char~='_' and char~=escape then
          reject(n,'SEM-SQL-LIKE','Invalid escape sequence in LIKE pattern')
        end
        pos=found+2
      end
    end
    -- SAS has no implicit escape character. Spark treats backslashes as
    -- escapes, so literal backslashes must be doubled in the pattern.
    local dynamic=pattern.kind~='literal' or pattern.macro_parts~=nil
    if not escape and not dynamic and pattern.value:find('\\',1,true) then
      pattern={kind='literal',value=pattern.value:gsub('\\','\\\\'),type=pattern.type,span=pattern.span}
    end
    return {kind='like',value=value,pattern=pattern,escape=escape,negated=n.negated,
      escape_backslashes=dynamic and not escape,type=boolean,span=n.span}
  elseif kind=='BetweenExpression' then
    local value=resolve(n.value)
    local function comparable(node)
      local e=resolve(node)
      if data_step then e=numeric_missing(e,value.type) end
      if e.type.kind~=value.type.kind or (e.type.kind~='numeric' and e.type.kind~='character') then
        reject(node,'SEM-SQL-PREDICATE','Expected compatible SAS comparison operands')
      end
      return reference_operand(value,e)
    end
    local result={type=boolean,value=value,negated=n.negated,span=n.span,
      comparison_semantics='sas',operand_type=value.type.kind,
      character_mode=value.type.kind=='character' and 'padded' or nil}
    result.kind='between'
    result.low,result.high=comparable(n.low),comparable(n.high)
    return result
  elseif kind=='IsNullExpression' then
    local value=resolve(n.value)
    return binary(n,n.negated and '^=' or '=',value,sql_missing(value.type,n),true)
  end
end

local function scalar(n, bindings, ctx)
  if not n then reject(ctx.step,'SEM-INCOMPLETE','Cannot analyze an incomplete expression') end
  if n.macro_parts then validate_macro_text(n,ctx) end
  if n.tag=='ParenthesizedExpr' then return scalar(n.expression, bindings, ctx) end
  local scope=bindings[array_scope]
  if n.tag=='ArrayRef' or n.tag=='FunctionCall' and scope and scope[n.name.key] then
    local name=n.name or n.array.name
    local args=n.arguments or n.indices
    local array=scope and scope[name.key]
    if not array then reject(n,'SEM-ARRAY','Undeclared DATA-step array: '..name.raw) end
    local index=array_position(n,args,array,function(arg) return scalar(arg,bindings,ctx) end)
    local function member(i)
      return scalar({tag='VariableRef',name=array.members[i],span=n.span},bindings,ctx)
    end
    if type(index)=='number' then return member(index) end
    local values={index}
    for i=1,#array.members do values[#values+1]=member(i) end
    return {kind='call',function_id='SAS_ARRAY_GET',args=values,type=array.type,
      span=n.span,semantics={replay_safe=true}}
  end
  if n.tag=='FirstLastRef' then
    local col=bindings['\0'..n.which..'.'..n.name.key]
    if not col then reject(n,'SEM-BY-REF',n.which..'. requires a variable from the BY statement') end
    col.accessed=true
    return {kind='variable',span=n.span,name=col.name,version_id=col.version_id,type=numeric}
  elseif n.tag=='VariableRef' then
    if n.runtime_binding then return runtime_scalar(n,ctx) end
    local col
    if n.name.key=='_n_' then
      local resolve=bindings[automatic_n]
      if not resolve then
        reject(n,'SEM-AUTOMATIC',spark(ctx) and '_N_ is unavailable in input WHERE expressions' or
          '_N_ requires the Spark DATA-step execution plan')
      end
      col=resolve(n)
    else
      col=bindings[n.name.key]
      if not col and bindings[descriptor_scope] then col=bindings[descriptor_scope](n.name.key) end
    end
    if not col then reject(n,'SEM-UNBOUND','No prior value or input column for '..n.name.raw) end
    if col.nobs or col.end_of_input or col.initial_array_value then col.accessed=true end
    if col.pending_sum then reject(n,'SEM-SUM-WRITES','Expected the sum statement before reading '..n.name.raw) end
    if col.retained then
      col.retained.read=true
      col.retained.reads=(col.retained.reads or 0)+1
    end
    return {kind='variable',span=n.span,name=col.name,version_id=col.version_id,type=col.type,attributes=col.attributes}
  elseif n.tag=='Literal' then
    if n.date_binding then return bound_date(n) end
    if n.kind=='missing' then
      if n.value~='.' and ctx.options.missing_policy=='preserve' then
        reject(n,'SEM-291','Preserving '..n.value..' needs a target representation for special missing values')
      end
      if n.value~='.' and ctx.options.strict then
        reject(n,'SEM-290','Strict mode rejects collapse of special missing '..n.value)
      end
      return {kind='missing',span=n.span,type=numeric,missing_kind=n.value,
        null_represents_ordinary_missing=true}
    elseif n.kind=='number' then
      return number_literal(n)
    elseif spark(ctx) and (n.kind=='date' or n.kind=='time' or n.kind=='datetime') then
      return temporal_literal(n)
    elseif n.kind=='string' and (#n.value>0 or spark(ctx)) and not n.value:find('%z') then
      return {kind='literal',span=n.span,type={kind='character',length=n.stub_width or math.max(1,#n.value)},value=n.value,macro_parts=n.macro_parts}
    end
  elseif n.tag=='FunctionCall' then
    if n.date_binding then return bound_date(n) end
    local expanded=arrays.expand_of(n.arguments,scope,reject)
    if expanded~=n.arguments then
      local call={}
      for k,v in pairs(n) do call[k]=v end
      call.arguments=expanded
      n=call
    end
    local name=n.name.key:upper()
    if scope and (name=='DIM' or name=='LBOUND' or name=='HBOUND') then
      local arg=n.arguments[1]
      local array=arg and arg.tag=='VariableRef' and scope[arg.name.key]
      local dimension=1
      if n.arguments[2] then dimension=numeric_functions.constant_numeric(scalar(n.arguments[2],bindings,ctx)) end
      local dim=array and array.dimensions[dimension]
      if not dim or #n.arguments>2 then
        reject(n,'SEM-ARRAY',name..' requires a declared array and a valid constant dimension number')
      end
      local value=name=='DIM' and dim.size or name=='LBOUND' and dim.lower or dim.upper
      return {kind='literal',span=n.span,type=numeric,value=value}
    end
    if spark(ctx) and spark_formats.functions[name] then
      return spark_formats.resolve(n,name,n.arguments,function(arg) return scalar(arg,bindings,ctx) end,ctx,reject)
    end
    local depth=name:match('^LAG(%d*)$') or name:match('^DIF(%d*)$')
    if spark(ctx) and depth then
      if not ctx.queue_call then reject(n,'SEM-LAG-CONTEXT','LAG and DIF require an unconditional DATA-step assignment') end
      return ctx.queue_call(n,name:sub(1,3),depth=='' and 1 or tonumber(depth))
    end
    if ctx.options.dialect:lower()=='pyspark' and (name=='PRXPOSN' or name=='PRXPAREN') then
      local last=ctx.prx_capture
      local wanted=name=='PRXPOSN' and 3 or 1
      if not last or #n.arguments~=wanted then
        reject(n,'FUNC-PRX-CAPTURE','Capture requires a preceding same-row PRXMATCH or CALL PRXSUBSTR')
      end
      local function same(a,b)
        if a.kind=='literal' and b.kind=='literal' then return a.value==b.value end
        return a.version_id~=nil and a.version_id==b.version_id
      end
      local handle=scalar(n.arguments[1],bindings,ctx)
      if not same(handle,last.handle) then reject(n,'FUNC-PRX-CAPTURE','Capture handle differs from preceding match') end
      local args={handle,last.source}
      if name=='PRXPOSN' then
        local capture=scalar(n.arguments[2],bindings,ctx)
        local source=scalar(n.arguments[3],bindings,ctx)
        if not same(source,last.source) then reject(n,'FUNC-PRX-CAPTURE','Capture source differs from preceding match') end
        args={handle,capture,source}
      end
      if last.start then
        args[#args+1]=last.start
        args[#args+1]=last.stop
      end
      return spark_runtime.resolve(n,'SAS_'..name..(last.start and '_NEXT' or ''),args,function(arg) return arg end,reject)
    end
    if runtime_supported(ctx,name) then
      return runtime_scalar_function(n,name,n.arguments,function(arg) return scalar(arg,bindings,ctx) end,ctx)
    end
    if spark(ctx) and (spark_scalar_functions[name] or character.functions[name] and name~='SAS_RESIZE') then
      return spark_scalar_function(n,name,n.arguments,function(arg) return scalar(arg,bindings,ctx) end)
    end
    local dialect=ctx.options.dialect:lower()
    if row_functions.functions[name] and
        (spark(ctx) or name=='N' and (dialect=='postgres' or dialect=='postgresql')) then
      return row_functions.resolve(n,name,n.arguments,function(arg) return scalar(arg,bindings,ctx) end,reject)
    end
    if spark(ctx) and temporal.functions[name] then
      local args={}
      for i,arg in ipairs(n.arguments) do args[i]=scalar(arg,bindings,ctx) end
      return temporal_call(n,name,args,ctx)
    end
    if name~='SUM' and name~='MEAN' then
      reject(n,'FUNC-UNSUPPORTED','No integrated DATA-step function plan for '..name)
    end
    if ctx.options.missing_policy~='collapse' or #n.arguments==0 then
      reject(n,'FUNC-ROWWISE',name..' requires numeric arguments and the collapse missing-value policy')
    end
    local args={}
    for i,arg in ipairs(n.arguments) do
      args[i]=scalar(arg,bindings,ctx)
      if args[i].type.kind~='numeric' then reject(arg,'FUNC-TYPE',name..' requires numeric arguments') end
    end
    return {kind='call',function_id=name,function_kind='rowwise',type=numeric,args=args,span=n.span}
  elseif n.tag=='UnaryExpr' then
    local child=scalar(n.operand,bindings,ctx)
    if spark(ctx) and n.operator=='not' and truth(child) then
      return {kind='unary',operator='not',operand=child,type=boolean,span=n.span}
    end
    if child.type.kind=='numeric' and n.operator~='not' then
      return {kind='unary',operator=n.operator,operand=child,type=numeric,span=n.span}
    end
  elseif n.tag=='BinaryExpr' then
    -- SAS implies AND between adjacent comparisons. Parenthesized
    -- expressions have a distinct tag and do not form an implicit chain.
    if spark(ctx) and n.left.tag=='BinaryExpr' and comparisons[n.left.operator] and comparisons[n.operator] then
      local left,middle=scalar(n.left.left,bindings,ctx),scalar(n.left.right,bindings,ctx)
      require_repeatable(n.left.right,middle)
      return binary(n,'and',data_binary(n.left,left,middle,ctx),
        data_binary(n,middle,scalar(n.right,bindings,ctx),ctx),true)
    end
    return data_binary(n,scalar(n.left,bindings,ctx),scalar(n.right,bindings,ctx),ctx)
  elseif spark(ctx) and where_predicates[n.tag] then
    return where_predicate(n,n.tag,function(item) return scalar(item,bindings,ctx) end,true)
  elseif spark(ctx) and n.tag=='InExpression' then
    return data_membership(n,function(item) return scalar(item,bindings,ctx) end,ctx)
  end
  reject(n,'SEM-EXPRESSION','Unsupported DATA-step expression or operand type: '..(n.kind or n.tag))
end
local function data_step(ast,ctx)
  if #ast.outputs~=1 then reject(ast,'SEM-OUTPUT','Expected one DATA-step destination') end
  local target=dataset(ast.outputs[1],ctx)
  local member=ast.outputs[1].name.key
  if member=='_null_' or member=='_data_' or member=='_last_' then
    reject(ast,'SEM-OUTPUT','Special DATA destination '..member..' needs SAS session semantics')
  end
  local step={kind='data_step',span=ast.span,inputs={},statements={},final_versions={},
    output_targets={{name=target,span=ast.outputs[1].span}}}
  local order, bindings, positions={}, {}, {}
  local serial=0
  local function bind(name, typ, attr, st, source_name)
    if name=='' or name:find('%z') then reject(st,'SEM-NAME','Invalid output column name') end
    local key=name:lower()
    if key=='_n_' or key=='_error_' then reject(st,'SEM-AUTOMATIC','Automatic variable '..name..' requires DATA-step execution state') end
    if not positions[key] then positions[key]=#order+1 end
    serial=serial+1
    local col={name=name,source_name=source_name,type=typ,attributes=attr,version_id='v'..serial}
    order[positions[key]],bindings[key]=col,col
    return col
  end
  local where, projection = nil, {}
  for _,st in ipairs(ast.statements) do
    if st.kind=='SetStatement' then
      if #step.inputs>0 or #step.statements>0 or #st.sources~=1 or #st.controls>0 then
        reject(st,'SEM-SET','Only a single unconditional SET input before execution is integrated')
      end
      local ref=st.sources[1]
      local name=dataset(ref,ctx)
      if symbols.dataset_key(name)==symbols.dataset_key(target) then reject(st,'SEM-OVERWRITE','In-place DATA step needs a replacement strategy') end
      local input={name=name,span=ref.span,columns={}}
      for _,col in ipairs(columns_for(name,ref,ctx)) do
        input.columns[#input.columns+1]=bind(col.name,col.type,col.attributes,ref,col.source_name or col.name)
      end
      step.inputs[1]=input
    elseif st.kind=='Assignment' then
      if st.subscript then reject(st,'SEM-ARRAY','Array assignments require a Spark target') end
      local expr=scalar(st.value or st.expression,bindings,ctx)
      local old=bindings[st.target.key]
      if expr.type.kind=='boolean' or old and (old.type.kind~=expr.type.kind or
        old.type.kind=='character' and old.type.length~=expr.type.length) then
        reject(st,'SEM-ASSIGN','Assignment requires a SAS type, length or Boolean conversion')
      end
      local col=bind(old and old.name or spelling(st.target,ctx.options),expr.type,old and old.attributes,st)
      step.statements[#step.statements+1]={kind='assign',span=st.span,target=col,expr=expr}
    elseif st.kind=='WhereStatement' then
      if where then reject(st,'SEM-WHERE','Combining multiple WHERE statements is unsupported') end
      where=st
    elseif st.kind=='SubsettingIf' then
      local test=scalar(st.condition,bindings,ctx)
      if test.type.kind=='character' then reject(st,'SEM-IF','Expected a numeric condition') end
      step.statements[#step.statements+1]={kind='subset_if',span=st.span,test=test}
    elseif st.kind=='AttributeStatement' and (st.attribute=='KEEP' or st.attribute=='DROP') then
      if #st.options>0 or #st.entries==0 then reject(st,'SEM-PROJECTION','Expected an explicit variable list') end
      for _,item in ipairs(st.entries) do
        if item.kind~='Identifier' then reject(st,'SEM-PROJECTION','Expected an explicit variable name') end
        projection[#projection+1]={key=item.value.key,mode=st.attribute:lower(),node=st}
      end
    elseif st.kind~='CommentStatement' then
      reject(st,'SEM-DATA-UNSUPPORTED','No validated DATA-step plan for '..(st.attribute or st.kind))
    end
  end
  if where then
    local input=step.inputs[1]
    if not input then reject(where,'SEM-WHERE','WHERE needs a SET input') end
    local original={}
    for _,col in ipairs(input.columns) do original[col.name:lower()]=col end
    input.where=scalar(where.condition or where.expression,original,ctx)
    if input.where.type.kind=='character' then reject(where,'SEM-WHERE','Expected a numeric condition') end
  end
  local target_model=step.output_targets[1]
  local selected,mode={},nil
  for _,item in ipairs(projection) do
    local col=bindings[item.key]
    if not col then reject(item.node,'SEM-PROJECTION','Unknown output variable '..item.key) end
    if mode and mode~=item.mode then reject(item.node,'SEM-PROJECTION','Combined KEEP and DROP is unsupported') end
    mode=item.mode
    selected[item.key]=true
    target_model[item.mode]=target_model[item.mode] or {}
    table.insert(target_model[item.mode],col.name)
  end
  local visible={}
  for _,col in ipairs(order) do
    if not mode or (mode=='keep')==(selected[col.name:lower()]==true) then
      visible[#visible+1]={name=col.name,type=col.type,attributes=col.attributes}
    end
  end
  if #visible==0 then reject(ast,'SEM-OUTPUT','Output dataset has no columns') end
  step.final_versions=order
  return step, target, visible
end
local function set_option(target, mode, names, node)
  if target[mode] then reject(node,'SEM-DATASET-OPTION','Repeated '..mode..' option') end
  target[mode]=names
end

local function dataset_options(ref, ctx, output, set_input)
  local result={}
  for _,option in ipairs(ref.options or {}) do
    local mode=option.name.key
    local value=option.value
    if mode=='keep' or mode=='drop' then
      local names={}
      for _,item in ipairs(value.items) do
        if item.kind~='VariableRef' then reject(option,'SEM-PROJECTION','Expected explicit column names') end
        names[#names+1]=item.name.key
      end
      if #names==0 then reject(option,'SEM-PROJECTION','Empty dataset column list') end
      set_option(result,mode,names,option)
    elseif mode=='rename' then
      local names={}
      if not value.complete or #value.pairs==0 then reject(option,'SEM-PROJECTION','Expected RENAME name pairs') end
      for _,pair in ipairs(value.pairs) do
        if names[pair.from.key] then reject(option,'SEM-PROJECTION','Repeated RENAME source') end
        names[pair.from.key]=spelling(pair.to,ctx.options)
      end
      set_option(result,mode,names,option)
    elseif set_input and (mode=='firstobs' or mode=='obs') then
      local raw=value.raw:gsub('/%*.-%*/',' '):match('^%s*(.-)%s*$'):lower()
      local n=raw:match('^%d+$') and tonumber(raw)
      if mode=='obs' and raw=='max' then n='max'
      elseif not n or n>2147483647 or mode=='firstobs' and n==0 then
        reject(option,'SEM-DATASET-OPTION','Expected a valid Spark row bound for '..mode:upper())
      end
      set_option(result,mode,n,option)
    elseif mode=='where' and not output and value.expression then
      set_option(result,mode,value.expression,option)
    else reject(option,'SEM-DATASET-OPTION','Unsupported dataset option '..mode) end
  end
  if result.keep and result.drop then reject(ref,'SEM-PROJECTION','Combined KEEP and DROP is unsupported') end
  return result
end

local function projection(columns, options, node, ctx)
  local known, kept, dropped, result, seen={}, {}, {}, {}, {}
  for _,col in ipairs(columns) do known[col.name:lower()]=true end
  for _,entry in ipairs{{options.keep,kept},{options.drop,dropped}} do
    for _,key in ipairs(entry[1] or {}) do
      if not known[key] then
        if entry[2]~=dropped or ctx.options.dialect~='pyspark' then
          reject(node,'SEM-PROJECTION','Unknown column '..key)
        end
        local message='Ignoring DROP of unknown column '..key
        ctx.report({code='SEM-PROJECTION',severity='warning',span=node.span,message=message})
        ctx.drop_warnings[#ctx.drop_warnings+1]=message
      end
      entry[2][key]=true
    end
  end
  for key in pairs(options.rename or {}) do
    if not known[key] or dropped[key] or options.keep and not kept[key] then
      reject(node,'SEM-PROJECTION','Unknown or excluded RENAME column '..key)
    end
  end
  for _,col in ipairs(columns) do
    local key=col.name:lower()
    if not dropped[key] and (not options.keep or kept[key]) then
      local name=(options.rename or {})[key] or col.name
      if name=='' or name:find('%z') or seen[name:lower()] then
        reject(node,'SEM-PROJECTION','Invalid or duplicate output column '..name)
      end
      seen[name:lower()]=true
      result[#result+1]={name=name,source_name=col.source_name or col.name,
        type=col.type,attributes=col.attributes,version_id=col.version_id}
    end
  end
  if #result==0 then reject(node,'SEM-PROJECTION','Dataset projection has no columns') end
  return result
end

local function unique_keys(metadata)
  local keys=metadata.unique_by
  if type(keys)~='table' then return {} end
  return type(keys[1])=='string' and {keys} or keys
end

local function order_metadata(name,node,ctx)
  local key=symbols.dataset_key(name)
  local cached=ctx.observation_orders[key]
  if cached then return cached end
  -- A sequence supplied for an input snapshot cannot override a later
  -- in-place sort or restore a key rewritten by a DATA step. The replacement
  -- has only the order and uniqueness facts proved for its own columns.
  local output=ctx.outputs[key]
  local metadata=not (output and output.in_place) and ctx.options.observation_order
  if type(metadata)=='function' then
    local ref=symbols.dataset_ref(name)
    ref.span=node.span
    local ok,value=pcall(metadata,ref)
    if not ok then reject(node,'SEM-ORDER-METADATA','Observation order provider failed for '..name) end
    metadata=value
  elseif type(metadata)=='table' then
    metadata=metadata[key] or metadata[name:lower()] or metadata
  end
  if type(metadata)~='table' then metadata={} end
  if output and output.order_invalidated then
    metadata={}
  elseif output and output.inherited_order then
    local effective={}
    for field,value in pairs(metadata) do effective[field]=value end
    for field,value in pairs(output.inherited_order) do
      -- A supplied sequence for this output has priority over inference.
      if effective[field]==nil and not (field=='sequence' and metadata.key) then
        effective[field]=value
      end
    end
    metadata=effective
  elseif output and output.sort_order then
    local effective={}
    for field,value in pairs(metadata) do effective[field]=value end
    effective.sorted_by=output.sort_order.sorted_by
    effective.sequence=output.sort_order.sequence
    effective.synthetic_key=output.sort_order.synthetic_key
    effective.unique_by={}
    for _,group in ipairs{unique_keys(metadata),output.sort_order.unique_by} do
      for _,key_set in ipairs(group) do effective.unique_by[#effective.unique_by+1]=key_set end
    end
    metadata=effective
  end
  ctx.observation_orders[key]=metadata
  return metadata
end

-- An implicit single-SET step preserves relative order, even after filtering.
-- Match versions, not just names: an assignment can replace a key in the PDV.
local function inherit_set_order(input,outputs,ctx)
  local meta=order_metadata(input.name,input,ctx)
  if not (meta.sorted_by or meta.sequence or meta.key or meta.unique_by or meta.synthetic_key) then return end
  local physical={}
  for _,col in ipairs(input.columns) do
    physical[col.version_id]=col
  end
  for _,output in ipairs(outputs) do
    local names={}
    for _,col in ipairs(output.columns) do
      local source=physical[col.version_id]
      if source then names[(source.source_name or source.name):lower()]=col end
    end
    local function remap(terms,prefix)
      local result={}
      if type(terms)~='table' then return end
      for _,term in ipairs(terms) do
        local name=type(term)=='table' and term.name or term
        local mapped=type(name)=='string' and names[name:lower()]
        if not mapped then
          if prefix then break end
          return nil
        end
        result[#result+1]=type(term)=='table' and {name=mapped.name,descending=term.descending} or mapped.name
      end
      if #result>0 then return result end
    end
    local inherited={sorted_by=remap(meta.sorted_by,true),sequence=remap(meta.sequence)}
    if not meta.sequence and meta.stable and meta.unique and type(meta.key)=='string'
        and (meta.source=='metadata' or meta.source=='proven') then
      local key=names[meta.key:lower()]
      if key and key.type.kind=='numeric' then inherited.sequence={{name=key.name}} end
    end
    local synthetic=meta.synthetic_key or meta.synthetic and meta.key
    if type(synthetic)=='string' and names[synthetic:lower()] then
      inherited.synthetic_key=names[synthetic:lower()].name
    end
    for _,key in ipairs(unique_keys(meta)) do
      local mapped=remap(key)
      if mapped then
        inherited.unique_by=inherited.unique_by or {}
        table.insert(inherited.unique_by,mapped)
      end
    end
    if next(inherited) then output.inherited_order=inherited end
  end
end

local function sort_statement(ast,ctx)
  local refs,mode,equals,tagsort={}
  for _,option in ipairs(ast.options) do
    local name=option.name.key
    if (name=='DATA' or name=='OUT' or spark(ctx) and name=='DUPOUT') and not refs[name] and option.dataset then
      refs[name]=option.dataset
    elseif spark(ctx) and option.kind=='ProcOption' and not mode and
        (name=='NODUPKEY' or name=='NODUP' or name=='NODUPRECS') then
      mode=name=='NODUPKEY' and 'key' or 'record'
    elseif spark(ctx) and name=='TAGSORT' and not tagsort and option.kind=='ProcOption' then
      tagsort=true
      ctx.report({code='SEM-SORT-TAGSORT',severity='warning',span=option.span,
        message='TAGSORT is ignored on Spark. Spark manages sort memory and spill files.'})
    elseif spark(ctx) and name=='EQUALS' and not equals and option.kind=='ProcOption' then
      equals=true
    else
      reject(option,'SEM-SORT-OPTION','Unsupported or repeated PROC SORT option '..name)
    end
  end
  if not refs.DATA or not refs.OUT and not spark(ctx) then
    reject(ast,'SEM-SORT-OPTION',spark(ctx) and 'PROC SORT requires DATA=' or 'PROC SORT requires explicit DATA= and OUT= datasets')
  end
  if refs.DUPOUT and not mode then
    reject(refs.DUPOUT,'SEM-SORT-DUPOUT','DUPOUT= requires NODUPKEY, NODUP or NODUPRECS')
  end
  local by=ast.statements[1]
  if #ast.statements~=1 or not by.variables or by.notsorted or #by.variables==0 then
    reject(ast,'SEM-SORT-BY','PROC SORT requires one ordinary BY statement')
  end
  local source=dataset(refs.DATA,ctx,true)
  local target=refs.OUT and dataset(refs.OUT,ctx,true) or source
  local in_place=symbols.dataset_key(source)==symbols.dataset_key(target)
  if in_place then
    if not spark(ctx) then reject(refs.OUT,'SEM-OVERWRITE','In-place PROC SORT requires a replacement strategy') end
    -- Preserve the physical spelling, including an implicit WORK library.
    target=source
    if #(refs.DATA.options or {})>0 or refs.OUT and #(refs.OUT.options or {})>0 then
      reject(ast,'SEM-SORT-PROJECTION','Use a distinct OUT= for a PROC SORT with in-place dataset options')
    end
  end
  local duplicates=refs.DUPOUT and dataset(refs.DUPOUT,ctx,true)
  if duplicates then
    local key=symbols.dataset_key(duplicates)
    if key==symbols.dataset_key(source) or key==symbols.dataset_key(target) then
      reject(refs.DUPOUT,'SEM-OVERWRITE','DUPOUT= must differ from DATA= and OUT=')
    end
  end
  local input_options=dataset_options(refs.DATA,ctx,false)
  if input_options.where then reject(refs.DATA,'SEM-SORT-OPTION','PROC SORT input WHERE is unsupported') end
  local source_columns=columns_for(source,refs.DATA,ctx)
  local input=projection(source_columns,input_options,refs.DATA,ctx)
  local scope={}
  for i,col in ipairs(input) do
    col.version_id='v'..i
    scope[col.name:lower()]=col
  end
  local plan={kind='ProcSort',span=ast.span,validated=true,support_level=1,
    source={name=source,alias='__sas_sort_input'},target={name=target},columns={},by={}}
  if ctx.options.spark_fidelity=='idiomatic' then plan.input_width=#source_columns end
  if ctx.options.spark_fidelity=='idiomatic' and not ctx.options.spark_native_inputs then
    plan.input_types={}
    for _,field in ipairs(source_columns) do
      plan.input_types[(field.source_name or field.name):lower()]=
        field.type.semantic_kind=='reference_id' and 'bigint' or field.type.semantic_kind=='digest' and 'binary' or field.type.kind
    end
  end
  if in_place and mode then
    if ctx.options.spark_profile~='minio-delta' and ctx.options.spark_output_policy~='replace' then
      reject(ast,'SEM-SORT-REPLACE','In-place deduplication requires the minio-delta profile, Iceberg replacement or a distinct OUT=')
    end
    plan.target.mode='replace'
  end
  local metadata=order_metadata(source,refs.DATA,ctx)
  local physical={}
  for _,column in ipairs(source_columns) do physical[(column.source_name or column.name):lower()]=column end
  local key=type(metadata.key)=='string' and physical[metadata.key:lower()]
  local trusted=metadata.stable==true and metadata.unique==true and
    (metadata.source=='metadata' or metadata.source=='proven')
  local sequence={}
  if metadata.sequence then
    for _,term in ipairs(metadata.sequence) do
      local col=physical[term.name:lower()]
      if not col then sequence={};break end
      sequence[#sequence+1]={column={raw=col.source_name or col.name},qualifier=plan.source.alias,
        direction=term.descending and 'DESC' or 'ASC',descending=term.descending,
        character_length=col.type.kind=='character' and col.type.length or nil,partition_type=col.type}
    end
  elseif trusted and key and key.type.kind=='numeric' then
    sequence[1]={column={raw=key.source_name or key.name},qualifier=plan.source.alias,direction='ASC'}
  elseif mode and not metadata.key then
    -- A direct DATALINES frame has an exact physical input ordinal. Keep a
    -- private copy only if a sort needs it, never as a SAS data column.
    local producer=ctx.outputs[symbols.dataset_key(source)]
    local inline=producer and producer.inline_order
    if inline then
      local name=inline.ordinal.name
      while physical[name:lower()] do name=name..'_' end
      local target=inline.target
      target.properties=target.properties or {}
      target.properties.inline_order={name=name,version_id=inline.ordinal.version_id}
      plan.inline_order=name
      sequence[1]={column={raw=name},qualifier=plan.source.alias,direction='ASC'}
    end
  end
  local synthetic=metadata.synthetic_key or
    metadata.synthetic==true and type(metadata.key)=='string' and metadata.key
  if mode then
    if #sequence==0 and ctx.options.spark_fidelity=='idiomatic'
        and not (metadata.sequence or metadata.key) then
      plan.unordered_key=true
      plan.tie_columns={}
      ctx.report({code='SEM-SORT-TIES',severity='warning',span=ast.span,
        message=mode=='record' and ('NODUPRECS on '..source..' has no observation sequence. Ordering ties by row values can change adjacency and duplicate counts.') or
          'NODUPKEY on '..source..' has no observation sequence. '..(duplicates and
          'Ranking by row values for DUPOUT' or 'Spark may keep any matching row')..
          ' instead of the first SAS observation. Recompile with --observation-order order.csv to specify the original sequence.'})
    elseif #sequence==0 then
      reject(ast,'SEM-ORDER-REQUIRED','Sort deduplication requires a verified input observation sequence for '..source..
        ' (compiler option --observation-order order.csv)')
    else
      plan.stable_sequence={order_by=sequence,unique=true,nonnull=true,represents_input_order=true}
      plan.dedup_first_in_input_order=true
    end
    plan.nodupkey=mode=='key'
    plan.nodupkey_partition_validated=plan.nodupkey
    if mode=='record' then
      plan.record_columns={}
      for _,col in ipairs(input) do
        -- A synthetic import sequence describes order, not SAS record identity.
        if not synthetic or col.source_name:lower()~=synthetic:lower() then
          plan.record_columns[#plan.record_columns+1]={raw=col.source_name,type=col.type}
        end
      end
      if #plan.record_columns==0 then reject(ast,'SEM-SORT-OPTION','NODUP needs record columns') end
    end
    local helper='__sas_sort_window'
    while physical[helper] do helper=helper..'_' end
    plan.window_column=helper
  end
  local seen={}
  local variables=by.variables
  if #variables==1 and variables[1].name.key=='_all_' and not variables[1].name.quoted then
    if variables[1].descending then reject(by,'SEM-SORT-BY','DESCENDING _ALL_ is unsupported') end
    variables={}
    for _,col in ipairs(input) do
      if not synthetic or col.source_name:lower()~=synthetic:lower() then
        variables[#variables+1]={name={key=col.name:lower()}}
      end
    end
    if #variables==0 then reject(by,'SEM-SORT-BY','BY _ALL_ needs data columns') end
  end
  for _,key in ipairs(variables) do
    local col=scope[key.name.key]
    if not col or seen[key.name.key] then reject(by,'SEM-SORT-BY','Expected distinct BY columns from DATA=') end
    seen[key.name.key]=true
    if col.type.kind=='character' and not spark(ctx) then
      reject(by,'SEM-SORT-BY','SAS character sort keys require the Spark dialect')
    end
    plan.by[#plan.by+1]={column={raw=col.source_name},qualifier=plan.source.alias,descending=key.descending,
      direction=key.descending and 'DESC' or 'ASC',
      partition_type=col.type,
      character_length=col.type.kind=='character' and col.type.length or nil}
  end
  if plan.unordered_key then
    -- Use row values for unsequenced ranking, including untrimmed keys.
    for i,col in ipairs(input) do plan.tie_columns[i]=col.source_name end
  end
  local function output(ref,branch)
    local columns=projection(input,dataset_options(ref,ctx,true),ref,ctx)
    local output_names={}
    for _,col in ipairs(columns) do
      branch.columns[#branch.columns+1]={raw=col.source_name,alias=col.name}
      output_names[col.source_name:lower()]=col.name
    end
    local sort_order={sorted_by={},unique_by={}}
    for _,item in ipairs(plan.by) do
      local name=output_names[item.column.raw:lower()]
      if not name then break end
      sort_order.sorted_by[#sort_order.sorted_by+1]={name=name,descending=item.descending}
    end
    if plan.nodupkey and not branch.duplicates and #sort_order.sorted_by==#plan.by then
      local unique={}
      for i,item in ipairs(sort_order.sorted_by) do unique[i]=item.name end
      sort_order.unique_by[#sort_order.unique_by+1]=unique
      sort_order.sequence=sort_order.sorted_by
    elseif #sequence>0 and #sort_order.sorted_by==#plan.by then
      local ordered,seen={},{}
      for _,term in ipairs(sort_order.sorted_by) do
        ordered[#ordered+1]=term
        seen[term.name:lower()]=true
      end
      local complete=true
      for _,term in ipairs(sequence) do
        local name=output_names[term.column.raw:lower()]
        if not name then complete=false;break end
        if not seen[name:lower()] then
          ordered[#ordered+1]={name=name,descending=term.descending}
          seen[name:lower()]=true
        end
      end
      if complete then sort_order.sequence=ordered end
    end
    sort_order.synthetic_key=synthetic and output_names[synthetic:lower()] or nil
    for _,key in ipairs(unique_keys(order_metadata(source,refs.DATA,ctx))) do
      if type(key)=='table' and #key>0 then
        local mapped={}
        for _,name in ipairs(key) do
          local output_name=type(name)=='string' and output_names[name:lower()]
          if not output_name then break end
          mapped[#mapped+1]=output_name
        end
        if #mapped==#key then sort_order.unique_by[#sort_order.unique_by+1]=mapped end
      end
    end
    return {name=branch.target.name,columns=columns,sort_order=sort_order}
  end
  local outputs={output(refs.OUT or refs.DATA,plan)}
  if in_place then
    outputs[1].in_place=true
    if not mode then
      -- Preserve the original fields and descriptors. The consumers of the
      -- sort (BY, MERGE, LAG, retained state, etc.) emit their own ordering.
      local order=outputs[1].sort_order
      if not order.sequence then
        for _,key in ipairs(order.unique_by) do
          local covered=true
          for _,name in ipairs(key) do
            if not seen[name:lower()] then covered=false;break end
          end
          if covered then order.sequence=order.sorted_by;break end
        end
      end
      local keys={}
      for i,term in ipairs(order.sorted_by) do
        keys[i]=term.name..(term.descending and ' DESC' or ' ASC')
      end
      plan.order_note=('In-place PROC SORT on '..source..' supplies BY keys to later steps without physically sorting the table. '..
        'For ordered results, read with ORDER BY '..table.concat(keys,', ')..'.'):gsub('[%c]',' ')
      ctx.report({code='SEM-SORT-LOGICAL',severity=ctx.options.dialect=='pyspark' and 'warning' or 'info',span=ast.span,
        message=plan.order_note})
      outputs[1].logical_sort=true
    end
  end
  if duplicates then
    plan.dupout={target={name=duplicates},columns={},duplicates=true}
    outputs[2]=output(refs.DUPOUT,plan.dupout)
  end
  return {kind='proc',proc_kind='sort',span=ast.span,plan=plan,input={name=source,span=refs.DATA.span,
    columns=input},output_target=target,logical_sort=outputs[1].logical_sort},nil,nil,outputs
end

local function source_order(input,scope,node,ctx,sort_keys)
  local meta=order_metadata(input.name,node,ctx)
  local sequence=meta.sequence or sort_keys
  if sequence then
    local order={guarantee='derived',provenance='proc_sort',keys={}}
    for _,term in ipairs(sequence) do
      local col=scope[term.name:lower()]
      if not col then reject(node,'SEM-ORDER-REQUIRED','Keep the inherited sequence columns from '..input.name) end
      order.keys[#order.keys+1]={version_id=col.version_id,type=col.type,descending=term.descending,
        loop_index=term.loop_index}
    end
    return order
  end
  local col=type(meta.key)=='string' and scope[meta.key:lower()]
  if meta.stable~=true or meta.unique~=true or
      (meta.source~='metadata' and meta.source~='proven') or not col or col.type.kind~='numeric' then
    reject(node,'SEM-ORDER-REQUIRED','Supply a verified, unique numeric observation sequence for '..input.name)
  end
  return {guarantee='verified',provenance=meta.source,keys={{version_id=col.version_id}}}
end

local function column_index(columns,physical)
  local result={}
  for _,col in ipairs(columns) do
    result[(physical and (col.source_name or col.name) or col.name):lower()]=col
  end
  return result
end

-- Resolve positions on the original input, before KEEP/DROP/RENAME.
local function observation_slice(input,options,schema,ref,ctx,warn,ordered_export)
  local first,last=options.firstobs or 1,options.obs
  if last=='max' then last=nil end
  local bounded=first~=1 or last~=nil
  if not bounded and not ordered_export then return end
  local slice={offset=first-1,limit=last and math.max(0,last-first+1),keys={}}
  if slice.limit==0 then slice.offset=0;return slice end
  local meta=order_metadata(input.name,ref,ctx)
  local columns,used=column_index(schema),{}
  local function add(term)
    local name=type(term)=='table' and term.name or term
    local key=type(name)=='string' and name:lower()
    local col=columns[key]
    if not col then reject(ref,'SEM-ORDER-METADATA','Unknown observation key for '..input.name) end
    if used[key] then return end
    used[key]=true
    slice.keys[#slice.keys+1]={name=col.name,type=col.type,descending=type(term)=='table' and term.descending}
  end
  for _,term in ipairs(meta.sequence or meta.sorted_by or {}) do add(term) end
  local verified=meta.sequence and #slice.keys>0
  if not verified and meta.key and meta.stable and meta.unique and
      (meta.source=='metadata' or meta.source=='proven') then
    add(meta.key)
    verified=true
  end
  for _,key in ipairs(unique_keys(meta)) do
    local covered=#key>0
    for _,name in ipairs(key) do if not used[name:lower()] then covered=false end end
    if covered then verified=true end
  end
  if bounded and not verified then
    warn(ref,'SAS-ORDER-004','OBS/FIRSTOBS on '..input.name..
      ' lacks a verified observation sequence. Selected rows may vary. Supply a stable ordering key or tiebreaker.')
  end
  return slice
end

local function verify_by_sort(input,by,scope,ctx)
  local meta=order_metadata(input.name,by,ctx)
  local sorted=type(meta.sorted_by)=='table' and meta.sorted_by or {}
  for i,key in ipairs(by.variables) do
    local item=sorted[i]
    local name=type(item)=='table' and item.name or item
    local descending=type(item)=='table' and item.descending==true
    local col=scope[key.name.key]
    if not col or type(name)~='string' or name:lower()~=(col.source_name or col.name):lower() or
        descending~=(key.descending==true) then
      reject(by,'SEM-BY-SORT','Expected SAS BY sort order for '..input.name..' in observation_order.sorted_by')
    end
  end
end

local function merge_key_is_unique(input,by,scope,ctx)
  local meta=order_metadata(input.name,by,ctx)
  local by_columns={}
  for _,key in ipairs(by.variables) do
    local col=scope[key.name.key]
    if not col then return false end -- the MERGE key validator reports the missing field
    by_columns[(col.source_name or col.name):lower()]=true
  end
  for _,candidate in ipairs(unique_keys(meta)) do
    local covers=type(candidate)=='table' and #candidate>0
    if covers then
      for _,name in ipairs(candidate) do
        if type(name)~='string' or not by_columns[name:lower()] then covers=false;break end
      end
    end
    if covers then return true end
  end
  return false
end

-- Each explicit OUTPUT site outside a loop can contribute at most one row
-- per input observation. A second site for the same target breaks that fact.
local function inherit_output_order(step,outputs,ctx)
  local sites={}
  for _,st in ipairs(step.statements) do
    if st.kind=='counted_loop' and #st.outputs>0 then return end
    if st.kind=='output' then
      if #st.targets==0 then
        for _,out in ipairs(outputs) do sites[out.name]=(sites[out.name] or 0)+1 end
      else
        for _,name in ipairs(st.targets) do sites[name]=(sites[name] or 0)+1 end
      end
    end
  end
  local single={}
  for _,out in ipairs(outputs) do
    if sites[out.name]==1 then single[#single+1]=out end
  end
  if #single>0 then inherit_set_order(step.inputs[1],single,ctx) end
end

local function spark_procedure(ast,ctx)
  return procedures.build(ast,ctx,{
    project_output=function(option,columns)
      local ref=option.dataset
      local name=dataset(ref,ctx,true)
      if #(ref.options or {})==0 then return name,columns end
      local fields,positions={},{}
      for i,col in ipairs(columns) do
        fields[i]={name=col.name,type=col.type,attributes=col.attributes}
        positions[col.name:lower()]=i
      end
      local result=projection(fields,dataset_options(ref,ctx,true),ref,ctx)
      local source={}
      for i,col in ipairs(result) do
        source[i]={index=positions[col.source_name:lower()],name=col.source_name,alias=col.name}
        col.source_name=nil
      end
      return name,result,source
    end,
    export_input=function(ref)
      local name=dataset(ref,ctx,true)
      local opts=dataset_options(ref,ctx,false,true)
      local schema=columns_for(name,ref,ctx)
      local scan={dataset=name,columns={}}
      local warnings={}
      local function warn(node,code,message)
        warnings[code]=message
        ctx.report({code=code,severity='warning',span=node.span,message=message})
      end
      scan.slice=observation_slice({name=name},opts,schema,ref,ctx,warn,true)
      if opts.where then
        for i,col in ipairs(schema) do
          scan.columns[i]={name=col.name,type=col.type,version_id='export_'..i}
        end
        local condition=scalar(opts.where,column_index(scan.columns),ctx)
        if not truth(condition) then reject(ref,'SEM-WHERE','Expected a numeric or boolean WHERE') end
        scan.slice.condition=condition
      end
      return {source=name,scan=scan,fields=projection(schema,opts,ref,ctx)},warnings
    end,
    reject=reject, spelling=spelling, columns=columns_for,
    target=function(option,node,context)
      if not option or not option.dataset then
        reject(node,'SEM-PROC-DATASET','Expected an explicit procedure dataset option')
      end
      return dataset(option.dataset,context)
    end,
    by=function(name,st,scope,context)
      local result={}
      if not st then return result end
      if st.notsorted or #st.variables==0 then reject(st,'SEM-PROC-BY','Expected ordinary BY keys') end
      verify_by_sort({name=name},st,scope,context)
      for _,key in ipairs(st.variables) do result[#result+1]=scope[key.name.key] end
      return result
    end,
    sequence=function(name,scope,node,context)
      local meta=order_metadata(name,node,context)
      if meta.sequence then
        local order={}
        for _,term in ipairs(meta.sequence) do
          local col=scope[term.name:lower()]
          if not col then reject(node,'SEM-ORDER-REQUIRED','LET needs the inherited sort order of '..name) end
          order[#order+1]={name=col.source_name or col.name,type=col.type,descending=term.descending}
        end
        return order
      end
      local col=type(meta.key)=='string' and scope[meta.key:lower()]
      if not col or col.type.kind~='numeric' or meta.stable~=true or meta.unique~=true or
          (meta.source~='metadata' and meta.source~='proven') then
        reject(node,'SEM-ORDER-REQUIRED','LET requires a verified numeric observation sequence')
      end
      return {{name=col.source_name or col.name,type=col.type}}
    end,
  })
end

-- A left-preserving MERGE with a unique lookup emits at most one row per
-- left observation per destination when each has a single OUTPUT site.
local function inherit_merge_keys(step,outputs,ctx)
  local fields,sites={},{}
  for _,field in ipairs(step.merge.fields) do
    if field.left then fields[field.target.version_id]=field.target end
  end
  for _,st in ipairs(step.statements) do
    if st.kind=='counted_loop' then return end
    if st.kind=='output' then
      if #st.targets==0 then return end
      for _,target in ipairs(st.targets) do
        if sites[target] then return end
        sites[target]=st
      end
    end
  end
  local left=step.inputs[1]
  for _,out in ipairs(outputs) do
    local site=sites[out.name]
    local versions=site and column_index(site.output_versions)
    local mapped={}
    for _,col in ipairs(out.columns) do
      local field=fields[col.version_id]
      if field and (not versions or versions[field.name:lower()] and versions[field.name:lower()].version_id==field.version_id) then
        mapped[(field.source_name or field.name):lower()]=col.name
      end
    end
    local keys={}
    for _,key in ipairs(unique_keys(order_metadata(left.name,left,ctx))) do
      local names={}
      for i,name in ipairs(key) do
        if not mapped[name:lower()] then break end
        names[i]=mapped[name:lower()]
      end
      if #names==#key then keys[#keys+1]=names end
    end
    if #keys>0 then out.inherited_order={unique_by=keys} end
  end
end

-- A single OUTPUT inside a non-nested counted loop extends a proven input
-- sequence by the loop index. Never infer order from a physical Spark scan.
local function inherit_loop_order(step,outputs,ctx)
  if #outputs~=1 then return end
  local loop
  for _,st in ipairs(step.statements) do
    if st.kind=='output' then return end
    if st.kind=='counted_loop' then
      if loop or #st.outputs~=1 then return end
      loop=st
    end
  end
  if not loop or loop.condition then return end
  local increment=loop.increment
  local descending=increment.kind=='unary' and increment.operator=='-'
  if descending then increment=increment.operand end
  if increment.kind~='literal' or increment.macro_parts then return end
  for _,op in ipairs(loop.body) do if op.kind=='counted_loop' then return end end
  inherit_set_order(step.inputs[1],outputs,ctx)
  local out=outputs[1]
  local inherited=out.inherited_order
  out.inherited_order=nil
  if not inherited or not inherited.sequence then return end
  for _,col in ipairs(out.columns) do
    for _,field in ipairs(loop.fields) do
      if field.index and field.final.version_id==col.version_id then
        local keys,names=inherited.sequence,{}
        keys[#keys+1]={name=col.name,descending=descending or increment.value<0,loop_index=true}
        for i,key in ipairs(keys) do names[i]=key.name end
        out.inherited_order={sequence=keys,sorted_by=keys,unique_by={names}}
        return
      end
    end
  end
end

local function spark_data_step(ast,ctx,fold_retained)
  -- A plain, unconditional DO group is just a sequence of statements.
  local statements={}
  local function flatten(items)
    for _,st in ipairs(items) do
      if st.kind=='DoBlock' then flatten(st.statements)
      else statements[#statements+1]=st end
    end
  end
  flatten(ast.statements)
  local lookups
  statements,lookups=require('sas2pyspark.semantic.hash_lookup').expand(statements,ctx,{
    reject=reject,columns=columns_for,dataset=dataset,options=dataset_options,
    project=projection,order=order_metadata})
  -- A final conditional SYMPUTX is equivalent to selecting its matching
  -- rows, then capturing the last observation that reached the call.
  local function symputx(st)
    return st and st.kind=='CallStatement' and st.routine.key=='symputx'
  end
  local tail=statements[#statements]
  if tail and tail.kind=='IfStatement' and not tail.else_branch then
    local arm=tail.then_branch
    local calls=arm.kind=='DoBlock' and arm.statements or {arm}
    local all_calls=#calls>0
    for _,call in ipairs(calls) do
      if not symputx(call) then all_calls=false;break end
    end
    if all_calls then
      statements[#statements]={kind='SubsettingIf',condition=tail.condition,span=tail.span}
      for _,call in ipairs(calls) do statements[#statements+1]=call end
    end
  end
  local captures
  if ctx.options.dialect=='pyspark' and #ast.outputs==1 and ast.outputs[1].name.key=='_null_' and
      symputx(statements[#statements]) then
    captures={fields={}}
  end
  ast=setmetatable({statements=statements},{__index=ast})
  local step={kind='data_step',span=ast.span,inputs={},statements={},output_targets={},input_schema={}}
  local policy=ctx.options.dialect=='pyspark' and assignment_types.new(ctx,step,reject)
  local writes,plans={}
  local targets,bindings,keys,positions,declared,initials={}, {}, {}, {}, {}, {}
  local sums,skip,merge_flags,formats,informats,retained={},{},{},{},{},{}
  local loop_sums,loop_targets={},{}
  local labels,descriptors={},{}
  ctx.labels,ctx.step_formats,ctx.date_inputs=labels,formats,{}
  local step_arrays,hidden={},{}
  bindings[array_scope]=step_arrays
  local records=captures or #ast.outputs==1 and ast.outputs[1].name.key=='_null_' and
    ast.statements[#ast.statements] and
    (ctx.options.spark_profile=='minio-delta' and ast.statements[#ast.statements].kind=='PutVarying' or
     ctx.options.spark_fidelity=='idiomatic' and ast.statements[#ast.statements].kind=='PutList')
  local has_input=false
  local by_statement,by_position
  local self_updates={}
  local function reads_target(expr,key)
    if type(expr)~='table' then return false end
    if expr.tag=='VariableRef' then return expr.name.key==key end
    for field,child in pairs(expr) do
      if field~='span' and reads_target(child,key) then return true end
    end
    return false
  end
  -- FORMAT and LABEL are compile-time metadata, even in an untaken arm.
  local function metadata(st,outer_loop)
    if st.kind=='SumStatement' then
      local key=st.target.key
      if sums[key] or not outer_loop and loop_sums[key] then
        reject(st,'SEM-SUM-WRITES','Expected one sum statement per accumulator outside iterative DO')
      end
      if outer_loop then
        -- All nested loops in this observation share one PDV. Prepare a
        -- sum slot before the outer loop even when the body never runs.
        loop_sums[key]=loop_sums[key] or {}
        local targets=loop_targets[outer_loop] or {}
        loop_targets[outer_loop]=targets
        if not targets[key] then
          targets[key]=true
          targets[#targets+1]=st.target
        end
      else sums[key]={} end
    elseif not outer_loop and st.kind=='Assignment' and not st.subscript and
        reads_target(st.value or st.expression,st.target.key) then
      self_updates[st.target.key]=st
    end
    if policy and ctx.options.spark_fidelity=='idiomatic' and
        (st.kind=='Assignment' and not st.subscript or st.kind=='CountedDo') then
      writes[#writes+1]=st
    end
    if st.kind=='AttributeStatement' and st.attribute=='LABEL' then
      local entries=st.entries
      for i=1,#entries,3 do
        local a,eq,b=entries[i],entries[i+1],entries[i+2]
        local label=b and b.kind=='Literal' and literals.scan(b.value,1)
        if a.kind~='Identifier' or not eq or eq.kind~='Equals' or not label or label.kind~='string' then
          reject(st,'SEM-LABEL','Expected variable = quoted label')
        end
        labels[a.value.key]=label.value
      end
    elseif st.kind=='AttributeStatement' and (st.attribute=='FORMAT' or
        st.attribute=='INFORMAT' and ctx.options.spark_temporal_mode=='native') then
      local attributes=st.attribute=='FORMAT' and formats or informats
      local names={}
      for _,entry in ipairs(st.entries) do
        if entry.kind=='Identifier' then names[#names+1]=entry.value.key
        elseif entry.kind=='FormatSpec' and #names>0 then
          for _,key in ipairs(names) do attributes[key]=entry.value end
          names={}
        else reject(st,'SEM-FORMAT','Expected a variable list followed by a SAS format') end
      end
      for _,key in ipairs(names) do attributes[key]=false end
    elseif st.kind=='IfStatement' then
      metadata(st.then_branch,outer_loop)
      if st.else_branch then metadata(st.else_branch,outer_loop) end
    elseif st.kind=='SelectGroup' then
      for _,clause in ipairs(st.clauses) do metadata(clause.action,outer_loop) end
      if st.otherwise then metadata(st.otherwise,outer_loop) end
    elseif st.kind=='DoBlock' or st.kind=='CountedDo' or st.kind=='ConditionalDo' then
      if st.kind~='DoBlock' then outer_loop=outer_loop or st end
      for _,item in ipairs(st.statements) do metadata(item,outer_loop) end
    end
  end
  for position,st in ipairs(ast.statements) do
    metadata(st)
    if st.kind=='ByStatement' then
      if by_statement then reject(st,'SEM-BY-SOURCE','Expected only one BY statement') end
      by_statement,by_position=st,position
    elseif st.kind=='SetStatement' or st.kind=='MergeStatement' or st.kind=='InputStatement' then
      has_input=true
    end
  end
  local serial=0
  for _,ref in ipairs(ast.outputs) do
    local name=dataset(ref,ctx,true)
    local key=symbols.dataset_key(name)
    if targets[key] or ({_null_=not records,_data_=true,_last_=true})[ref.name.key] then
      reject(ref,'SEM-OUTPUT','Duplicate or special DATA destination '..name)
    end
    local target=dataset_options(ref,ctx,true)
    target.name,target.span=name,ref.span
    if captures then
      target.keep={}
      target.properties={put_record=true,symputx=captures}
    elseif records then
      target.keep={'_sas_record'}
      target.rename={_sas_record='line'}
      target.properties={put_record=true}
    end
    targets[key]=target
    step.output_targets[#step.output_targets+1]=target
  end
  local function version(name,typ,attr,source)
    serial=serial+1
    if ctx.options.spark_temporal_mode=='native' then
      local key=name:lower()
      local declared=calendar_type(typ,with_informat(with_format(attr,formats[key]),informats[key]),ctx)
      if source and declared~=typ then calendar_input(ctx,typ,declared.semantic_kind,ast) end
      typ=declared
    end
    return {name=name,type=typ,attributes=attr,source_name=source,version_id='v'..serial}
  end
  local iteration,nobs,end_flag,reference_assignment
  bindings[automatic_n]=function(node)
    local unique=ctx.options.spark_row_number=='unique'
    if unique and node~=reference_assignment then
      reject(node,'SEM-REFERENCE-ID','Unique _N_ requires a direct unconditional assignment. Use sequential mode for iteration logic.')
    end
    if not iteration then
      local target=version('iteration_number',unique and {kind='numeric',semantic_kind='reference_id'} or numeric)
      target.automatic=true
      iteration={span=node.span,target=target}
    end
    return iteration.target
  end
  local function reserve(key)
    if not positions[key] then
      keys[#keys+1]=key
      positions[key]=true
    end
  end
  local initialized_members={}
  local function bind(col,st)
    local key=col.name:lower()
    if initialized_members[key] then
      reject(st,'SEM-ARRAY-RETAIN','Writing initialized array member '..col.name..' requires state across input observations')
    end
    if key=='' or key:find('%z') or key=='_n_' or key=='_error_' then
      reject(st,'SEM-NAME','Invalid or automatic column '..col.name)
    end
    if nobs and key==nobs.name:lower() then reject(st,'SEM-SET','Cannot overwrite the NOBS variable') end
    if end_flag and key==end_flag.name:lower() then reject(st,'SEM-SET','Cannot overwrite the END variable') end
    if merge_flags[key] then
      if merge_flags[key]=='set' then reject(st,'SEM-SET-IN','Cannot write to SET IN= variable '..col.name) end
      reject(st,'SEM-MERGE-IN','Cannot write to MERGE IN= variable '..col.name)
    end
    if step_arrays[key] then reject(st,'SEM-ARRAY','Array name cannot also be a DATA-step variable: '..col.name) end
    reserve(key)
    bindings[key]=col
  end
  -- Share the same fixed-width blank / ordinary missing initialization
  -- for LENGTH and otherwise unbound FORMAT or INFORMAT variables.
  local function declare_missing(name,character,length,st)
    local typ={kind=character and 'character' or 'numeric',length=length}
    local col=version(spelling(name,ctx.options),typ,{length=length})
    if ctx.calendar_fields then col.initial_missing=true end
    col.pending_sum=sums[name.key]~=nil
    bind(col,st)
    local declaration={attribute=st.attribute,initial=col}
    declared[name.key]=declaration
    local expr={kind='missing',type=typ,missing_kind=character and 'blank' or '.',
      null_represents_ordinary_missing=true,span=st.span}
    initials[#initials+1]={kind='assign',span=st.span,target=col,expr=expr,declaration=declaration}
  end
  local function remember_descriptor(id,spec,st)
    -- A later SET or INPUT can supply the value. Reserve the original
    -- position now and resolve any remaining placeholders after binding.
    local key=id.key
    if not descriptors[key] then
      local char=spec:sub(1,1)=='$'
      local length=char and tonumber(spec:match('(%d+)%.%d*$')) or 8
      if length<1 or length>32767 then reject(st,'SEM-FORMAT','Invalid character width') end
      descriptors[key]={id=id,statement=st,type=char and {kind='character',length=length} or numeric}
    end
  end
  -- A read before assignment observes the declared missing value too.
  bindings[descriptor_scope]=function(key)
    local descriptor=descriptors[key]
    if not descriptor then return end
    declare_missing(descriptor.id,descriptor.type.kind=='character',descriptor.type.length or 8,descriptor.statement)
    return bindings[key]
  end
  local function declare_lengths(st)
    local entries,i=st.entries,1
    while i<=#entries do
      local names={}
      while entries[i] and entries[i].kind=='Identifier' do
        names[#names+1]=entries[i].value
        i=i+1
      end
      local character=entries[i] and entries[i].value=='$'
      if character then i=i+1 end
      local length=entries[i] and tonumber(entries[i].value)
      if #names==0 or not length or length%1~=0 or length<1 or length>32767 then
        reject(st,'SEM-LENGTH','Expected variable names followed by a numeric or character length')
      end
      if not character and length~=8 then
        reject(st,'SEM-LENGTH','Numeric LENGTH must be 8 to preserve SAS storage precision')
      end
      i=i+1
      for _,name in ipairs(names) do
        if bindings[name.key] or declared[name.key] then
          reject(st,'SEM-LENGTH','LENGTH must precede the first definition of '..name.raw)
        end
        declare_missing(name,character,length,st)
      end
    end
  end
  local function bind_input(col,st)
    local key=col.name:lower()
    if hidden[key] then reject(st,'SEM-ARRAY','Input name conflicts with an internal array element') end
    local declaration=declared[key]
    if declaration and not declaration.from_input then
      local declared_col=bindings[key]
      local input_length=col.type.length or (col.type.kind=='numeric' and 8)
      if declared_col.type.kind~=col.type.kind or declared_col.type.length~=input_length then
        reject(st,'SEM-LENGTH','LENGTH of input column '..col.name..' requires SAS storage conversion')
      end
      local attributes={}
      for name,value in pairs(col.attributes or {}) do attributes[name]=value end
      attributes.length=declared_col.type.length
      col.name,col.attributes=declared_col.name,attributes
      declaration.from_input=true
    end
    bind(col,st)
  end
  local function fit_assignment(value,typ,st)
    if policy then
      local original=value
      value=numeric_missing(value,typ)
      if st.kind=='Assignment' and not st.subscript then
        value=policy.fit(st,value,typ,value~=original)
      end
    end
    if typ.kind~=value.type.kind or typ.kind=='boolean' then
      reject(st,'SEM-ASSIGN','Incompatible SAS assignment type')
    end
    -- A DOUBLE null in an otherwise integral CASE widens the whole result
    -- before the loop's BIGINT store, irreversibly rounding large keys.
    if typ.semantic_kind=='reference_id' and value.kind=='missing' then
      value.type=typ
    end
    if typ.semantic_kind=='digest' then
      if value.type.semantic_kind=='digest' and value.type.length==typ.length then return value end
      return {kind='call',function_id='SAS_RESIZE',args={value},type=typ,
        resolved_signature={length=typ.length,binary=true},span=st.span,semantics={replay_safe=true}}
    end
    if typ.kind~='character' then return value end
    if ctx.options.dialect:lower()=='pyspark' and value.kind=='call' and
        (spark_runtime.cat[value.function_id] or value.function_id=='QUOTE') then
      return character_width(st,value,typ.length,'SAS_CHAR_FIT')
    end
    -- Fit each assignment to the destination slot before combining IF branches.
    if value.kind=='literal' and not value.value:find('[\128-\255]') then
      if value.macro_parts then value.macro_width=typ.length end
      local text=value.value:sub(1,typ.length)
      value.value=text..string.rep(' ',typ.length-#text)
      value.type=typ
    elseif value.type.length~=typ.length or value.function_id=='COALESCEC' then
      return character_width(st,value,typ.length,'SAS_CHAR_PAD')
    end
    return value
  end
  local remaining_members=arrays.max_members
  local remaining_bytes=arrays.max_character_bytes
  local remaining_new=arrays.max_new_members
  step_arrays['\0members']=function(list,prefix)
    local members={}
    for _,key in ipairs(keys) do
      local col=bindings[key]
      if col and not hidden[key] and (list=='all' or col.type.kind==list or
          list=='prefix' and key:sub(1,#prefix)==prefix) then
        local raw=col.name:match('^[a-zA-Z_][a-zA-Z_0-9]*$') and col.name or
          "'"..col.name:gsub("'","''").."'n"
        members[#members+1]={raw=raw,key=key}
      end
    end
    return members
  end
  local function declare_array(st)
    local array=arrays.declaration(st,reject,step_arrays['\0members'],remaining_members)
    remaining_members=remaining_members-array.size
    local key=array.name.key
    if step_arrays[key] or bindings[key] or key=='_n_' or key=='_error_' then
      reject(st,'SEM-ARRAY','Array name must be distinct from variables and other arrays: '..array.name.raw)
    end
    step_arrays[key]=array
    if array.temporary then
      for i=1,array.size do
        local name="array "..key.." "..i
        while bindings[name] or step_arrays[name] do name=name..'_' end
        array.members[i]={raw=name,key=name,quoted=false}
        hidden[name]=true
      end
    end
    -- Preflight all members before allocating padded literals. Existing
    -- bindings without initializers only reference their original columns.
    local function element_type(i,name)
      local old=bindings[name.key]
      if old then return old.type end
      local initial=array.values[i]
      local text=initial and initial.kind=='string' and initial.value
      return {kind=(array.character or text) and 'character' or 'numeric',
        length=array.length or (text and math.max(1,#text) or 8)}
    end
    for i,name in ipairs(array.members) do
      if not bindings[name.key] then
        remaining_new=remaining_new-1
        if remaining_new<0 then
          reject(st,'SEM-ARRAY','ARRAY declarations exceed the DATA step limit of '..arrays.max_new_members..' new variables')
        end
      end
      if not bindings[name.key] or array.values[i] then
        local typ=element_type(i,name)
        if typ.kind=='character' and typ.length then
          remaining_bytes=remaining_bytes-typ.length
          if remaining_bytes<0 then
            reject(st,'SEM-ARRAY','ARRAY initializations exceed the DATA step character storage limit of '..
              arrays.max_character_bytes..' bytes')
          end
        end
      end
    end
    local seen={}
    for i,name in ipairs(array.members) do
      local old=bindings[name.key]
      local initial=array.values[i]
      if initial and has_input and not array.temporary and old and
          (not declared[name.key] or declared[name.key].from_input or initialized_members[name.key]) then
        reject(st,'SEM-ARRAY-RETAIN','Initialized array members must be new variables')
      end
      local typ=element_type(i,name)
      if seen[name.key] or sums[name.key] or merge_flags[name.key] or hidden[name.key] and not array.temporary then
        reject(st,'SEM-ARRAY','Array must have distinct, ordinary element variables: '..name.raw)
      end
      seen[name.key]=true
      if typ.kind~='numeric' and typ.kind~='character' or typ.semantic_kind or
          array.character and typ.kind~='character' or typ.kind=='character' and not typ.length or
          array.type and (typ.kind~=array.type.kind or typ.kind=='character' and typ.length~=array.type.length) then
        reject(st,'SEM-ARRAY-TYPE','Array elements must have a common numeric or fixed-width character type')
      end
      array.type=array.type or (typ.kind=='numeric' and numeric or typ)
      if not old or initial then
        local col=old or version(spelling(name,ctx.options),typ,{length=typ.length})
        local expr=initial and (initial.kind~='missing' or typ.kind=='numeric') and
          fit_assignment(scalar(initial,bindings,ctx),typ,st) or sql_missing(typ,st,typ.length)
        if old then
          local found
          for _,op in ipairs(initials) do
            if op.target==old and op.declaration and not op.declaration.from_input then found=op;break end
          end
          if not found then
            reject(st,'SEM-ARRAY-RETAIN','Place an initialized ARRAY before executable statements that define its members')
          end
          found.expr=expr
        else
          bind(col,st)
          local declaration=not array.temporary and {}
          declared[name.key]=declaration or nil
          initials[#initials+1]={kind='assign',span=st.span,target=col,expr=expr,declaration=declaration}
        end
      end
      if has_input and array.temporary then
        bindings[name.key].initial_array_value=true
      elseif has_input and #array.values>0 then
        initialized_members[name.key]=true
      end
    end
  end
  local function test(node,scope)
    local expr=scalar(node,scope or bindings,ctx)
    if not truth(expr) then reject(node,'SEM-IF','Expected a numeric or Boolean condition') end
    return expr
  end
  local function by_plan(st,scope)
    local prefix,flags,seen={}, {}, {}
    for i,entry in ipairs(st.variables) do
      local key=entry.name.key
      local col=scope[key]
      if not col or seen[key] then reject(st,'SEM-BY-KEY','Expected distinct BY columns from the input') end
      seen[key]=true
      prefix[i]=col
      for _,which in ipairs{'FIRST','LAST'} do
        local edge=version(which..'.'..key,numeric)
        local lookup='\0'..which..'.'..key
        bindings[lookup]=edge
        flags[#flags+1]={target=edge,depth=i,direction=which=='FIRST' and 'previous' or 'next'}
      end
    end
    step.by_plan={span=st.span,prefix=prefix,candidates=flags,notsorted=st.notsorted}
  end
  local function warn(st,code,message)
    step.warnings=step.warnings or {}
    if step.warnings[code] then return end
    step.warnings[code]=message
    ctx.report({code=code,severity='warning',span=st.span,message=message})
  end
  local single_set_schema,merge_order_schema
  local merge_carried={}
  -- MERGE IN= markers describe membership of the entire BY group, even
  -- after one input is exhausted. Track frozen IF decisions by version.
  local merge_constants={}
  local function group_constant(expr)
    if expr.kind=='variable' then return merge_constants[expr.version_id] end
    if expr.kind=='unary' then return group_constant(expr.operand) end
    if expr.kind=='binary' then return group_constant(expr.left) and group_constant(expr.right) end
    return expr.kind=='literal' or expr.kind=='missing'
  end
  local function require_order(st,full_merge,sort_keys,queue)
    if step.inline then return step.inline.order end
    local first=step.inputs[1]
    if not first then
      reject(st,'SEM-ORDER-REQUIRED','Observation-order operations require SET input or an eligible MERGE')
    end
    if #step.inputs>1 and not step.merge then
      -- Number each input independently. Their sequences need not have
      -- matching names or ranges. The source ordinal breaks ties between
      -- inputs for both concatenation and BY interleaving.
      if step.concatenation_order then return step.concatenation_order end
      local order={guarantee='derived',provenance='set',keys={}}
      if step.by_plan then
        for i,col in ipairs(step.by_plan.prefix) do
          order.keys[i]={version_id=col.version_id,type=col.type,descending=by_statement.variables[i].descending}
        end
      end
      local function ordinal(name,property)
        while bindings[name] do name=name..'_' end
        local col=version(name,numeric)
        col.automatic,col[property]=true,true
        step.input_schema[#step.input_schema+1]=col
        order.keys[#order.keys+1]={version_id=col.version_id,type=numeric}
      end
      ordinal('__sas_set_input','set_input')
      ordinal('__sas_set_position','set_position')
      for _,input in ipairs(step.inputs) do
        local local_order=source_order(input,column_index(input.columns,true),st,ctx)
        local position=version('__sas_source_position',numeric)
        position.automatic=true
        input.position={order=local_order,target=position}
      end
      step.concatenation_order=order
      return order
    end
    if not step.merge then
      -- A SET projection can hide the tie breaker required by a downstream
      -- window. Read it privately, without binding it as a SAS variable.
      if single_set_schema then
        local input=first
        local meta=order_metadata(input.name,input,ctx)
        local fallback=queue and (queue~='counter' or #(meta.sorted_by or {})>0)
        if fallback and ctx.options.spark_fidelity=='idiomatic' and not meta.sequence and not meta.key then
          -- A reproducible value order is reviewable, but cannot recover SAS row order.
          sort_keys={}
          local sorted={}
          for _,term in ipairs(meta.sorted_by or {}) do
            sort_keys[#sort_keys+1]=type(term)=='table' and term or {name=term}
            sorted[sort_keys[#sort_keys].name:lower()]=true
          end
          for _,col in ipairs(input.columns) do
            local name=col.source_name or col.name
            if not sorted[name:lower()] then sort_keys[#sort_keys+1]={name=name} end
          end
          if queue=='counter' then
            warn(st,'SAS-ORDER-003','Row counter on '..input.name..
              ' breaks sort ties using input values. Tied rows may receive different numbers than in SAS.')
          else
            local operation=queue=='end' and 'END=' or queue=='symputx' and 'CALL SYMPUTX' or 'LAG/DIF'
            warn(st,'SAS-ORDER-003',operation..' on '..input.name..' uses declared sort keys followed by input values. Verify the business sequence before use.')
          end
        end
        local needed={}
        if meta.sequence or sort_keys then
          for _,term in ipairs(meta.sequence or sort_keys) do needed[term.name:lower()]=true end
        elseif type(meta.key)=='string' and meta.stable and meta.unique then needed[meta.key:lower()]=true end
        local present=column_index(step.input_schema,true)
        local helper_name='__sas_iteration_order'
        for _,col in ipairs(single_set_schema) do
          local physical=col.source_name or col.name
          local key=physical:lower()
          if needed[key] and not present[key] then
            while bindings[helper_name] do helper_name=helper_name..'_' end
            local helper=version(helper_name,col.type,nil,physical)
            helper.automatic=true
            input.columns[#input.columns+1]=helper
            step.input_schema[#step.input_schema+1]=helper
            helper_name=helper_name..'_'
          end
        end
      end
      return source_order(first,column_index(step.input_schema,true),st,ctx,sort_keys)
    end
    if step.merge.sequential then
      local spec=step.merge.sequential
      spec.position=spec.position or version('__sas_merge_position',numeric)
      local keys={}
      for i,col in ipairs(step.by_plan.prefix) do
        keys[i]={version_id=col.version_id,type=col.type,descending=step.by_plan.sort[i].descending}
      end
      keys[#keys+1]={version_id=spec.position.version_id,type=numeric}
      return {guarantee='derived',provenance='merge',keys=keys}
    end
    local driver=step.merge.right_only and 'right' or 'left'
    if step.merge.right_only then first=step.inputs[2] end
    local sequence_columns={}
    for _,field in ipairs(step.merge.fields) do
      if field[driver] then
        local col=field.target
        sequence_columns[(col.source_name or col.name):lower()]=col
      end
    end
    -- Carry any order columns excluded by KEEP/DROP privately through
    -- the join so they never become SAS variables.
    if merge_order_schema then
      local meta=order_metadata(first.name,st,ctx)
      local terms=meta.sequence or (meta.key and {{name=meta.key}}) or {}
      for _,term in ipairs(terms) do
        local key=term.name:lower()
        local source=merge_order_schema[key]
        if source and not sequence_columns[key] then
          local physical=source.source_name or source.name
          local name='__sas_merge_order_'..(serial+1)
          while bindings[name] do name=name..'_' end
          local col=version(name,source.type,nil,physical)
          first.columns[#first.columns+1]=col
          for _,pair in ipairs(step.merge_plans) do
            local input=col.version_id
            col=version(name,source.type,nil,physical)
            pair.fields[#pair.fields+1]={target=col,[driver]=input}
          end
          sequence_columns[key]=col
        end
      end
    end
    local order=source_order(first,sequence_columns,st,ctx)
    if full_merge or not step.merge.left_only then
      local by=step.by_plan
      local ordered={}
      for i,col in ipairs(by.prefix) do
        ordered[i]={version_id=col.version_id,type=col.type,descending=by.sort[i].descending}
      end
      for _,key in ipairs(order.keys) do ordered[#ordered+1]=key end
      order.guarantee,order.keys='derived',ordered
    end
    return order
  end
  local loop_initials={}
  local function initialize_loop_column(col,st)
    local key=col.name:lower()
    if declared[key] and declared[key].initial then return declared[key].initial end
    if not loop_initials[key] then
      local initial=version(col.name,col.type,col.attributes)
      local expr={kind='missing',type=col.type,
        missing_kind=col.type.kind=='character' and 'blank' or '.',
        null_represents_ordinary_missing=true,span=st.span}
      initials[#initials+1]={kind='assign',span=st.span,target=initial,expr=expr}
      loop_initials[key]=initial
    end
    return loop_initials[key]
  end
  local function reset_sum(st,guard,resolved,sum)
    local key=st.target.key
    local old=bindings[key]
    local declaration=declared[key]
    if sum.done or sum.reset or old and
        (not declaration or declaration.from_input or old.type.kind~='numeric') then
      reject(st,'SEM-SUM-WRITES','Expected at most one pre-update reset for a new numeric sum accumulator')
    end
    local expr=resolved or scalar(st.value or st.expression,bindings,ctx)
    if expr.type.kind~='numeric' then reject(st,'SEM-SUM-TYPE','Accumulator reset requires a numeric value') end
    sum.reset={guard=guard or {kind='literal',value=1,type=numeric,span=st.span},value=expr}
    reserve(key)
  end
  local function sum_statement(st,guard)
    local key=st.target.key
    local old=bindings[key]
    if old and (not declared[key] or declared[key].from_input or old.type.kind~='numeric') then
      reject(st,'SEM-SUM-WRITES','Sum statement requires a new numeric accumulator')
    end
    local sum=sums[key]
    local expr=scalar(st.value,bindings,ctx)
    if not truth(expr) then reject(st,'SEM-SUM-TYPE','Sum statement requires a numeric expression') end
    if guard then
      -- A skipped sum keeps the previous value, including a same-row reset.
      if expr.type.kind=='boolean' then
        expr={kind='conditional',test=expr,type=numeric,span=st.span,
          if_true={kind='literal',value=1,type=numeric,span=st.span},
          if_false={kind='literal',value=0,type=numeric,span=st.span}}
      end
      expr={kind='conditional',test=guard,if_true=expr,
        if_false={kind='literal',value=0,type=numeric,span=st.span},type=numeric,span=st.span}
    end
    local col=version(old and old.name or spelling(st.target,ctx.options),numeric,old and old.attributes)
    -- Only an unconditional row number can use the idiomatic sort-tie
    -- fallback. Keep the verified sequence requirement for running totals.
    local counter=not sum.reset and expr.kind=='literal' and expr.type==numeric and expr.value==1 and not expr.macro_parts
    sum.operation={kind='ordered_sum',span=st.span,target=col,expr=expr,reset=sum.reset,
      order=require_order(st,false,nil,counter and 'counter')}
    bind(col,st)
    sum.done=true
    step.statements[#step.statements+1]=sum.operation
  end
  local function array_assignment(st,guard,body)
    local array=step_arrays[st.target.key]
    if not array then reject(st,'SEM-ARRAY','Undeclared array '..st.target.raw) end
    local args={st.subscript,table.unpack(st.extra_indices or {})}
    local index=array_position(st,args,array,function(arg) return scalar(arg,bindings,ctx) end)
    local expr=fit_assignment(scalar(st.value,bindings,ctx),array.type,st)
    local statements=body or step.statements
    local function variable(col)
      return {kind='variable',name=col.name,version_id=col.version_id,type=col.type,span=st.span}
    end
    local function choose(test,yes,no)
      return {kind='conditional',test=test,if_true=yes,if_false=no,type=yes.type,span=st.span}
    end
    local function temporary(name,value)
      local col=version(name,value.type)
      statements[#statements+1]={kind='assign',span=st.span,target=col,expr=value,temporary=true}
      return variable(col)
    end
    local first,last=1,#array.members
    local dynamic=type(index)~='number'
    if dynamic then
      if guard then
        index=choose(guard,index,sql_missing(numeric,st))
        expr=choose(guard,expr,sql_missing(array.type,st,array.type.length))
      end
      index=temporary('array subscript',index)
      expr=temporary('array value',expr)
    else first,last=index,index end
    for i=first,last do
      local key=array.members[i].key
      local old=bindings[key]
      -- A static per-row overwrite before the first read makes this cell
      -- independent of the previous observation. Check after resolving
      -- the RHS so a self-read cannot masquerade as a reset.
      if array.temporary and has_input and old.initial_array_value and
          (old.accessed or dynamic or guard or body) then
        reject(st,'SEM-ARRAY-RETAIN','Reset the temporary member unconditionally before reading or updating it across observations')
      end
      if merge_carried[key] then
        reject(st,'SEM-MERGE-UPDATE','Unsupported array write to carried MERGE field '..old.name)
      end
      if retained[key] or old.type.kind~=array.type.kind or old.type.semantic_kind then
        reject(st,'SEM-ARRAY-TYPE','Unsupported array write to '..old.name)
      end
      local test=guard
      if dynamic then
        test=binary(st,'=',index,{kind='literal',type=numeric,value=i,span=st.span},true)
      end
      local col=version(old.name,old.type,old.attributes)
      bind(col,st)
      local value=test and choose(test,expr,variable(old)) or expr
      statements[#statements+1]={kind='assign',span=st.span,target=col,expr=value}
    end
  end
  local function assignment_value(expr,st)
    if expr.type.kind~='boolean' or ctx.options.spark_fidelity~='idiomatic' then return expr end
    return {kind='conditional',test=expr,type=numeric,span=st.span,
      if_true={kind='literal',value=1,type=numeric,span=st.span},
      if_false={kind='literal',value=0,type=numeric,span=st.span}}
  end
  local function preview(st)
    local scope={[array_scope]=step_arrays,[automatic_n]=function() return {type=numeric} end}
    for key,col in pairs(bindings) do
      if type(col)=='table' and col.type then
        scope[key]={name=col.name,type=col.type,attributes=col.attributes,version_id=col.version_id}
      end
    end
    for key,descriptor in pairs(descriptors) do
      scope[key]=scope[key] or {name=descriptor.id.raw,type=descriptor.type,
        attributes={format=formats[key],informat=informats[key]}}
    end
    local probe={options=ctx.options,formats=ctx.formats,step_formats=formats,labels=labels,
      runtime_bindings=ctx.runtime_bindings,step=ast}
    probe.queue_call=function(call,name)
      local argument=scalar(call.arguments[1],scope,probe)
      return {kind='variable',type=name=='DIF' and numeric or argument.type}
    end
    return assignment_types.preview(writes,st,scope,function(item,bindings)
      return assignment_value(scalar(item.value or item.expression,bindings,probe),item)
    end)
  end
  local function queue_resolver(queue_guard)
    return function(call,name,depth)
      if queue_guard and single_set_schema then
        local order=order_metadata(step.inputs[1].name,call,ctx)
        if not order.sequence and not order.key then
          reject(call,'SEM-LAG-CONTEXT','Conditional LAG and DIF require a known observation order')
        end
      end
      if #call.arguments~=1 or depth<1 or depth>2147483647 then
        reject(call,'SEM-LAG-ARG','Expected one LAG/DIF argument and a positive queue depth')
      end
      local expr=scalar(call.arguments[1],bindings,ctx)
      if name=='DIF' and expr.type.kind~='numeric' or
          expr.type.kind~='numeric' and expr.type.kind~='character' then
        reject(call,'SEM-LAG-TYPE','DIF requires numeric input and LAG requires numeric or character input')
      end
      if queue_guard then
        -- The window also visits rows outside the branch. Do not evaluate
        -- the argument there (it can contain a checked array subscript).
        expr={kind='conditional',test=queue_guard,if_true=expr,type=expr.type,span=call.span,
          if_false=sql_missing(expr.type,call,expr.type.length)}
      end
      local target=version('__sas_queue',name=='DIF' and numeric or expr.type)
      step.statements[#step.statements+1]={kind='ordered_value',mode='queue',span=call.span,
        target=target,expr=expr,guard=queue_guard,order=require_order(call,false,nil,true),depth=depth,difference=name=='DIF'}
      return {kind='variable',name=target.name,version_id=target.version_id,type=target.type,span=call.span}
    end
  end
  local function assignment(st,guard,otherwise,body,resolved)
    if st.subscript then return array_assignment(st,guard,body) end
    local key=st.target.key
    if bindings[key] and (bindings[key].nobs or bindings[key].end_of_input) then
      reject(st,'SEM-SET','Cannot write to a SET control variable: '..st.target.raw)
    end
    if hidden[key] then reject(st,'SEM-ARRAY','Assignment name conflicts with an internal array element') end
    if sums[key] then
      if otherwise or body then reject(st,'SEM-SUM-WRITES','Unsupported branch or loop write to sum accumulator '..st.target.raw) end
      return reset_sum(st,guard,resolved,sums[key])
    end
    local old=bindings[key]
    local acc=loop_sums[key]
    if acc and not body then
      if acc.carried then
        reject(st,'SEM-SUM-WRITES','A carried DO sum cannot be reassigned after its loop')
      elseif guard and not otherwise and (not old or declared[key] and old==declared[key].initial) then
        return reset_sum(st,guard,resolved,acc)
      end
      acc.reset=nil
    end
    local value=st.value or st.expression
    if value and value.tag=='FunctionCall' and value.name.key=='sas_substr_assign' and not old then
      old=initialize_loop_column({name=spelling(st.target,ctx.options),type={kind='character',length=8}},st)
      bind(old,st)
    end
    local merge=merge_carried[key]
    local carry=merge and old.retained or not fold_retained and retained[key]
    if merge and (merge.updated or carry.read or body) then
      reject(st,'SEM-MERGE-UPDATE','A carried MERGE field requires a single update before any other read: '..old.name)
    end
    if fold_retained and retained[key] and body then
      reject(st,'SEM-RETAIN-UPDATE','Retained updates inside an iterative DO require an interleaved loop and observation scan')
    end
    if not merge and carry and (carry.updated or carry.read or body or otherwise) then
      reject(st,'SEM-RETAIN-UPDATE','RETAIN supports one update with no earlier read of the retained value')
    end
    if not body then ctx.queue_call=queue_resolver(guard) end
    if not guard and not body and not carry then reference_assignment=value end
    local expr=(resolved or scalar(st.value or st.expression,bindings,ctx))
    reference_assignment=nil
    local alternate
    if otherwise then
      if not body then ctx.queue_call=queue_resolver({kind='unary',operator='not',operand=guard,type=boolean,span=guard.span}) end
      alternate=scalar(otherwise.value or otherwise.expression,bindings,ctx)
    end
    ctx.queue_call=nil
    if merge then
      if carry.read and otherwise then
        reject(st,'SEM-MERGE-UPDATE','Unsupported conditional recurrence on MERGE field '..old.name)
      end
      if not carry.read and (not guard or otherwise or group_constant(guard)) then
        -- Each group either overwrites the field on every row or keeps
        -- the original merge result throughout. No row needs a prior update.
        merge_carried[key],carry=nil,nil
      end
    end
    local accumulate,round_unit,extreme
    if carry and carry.read then
      local update=expr
      if expr.kind=='call' and expr.function_id=='ROUND' then
        round_unit=numeric_functions.constant_numeric(expr.args[2])
        update=round_unit and expr.args[1] or expr
      end
      if (not guard or not round_unit) and update.kind=='binary' and update.type.kind=='numeric' then
        local left,right=update.left,update.right
        if left.version_id==old.version_id and (update.operator=='+' or update.operator=='-') then
          accumulate=update.operator=='-' and
            {kind='unary',operator='-',operand=right,type=numeric,span=st.span} or right
        elseif right.version_id==old.version_id and update.operator=='+' then
          accumulate=left
        end
      end
      if update.kind=='call' and (update.function_id=='MAX' or update.function_id=='MIN') and
          #update.args==2 and not round_unit then
        local left,right=update.args[1],update.args[2]
        if left.version_id==old.version_id then accumulate=right
        elseif right.version_id==old.version_id then accumulate=left end
        extreme=update.function_id:lower()
      end
      local function uses_old(value)
        if type(value)~='table' then return false end
        if value.version_id==old.version_id then return true end
        for _,child in pairs(value) do
          if uses_old(child) then return true end
        end
        return false
      end
      if not accumulate or carry.reads~=1 or uses_old(accumulate) then
        if merge then
          reject(st,'SEM-MERGE-UPDATE','Expected MERGE field self-addition, subtraction, MAX or MIN for '..old.name)
        end
        reject(st,'SEM-RETAIN-UPDATE','Expected retained self-addition, subtraction, MAX or MIN')
      end
    end
    expr=assignment_value(expr,st)
    -- A retained slot may first receive a calendar value after its missing
    -- initializer. All reads of that slot (including an earlier chain link)
    -- share its private type. Never mutate the common numeric literal type.
    local slot=retained[key] and retained[key].calendar_slot
    if slot and not slot.semantic_kind then
      local source=(extreme and accumulate or expr).type
      if source.semantic_kind=='date' or source.semantic_kind=='datetime' then
        slot.semantic_kind,slot.representation=source.semantic_kind,'sas'
      end
    end
    -- A preceding numeric FORMAT or INFORMAT fixes the type before the
    -- first assignment. In particular a blank THEN arm is numeric missing,
    -- even if the first nonmissing value appears only in a later ELSE DO.
    local descriptor=not old and descriptors[key]
    local typ=old and old.type or expr.type
    if policy and not resolved and (not old or declared[key] and declared[key].initial==old and
        not declared[key].from_input and declared[key].attribute) then
      local explicit=old and old.type or descriptor and descriptor.type
      if not explicit and not plans and ctx.options.spark_fidelity=='idiomatic' and assignment_types.blank(expr) then
        plans=preview(st)
      end
      typ=policy.define(st,expr,plans and plans[key],explicit)
    end
    local attributes=old and old.attributes
    -- A SET variable keeps its PDV slot. SAS converts the function result
    -- back to that slot's type, preserving earlier reads and column metadata.
    if ctx.options.spark_fidelity=='idiomatic' and single_set_schema and old and
        not (guard or body or carry or declared[key]) and expr.kind=='call' and
        ((expr.function_id=='INPUT' and typ.kind=='character' and expr.type.kind=='numeric') or
         (expr.function_id=='PUT' and typ.kind=='numeric' and expr.type.kind=='character')) and
        expr.args[1].version_id==old.version_id then
      local text=typ.kind=='character'
      local width=text and math.min(typ.length,32) or 32
      ctx.report({code='SEM-IMPLICIT-CONVERSION',severity='warning',span=st.span,
        message=expr.function_id..' result converted back to '..typ.kind..' for '..old.name..
          '. Use a new variable for an intentional type change.'})
      expr={kind='call',function_id=text and 'PUT' or 'INPUT',args={expr},
        type=text and {kind='character',length=width} or numeric,span=st.span,
        resolved_signature={family='BEST',width=width,decimals=0},semantics={replay_safe=true}}
    end
    if expr.type.semantic_kind=='digest' and typ.kind=='character' then
      typ={kind='character',length=typ.length,semantic_kind='digest'}
    end
    expr=fit_assignment(expr,typ,st)
    if carry then
      if not merge and guard and not accumulate and not otherwise and self_updates[key] and typ.kind=='numeric' then
        if carry.reset then reject(st,'SEM-RETAIN-UPDATE','Expected at most one reset before a retained update') end
        carry.reset={guard=guard,value=expr}
        return
      end
      if carry.reset and not accumulate then
        reject(st,'SEM-RETAIN-UPDATE','Expected an unconditional retained update after the reset')
      end
      if accumulate and guard and has_input then
        local skipped=extreme and sql_missing(numeric,st) or {kind='literal',value=0,type=numeric,span=st.span}
        accumulate={kind='conditional',test=guard,if_true=accumulate,if_false=skipped,
          type=ctx.calendar_fields and extreme and accumulate.type or numeric,span=st.span}
        guard=nil
      end
      if not step.inline and #step.inputs==0 then
        if guard then
          expr={kind='conditional',test=guard,if_true=expr,if_false=carry.initial,type=typ,span=st.span}
        end
        guard,accumulate=nil,nil
      end
      local col=version(old.name,typ,old.attributes)
      bind(col,st)
      carry.updated=true
      if guard or accumulate then
        local order=require_order(st,merge~=nil)
        if merge then
          -- A MERGE input variable is retained only until its next read
          -- or the end of this BY group. A real read of missing also resets it.
          merge.updated=true
          order.partition_prefix=#step.by_plan.prefix
          if merge.repeated then
            local name='__sas_merge_read_'..old.version_id
            while bindings[name] do name=name..'_' end
            local segment=version(name,numeric)
            merge.field.read_segment=segment
            order.partition_prefix=order.partition_prefix+1
            table.insert(order.keys,order.partition_prefix,{version_id=segment.version_id,type=numeric})
          end
        end
        step.statements[#step.statements+1]={kind='ordered_value',
          mode=extreme and 'retain_'..extreme or round_unit and 'retain_fold' or accumulate and 'retain_sum' or 'retain',
          span=st.span,target=col,expr=accumulate or expr,guard=guard,initial=carry.initial,
          reset=carry.reset,round_unit=round_unit,
          round_unit_expr=round_unit and expr.args[2],order=order}
      else
        step.statements[#step.statements+1]={kind='assign',span=st.span,target=col,expr=expr}
      end
      return
    end
    if guard then
      local no
      if otherwise then
        no=fit_assignment(assignment_value(alternate,otherwise),typ,otherwise)
        if expr.kind=='missing' and no.type.semantic_kind=='reference_id' then
          typ=no.type
          expr=fit_assignment(expr,typ,st)
        end
      else
        local initial=old or initialize_loop_column({name=spelling(st.target,ctx.options),type=typ},st)
        no={kind='variable',name=initial.name,version_id=initial.version_id,type=initial.type,span=st.span}
      end
      if ctx.options.spark_temporal_mode=='native' and not typ.semantic_kind then
        local previous=not otherwise and old and old.initial_missing and {kind='missing'} or no
        typ=calendar_choice({expr,previous},1) or typ
      end
      expr={kind='conditional',test=guard,if_true=expr,if_false=no,type=typ,span=st.span}
    end
    if typ.kind=='numeric' and not (plans and plans[key] and plans[key].numeric==typ) then
      typ=expr.type
      if expr.kind=='variable' and expr.name and not old and not formats[key] and not informats[key] then
        local source=expr.name:lower()
        local attr=with_informat(with_format(expr.attributes,formats[source]),informats[source])
        typ=copied_type(typ,attr,ctx)
      end
    end
    local col=version(old and old.name or spelling(st.target,ctx.options),typ,attributes)
    if ctx.calendar_fields and expr.kind=='missing' then col.initial_missing=true end
    bind(col,st)
    local statements=body or step.statements
    statements[#statements+1]={kind='assign',span=st.span,target=col,expr=expr}
    return expr
  end
  local function loop_sum(st,guard,body)
    local old=bindings[st.target.key]
    local value=scalar(st.value,bindings,ctx)
    if not old or old.type.kind~='numeric' or not truth(value) then
      reject(st,'SEM-SUM-TYPE','An iterative sum requires a numeric accumulator and expression')
    end
    local prior={kind='variable',name=old.name,type=old.type,version_id=old.version_id,span=st.span}
    local zero={kind='literal',value=0,type=numeric,span=st.span}
    if value.type.kind=='boolean' then
      value={kind='conditional',test=value,if_true={kind='literal',value=1,type=numeric,span=st.span},
        if_false=zero,type=numeric,span=st.span}
    end
    -- Unlike ordinary addition a missing addend contributes zero. Use the
    -- existing row-wise numeric implementation, including overflow checks.
    local update=row_functions.resolve(st,'SUM',{prior,value,zero},function(arg) return arg end,reject)
    assignment(st,guard,nil,body,update)
  end
  local function output(st,guard,body)
    for _,sum in pairs(sums) do
      if sum.reset and not sum.done then
        reject(st,'SEM-SUM-RESET','OUTPUT cannot intervene between an accumulator reset and its sum statement')
      end
    end
    for _,value in pairs(retained) do
      if not value.updated then value.read=true end
    end
    for _,merge in pairs(merge_carried) do
      if not merge.updated then merge.field.target.retained.read=true end
    end
    local names={}
    for _,ref in ipairs(st.datasets) do
      local name=spelling(ref,ctx.options)
      if ref.member then name=name..'.'..spelling(ref.member,ctx.options) end
      name=symbols.spark_dataset(name,ctx.options.spark_schema)
      local target=targets[symbols.dataset_key(name)]
      if not target then reject(st,'SEM-OUTPUT','OUTPUT target must appear in the DATA statement') end
      names[#names+1]=target.name
    end
    local statements=body or step.statements
    statements[#statements+1]={kind='output',targets=names,guard=guard,span=st.span}
  end
  local function not_condition(guard)
    return {kind='unary',operator='not',operand=guard,type=boolean,span=guard.span}
  end
  local function subset(st,condition)
    for _,sum in pairs(loop_sums) do
      if sum.reset and not sum.carried then
        reject(st,'SEM-SUM-RESET','Subsetting IF cannot intervene between an accumulator reset and its DO loop')
      end
    end
    for _,sum in pairs(sums) do
      if sum.reset and not sum.done then
        reject(st,'SEM-SUM-RESET','Subsetting IF cannot intervene between an accumulator reset and its sum statement')
      end
    end
    for _,carry in pairs(retained) do
      if carry.reset and not carry.updated then
        reject(st,'SEM-RETAIN-UPDATE','Subsetting IF cannot intervene between a retained reset and its update')
      end
    end
    step.statements[#step.statements+1]={kind='subset_if',span=st.span,test=condition}
  end
  local function match_capture(expr)
    if expr and expr.kind=='call' and expr.function_id=='PRXMATCH' and expr.args[1].type.kind=='numeric' then
      return {handle=expr.args[1],source=expr.args[2]}
    end
  end
  local function statement_assignment(st,guard,body)
    local value=st.value or st.expression
    local capture=value and value.tag=='FunctionCall' and (value.name.key=='prxposn' or value.name.key=='prxparen')
    if not capture then ctx.prx_capture=nil end
    local resolved=assignment(st,guard,nil,body)
    -- A guarded assignment wraps the original RHS in a conditional.
    if guard and resolved and resolved.kind=='conditional' then resolved=resolved.if_true end
    if not capture then ctx.prx_capture=match_capture(resolved) end
  end
  local function call_missing(st,guard,body)
    local args=arrays.expand_of(st.arguments,step_arrays,reject)
    if #args==0 then reject(st,'FUNC-ARITY','CALL MISSING needs at least one mutable variable') end
    for _,arg in ipairs(args) do
      if arg.tag=='ArrayRef' or arg.tag=='FunctionCall' and step_arrays[arg.name.key] then
        local name=arg.name or arg.array.name
        local array=step_arrays[name.key]
        if not array then reject(arg,'SEM-ARRAY','Undeclared array '..name.raw) end
        local blank=array.type.kind=='character'
        local literal={tag='Literal',kind=blank and 'string' or 'missing',value=blank and ' ' or '.',span=arg.span}
        local indices=arg.indices or arg.arguments
        array_assignment({target=name,subscript=indices[1],extra_indices={table.unpack(indices,2)},
          value=literal,span=arg.span},guard,body)
      elseif arg.tag=='VariableRef' and not arg.runtime_binding then
        local name=arg.name
        local col=bindings[name.key] or bindings[descriptor_scope](name.key)
        local typ=col and col.type or numeric
        assignment({target=name,span=arg.span},guard,nil,body,sql_missing(typ,arg,typ.length))
      else
        reject(arg,'FUNC-MISSING','CALL MISSING requires mutable variables or array members')
      end
    end
  end
  local conditional,append_loop,attribute,select_group,selection
  local function save_selection(st,body,name,expr)
    local statements=body or step.statements
    local target=version(name,expr.type)
    statements[#statements+1]={kind='assign',span=st.span,target=target,expr=expr,temporary=true}
    return {kind='variable',name=name,type=expr.type,version_id=target.version_id,span=st.span}
  end
  local function loop_control(st,guard,body)
    -- An intervening SELECT consumes LEAVE. CONTINUE always goes to the DO.
    if st.kind=='Leave' and selection and selection.body==body then
      if selection.left then
        local test=binary(st,'or',selection.left,guard,true)
        selection.left=save_selection(st,body,'SELECT exit',{kind='conditional',test=test,
          if_true={kind='literal',value=1,type=numeric,span=st.span},
          if_false={kind='literal',value=0,type=numeric,span=st.span},type=numeric,span=st.span})
      else selection.left=guard end
      return
    end
    if not body then
      local name=st.kind:upper()
      reject(st,'SEM-'..name,name..' requires an enclosing iterative DO'..(name=='LEAVE' and ' or SELECT group' or ''))
    end
    body[#body+1]={kind=st.kind:lower(),guard=guard,span=st.span}
  end
  local function guarded_statement(st,guard,body)
    if selection and selection.body==body and selection.left then
      guard=binary(st,'and',guard,not_condition(selection.left),true)
    end
    if st.kind=='Assignment' then statement_assignment(st,guard,body)
    elseif st.kind=='CallStatement' and st.routine.key=='missing' then call_missing(st,guard,body)
    elseif st.kind=='SumStatement' then
      if body then loop_sum(st,guard,body) else sum_statement(st,guard) end
    elseif not body and st.kind=='DeleteStatement' and ctx.options.spark_fidelity=='idiomatic' then
      subset(st,not_condition(guard))
    elseif not body and st.kind=='StopStatement' then
      -- STOP ends the entire step, including the current observation.
      -- A row filter alone would resume processing on the next observation.
      for _,op in ipairs(step.statements) do
        if op.kind=='output' or op.kind=='counted_loop' and #op.outputs>0 then
          reject(st,'SEM-STOP','Place conditional STOP before explicit OUTPUT')
        end
      end
      if has_input then
        local marker=version('__sas_stopped',numeric)
        local hit={kind='conditional',test=guard,type=numeric,span=st.span,
          if_true={kind='literal',value=1,type=numeric,span=st.span},
          if_false={kind='literal',value=0,type=numeric,span=st.span}}
        step.statements[#step.statements+1]={kind='ordered_sum',target=marker,expr=hit,
          span=st.span,initial=0,order=require_order(st),temporary=true}
        guard={kind='variable',name=marker.name,type=numeric,version_id=marker.version_id,span=st.span}
      end
      subset(st,not_condition(guard))
    elseif st.kind=='OutputStatement' then output(st,guard,body)
    elseif st.kind=='IfStatement' then conditional(st,body,guard)
    elseif st.kind=='SelectGroup' then select_group(st,body,guard)
    elseif st.kind=='CountedDo' or st.kind=='ConditionalDo' then append_loop(st,guard,body)
    elseif st.kind=='Continue' or st.kind=='Leave' then loop_control(st,guard,body)
    elseif st.kind=='AttributeStatement' then attribute(st)
    elseif st.kind=='DoBlock' then
      for _,item in ipairs(st.statements) do guarded_statement(item,guard,body) end
    elseif st.kind~='CommentStatement' then
      reject(st,'SEM-DATA-UNSUPPORTED','Unsupported statement in IF branch: '..st.kind)
    end
  end
  select_group=function(st,body,parent)
    local function number(value)
      return {kind='literal',value=value,type=numeric,span=st.span}
    end
    local function choose(predicate,yes,no)
      return {kind='conditional',test=predicate,if_true=yes,if_false=no,type=yes.type,span=st.span}
    end
    -- Freeze the selector and resolve the first matching arm before actions
    -- can mutate any of the values used in the WHEN expressions.
    local selector
    if st.selector then
      local expr=scalar(st.selector,bindings,ctx)
      if expr.type.kind=='boolean' then expr=choose(expr,number(1),number(0)) end
      if parent then expr=choose(parent,expr,sql_missing(expr.type,st,expr.type.length)) end
      selector=save_selection(st,body,'SELECT expression',expr)
    end
    local function alternatives(clause,first,last)
      -- Balance long comma lists so neither Lua nor generated Python needs
      -- one nesting level per alternative.
      if first<last then
        local mid=math.floor((first+last)/2)
        return binary(clause,'or',alternatives(clause,first,mid),alternatives(clause,mid+1,last),true)
      end
      local node=clause.conditions[first]
      if not selector then return test(node) end
      local value=scalar(node,bindings,ctx)
      if value.type.kind=='boolean' then value=choose(value,number(1),number(0)) end
      return binary(node,'=',selector,value,true)
    end
    local branch=(st.otherwise or body) and number(0) or
      {kind='call',function_id='SAS_SELECT_UNMATCHED',args={},type=numeric,span=st.span}
    for i=#st.clauses,1,-1 do
      local clause=st.clauses[i]
      branch=choose(alternatives(clause,1,#clause.conditions),number(i),branch)
    end
    branch.select_branch=true
    if parent then branch=choose(parent,branch,number(-1)) end
    local chosen=save_selection(st,body,'SELECT branch',branch)
    -- Even a SELECT with empty actions must fail on an unmatched row.
    if not st.otherwise then
      if body then
        -- The loop may contain only null actions. Link the check to the
        -- returned state so Spark cannot prune an unused temporary.
        body[#body+1]={kind='unmatched_select',guard=binary(st,'=',chosen,number(0),true),span=st.span}
      else subset(st,binary(st,'>=',chosen,number(-1),true)) end
    end
    local outer=selection
    local function arm(action,index)
      selection={body=body}
      guarded_statement(action,binary(st,'=',chosen,number(index),true),body)
    end
    for i,clause in ipairs(st.clauses) do arm(clause.action,i) end
    if st.otherwise then arm(st.otherwise,0) end
    selection=outer
    ctx.prx_capture=nil
  end
  conditional=function(st,body,parent)
    local yes,no=st.then_branch,st.else_branch
    if not body then ctx.queue_call=queue_resolver(parent) end
    local guard=test(st.condition)
    ctx.queue_call=nil
    -- Both arms see the match made by the test, or the preceding match.
    -- Never let a branch-local match escape to its sibling or past the join.
    local tested=guard
    if guard.kind=='binary' and guard.comparison_semantics then
      if guard.right.kind=='literal' then tested=guard.left
      elseif guard.left.kind=='literal' then tested=guard.right end
    end
    if tested.kind=='call' and tested.function_id=='PRXMATCH' then
      ctx.prx_capture=match_capture(tested)
    end
    local incoming=ctx.prx_capture
    if not body and not parent and not no and yes.kind=='DeleteStatement' and ctx.options.spark_fidelity=='idiomatic' then
      subset(yes,not_condition(guard))
    elseif not parent and yes.kind=='Assignment' and not yes.subscript and
        (not no or no.kind=='Assignment' and not no.subscript and yes.target.key==no.target.key) then
      assignment(yes,guard,no,body)
    elseif not parent and yes.kind=='OutputStatement' and (not no or no.kind=='OutputStatement') then
      output(yes,guard,body)
      if no then output(no,not_condition(guard),body) end
    else
      -- Freeze branch selection before any assignment can change its inputs.
      local branch=version('IF condition',numeric)
      local one={kind='literal',value=1,type=numeric,span=st.span}
      local zero={kind='literal',value=0,type=numeric,span=st.span}
      local expr={kind='conditional',test=guard,if_true=one,if_false=zero,type=numeric,span=st.span}
      if parent then
        expr={kind='conditional',test=parent,if_true=expr,if_false=zero,type=numeric,span=st.span}
      end
      local statements=body or step.statements
      statements[#statements+1]={kind='assign',span=st.span,target=branch,expr=expr,temporary=true}
      if step.merge and group_constant(guard) and (not parent or group_constant(parent)) then
        merge_constants[branch.version_id]=true
      end
      local taken={kind='variable',name=branch.name,version_id=branch.version_id,type=numeric,span=st.span}
      guarded_statement(yes,taken,body)
      if no then
        ctx.prx_capture=incoming
        local other=not_condition(taken)
        if parent then other=binary(st,'and',parent,other,true) end
        guarded_statement(no,other,body)
      end
    end
    ctx.prx_capture=nil
  end
  local function retain_slot(st,id,token)
    local value=token and (tonumber(token.value) or token.value=='.' and 0)
    local sum=sums[id.key] or loop_sums[id.key]
    if sum then
      if token and (not value or math.abs(value)==math.huge) or sum.declared then
        reject(st,'SEM-SUM-INITIAL','Expected RETAIN accumulator with one optional numeric initial value')
      end
      sum.initial,sum.declared=value or 0,true
      reserve(id.key)
      return
    end
    local string_value=token and token.token_type=='string' and literals.scan(token.value,1)
    if token and not value and not (string_value and string_value.kind=='string') then
      reject(st,'SEM-RETAIN','Expected a numeric or character RETAIN initial value')
    end
    local key=id.key
    if retained[key] then reject(st,'SEM-RETAIN','Duplicate RETAIN for '..id.raw) end
    local declaration=declared[key]
    if not bindings[key] or declaration and not declaration.from_input then
      local typ=bindings[key] and bindings[key].type or string_value and
        {kind='character',length=math.max(1,#string_value.value)} or numeric
      local initial=sql_missing(typ,st,typ.length)
      if string_value then
        local text=string_value.value
        if typ.kind~='character' or text:find('[%z\128-\255]') then
          reject(st,'SEM-RETAIN','Character RETAIN initializers require compatible ASCII values')
        end
        text=text:sub(1,typ.length)
        initial={kind='literal',value=text..string.rep(' ',typ.length-#text),type=typ,span=st.span}
      elseif value and token.value~='.' then
        if typ.kind~='numeric' or math.abs(value)==math.huge then
          reject(st,'SEM-RETAIN','Expected a finite numeric RETAIN initializer')
        end
        initial={kind='literal',value=value,type=typ,span=st.span}
      end
      local col=version(spelling(id,ctx.options),typ)
      retained[key]={initial=initial}
      if ctx.calendar_fields and col.type.kind=='numeric' and not col.type.semantic_kind
          and not formats[key] and not informats[key] then
        col.type={kind='numeric',length=col.type.length}
        retained[key].calendar_slot=col.type
      end
      col.retained=retained[key]
      bind(col,st)
      initials[#initials+1]={kind='assign',span=st.span,target=col,expr=initial,retain=true}
    elseif not step.inputs[1] or not column_index(step.input_schema)[key] then
      reject(st,'SEM-RETAIN','Declare RETAIN before executable writes to '..id.raw)
    end
  end
  -- Spark lambdas cannot execute Python UDFs. Bind deterministic row-only
  -- calls before the outer loop, never moving an index or loop-carried read.
  local function prepare_loop(loop,before,changed)
    local capabilities=require('sas2pyspark.transpilers.column_capabilities')
    local stable={}
    for key,col in pairs(before) do
      if not changed[key] and type(col)=='table' and col.version_id then stable[col.version_id]=true end
    end
    local function invariant(arg)
      if arg.kind=='unary' then return invariant(arg.operand) end
      if arg.kind=='call' and arg.function_id=='SAS_CHAR_PAD' then return invariant(arg.args[1]) end
      return arg.kind=='literal' or arg.kind=='missing' or
        arg.kind=='variable' and stable[arg.version_id]
    end
    local function lift(expr)
      if type(expr)~='table' then return expr end
      for _,key in ipairs{'left','right','operand','test','if_true','if_false','value','low','high'} do
        if type(expr[key])=='table' then expr[key]=lift(expr[key]) end
      end
      local args=expr.args or expr.values or {}
      for i,arg in ipairs(args) do args[i]=lift(arg) end
      local id=expr.function_id
      if expr.kind~='call' or not (expr.semantics and expr.semantics.replay_safe) then return expr end
      -- Repeated calendar checks in a nested MDY can also expand the
      -- expression tree many times inside INTNX and formatting calls.
      if id~='MDY' and (not spark_runtime.specs[id] or spark_runtime.inline_call(expr) or
          ctx.options.spark_fidelity=='idiomatic' and capabilities.column_fold(expr)) then return expr end
      -- A literal portable pattern is independent of the match state. A
      -- numeric handle or an unverified pattern must stay at its call site.
      if id:find('PRX',1,true) and capabilities.requires_python(expr) then return expr end
      for _,arg in ipairs(args) do if not invariant(arg) then return expr end end
      local col=version('loop_'..id:lower(),expr.type)
      stable[col.version_id]=true
      step.statements[#step.statements+1]={kind='assign',target=col,expr=expr,span=expr.span,temporary=true}
      return {kind='variable',name=col.name,version_id=col.version_id,type=col.type,span=expr.span}
    end
    local function visit(current)
      if current.condition then current.condition=lift(current.condition) end
      for _,op in ipairs(current.body) do
        if op.kind=='counted_loop' then
          op.start,op.stop,op.increment=lift(op.start),lift(op.stop),lift(op.increment)
          visit(op)
        elseif op.expr then op.expr=lift(op.expr)
        elseif op.guard then op.guard=lift(op.guard) end
      end
    end
    visit(loop)
  end
  -- Nested loops share active indices and number OUTPUT sites in source order.
  local active,outputs={},nil
  append_loop=function(st,guard,body)
    if not body then outputs={} end
    local carried={}
    for _,id in ipairs(loop_targets[st] or {}) do
      local key=id.key
      local acc,old=loop_sums[key],bindings[key]
      if acc.carried then
        reject(st,'SEM-SUM-WRITES','A carried sum must be updated in a single outer DO loop')
      end
      if not old or declared[key] and declared[key].initial==old then
        if old and old.type.kind~='numeric' or descriptors[key] and descriptors[key].type.kind~='numeric' then
          reject(st,'SEM-SUM-TYPE','A sum accumulator must be numeric')
        end
        local seed=version(old and old.name or spelling(id,ctx.options),numeric,old and old.attributes)
        local initial={kind='literal',type=numeric,value=acc.initial or 0,span=st.span}
        initials[#initials+1]={kind='assign',target=seed,expr=initial,span=st.span}
        -- Reserve the output position at the sum statement, after the DO index.
        bindings[key]=seed
        if has_input then
          acc.carried=true
          carried[key]=acc
        elseif acc.reset then
          assignment({target=id,span=st.span},acc.reset.guard,nil,nil,acc.reset.value)
        end
      end
    end
    local index=st.index and st.index.key
    local before={}
    for key,col in pairs(bindings) do before[key]=col end
    local function bound(node,is_increment)
      local e=scalar(node,before,ctx)
      local constant=e.kind=='unary' and e.operand or e
      if e.type.kind~='numeric' or constant.kind=='missing' or
          constant.kind=='literal' and (constant.value%1~=0 or math.abs(constant.value)>9007199254740991 or
            is_increment and constant.value==0) then
        reject(node,'SEM-DO-RANGE','DO bounds must be safe integers and BY must be nonzero')
      end
      return e
    end
    local loop={kind='counted_loop',span=st.span,guard=guard,body={},fields={}}
    local changed,can_leave={}
    if index then
      if sums[index] or loop_sums[index] then reject(st,'SEM-SUM-WRITES','A sum accumulator cannot be a counted DO index') end
      if active[index] then reject(st,'SEM-DO-INDEX','Nested counted DO requires a different active index') end
      active[index],changed[index]=true,true
      loop.start,loop.stop=bound(st.start),bound(st.stop)
      loop.increment=st.increment and bound(st.increment,true) or
        {kind='literal',value=1,type=numeric,span=st.span}
      if before[index] and before[index].type.kind~='numeric' then
        reject(st,'SEM-DO-INDEX','Counted DO index must be numeric')
      end
      local index_type=ctx.calendar_fields and calendar_choice({loop.start,loop.stop},1) or numeric
      loop.index=version(before[index] and before[index].name or spelling(st.index,ctx.options),
        index_type,before[index] and before[index].attributes)
      bind(loop.index,st)
    end
    local function analyze_body(statements)
      for _,item in ipairs(statements) do
        local kind=item.kind
        local first=#loop.body+1
        if kind=='CountedDo' or kind=='ConditionalDo' then
          append_loop(item,nil,loop.body)
        elseif kind=='Continue' or kind=='Leave' then loop_control(item,nil,loop.body)
        elseif kind=='SelectGroup' then select_group(item,loop.body)
        elseif kind=='CallStatement' and item.routine.key=='missing' then call_missing(item,nil,loop.body)
        elseif kind=='Assignment' then assignment(item,nil,nil,loop.body)
        elseif kind=='SumStatement' then loop_sum(item,nil,loop.body)
        elseif kind=='IfStatement' then conditional(item,loop.body)
        elseif kind=='OutputStatement' then output(item,nil,loop.body)
        elseif kind=='DoBlock' then analyze_body(item.statements)
        elseif kind=='AttributeStatement' then attribute(item)
        elseif kind~='CommentStatement' then
          reject(item,'SEM-DO-BODY','Unsupported statement in iterative DO: '..kind)
        end
        -- A plain DO group was already analyzed recursively.
        if kind~='DoBlock' then
          for i=first,#loop.body do
            local op=loop.body[i]
            if op.kind=='assign' then
              if not op.temporary then
                local key=op.target.name:lower()
                if active[key] then reject(op,'SEM-DO-INDEX','Counted DO body cannot assign to an active index') end
                changed[key]=true
              end
            elseif op.kind=='counted_loop' then
              for _,field in ipairs(op.fields) do changed[field.final.name:lower()]=true end
            elseif op.kind=='leave' then
              can_leave=true
            elseif op.kind=='output' then
              outputs[#outputs+1]=op
              op.site=#outputs
            end
          end
        end
      end
    end
    analyze_body(st.statements)
    if can_leave and not next(changed) then
      -- A conditional loop can terminate solely via LEAVE, even when its
      -- only effect is OUTPUT. Give the fold a private, non-output field.
      local key='do exit'
      while bindings[key] or step_arrays[key] do key=key..'_' end
      changed[key],hidden[key]=true,true
      bind(version(key,numeric),st)
    end
    for _,key in ipairs(keys) do
      if changed[key] then
        local col,initial=bindings[key],before[key]
        initial=initial or initialize_loop_column(col,st)
        local final=version(col.name,col.type,col.attributes)
        bind(final,st)
        local field={initial=initial,final=final,index=key==index}
        if carried[key] then
          loop.order=loop.order or require_order(st)
          field.carry,field.reset=true,carried[key].reset
          warn(st,'SAS-RETAIN-FOLD','A sum in DO carries across observations and replays the ordered prefix. Check cost on large inputs.')
        end
        loop.fields[#loop.fields+1]=field
      end
    end
    if index then
      active[index]=nil
      if st.condition then
        -- Compile a range predicate as an exit from the existing counted
        -- fold. WHILE tests the current index and incoming values. UNTIL
        -- tests the state at END or CONTINUE, before incrementing the index.
        local scope={}
        for key,col in pairs(bindings) do scope[key]=col end
        for _,field in ipairs(loop.fields) do
          scope[field.final.name:lower()]=field.index and loop.index or field.initial
        end
        local function exit(guard)
          local stop=test(st.condition,scope)
          if st.test=='while' then stop=not_condition(stop)
          elseif guard then stop=binary(st,'and',guard,stop,true) end
          return {kind='leave',guard=stop,span=st.condition.span}
        end
        if st.test=='while' then
          table.insert(loop.body,1,exit())
        else
          local actions={}
          for _,op in ipairs(loop.body) do
            if op.kind=='continue' then actions[#actions+1]=exit(op.guard)
            elseif op.kind=='assign' and not op.temporary then scope[op.target.name:lower()]=op.target
            elseif op.kind=='counted_loop' then
              for _,field in ipairs(op.fields) do scope[field.final.name:lower()]=field.final end
            end
            actions[#actions+1]=op
          end
          actions[#actions+1]=exit()
          loop.body=actions
        end
      end
    else
      -- Bind the predicate to the loop boundary, independent of the point
      -- at which CONTINUE (or END) returned the current iteration's state.
      loop.test=st.test
      loop.condition=test(st.condition)
      if #loop.fields==0 then
        reject(st,'SEM-DO-STATE','DO WHILE and DO UNTIL require a loop-carried variable')
      end
    end
    if not body then
      loop.outputs=outputs
      if ctx.options.dialect:lower()=='pyspark' then prepare_loop(loop,before,changed) end
    end
    local statements=body or step.statements
    statements[#statements+1]=loop
  end
  local function next_statement(i)
    repeat
      i=i+1
      local st=ast.statements[i]
      if not st or st.kind~='CommentStatement' then return st,i end
    until false
  end
  -- Classify only predicates entirely defined by the two IN= indicators.
  local function indicator(node,flag)
    if not node or not flag then return end
    if node.tag=='ParenthesizedExpr' then return indicator(node.expression,flag) end
    if node.tag=='VariableRef' and node.name.key==flag.key then return 1 end
    if node.tag=='UnaryExpr' and node.operator=='not' then
      local value=indicator(node.operand,flag)
      if value then return 1-value end
    elseif node.tag=='BinaryExpr' and comparisons[node.operator:lower()]=='=' then
      local ref,num=node.left,node.right
      if ref.tag=='Literal' then ref,num=num,ref end
      -- A retained parameter (or a stub) can change the required join at
      -- execution time. Keep the full match and evaluate that predicate.
      if ref.tag=='VariableRef' and ref.name.key==flag.key and num.tag=='Literal'
          and num.kind=='number' and not num.macro_parts and not num.runtime_binding then
        local value=tonumber(num.value)
        if value==0 or value==1 then return value end
      end
    end
  end
  local function match_merge(st,position)
    if #step.inputs>0 or #step.statements>0 or (#st.sources<2 or #st.sources>2 and ctx.options.spark_fidelity~="idiomatic") or #st.controls>0 then
      reject(st,'SEM-MERGE-SHAPE','Expected one MERGE with two inputs (or more in idiomatic mode)')
    end
    local by=by_statement
    if not by or by_position<=position or by.notsorted then
      reject(st,'SEM-MERGE-BY','MERGE requires an ordinary BY statement after its inputs')
    end
    local scopes,flags,schemas={},{},{}
    for i,ref in ipairs(st.sources) do
      local name=dataset(ref,ctx,true)
      local key=symbols.dataset_key(name)
      if targets[key] then
        local permanent=lazy_permanent(ctx,key)
        if #ast.outputs~=1 or not (lazy_work(ctx,key) or permanent) then
          reject(ref,'SEM-OVERWRITE','In-place DATA step requires replacement')
        end
        targets[key].properties=permanent and {permanent_update=true} or {work_update=true}
      end
      local options={}
      for _,option in ipairs(ref.options) do
        if option.name.key=='in' then
          if flags[i] or not option.value.name or option.value.raw:match('^%s*(.-)%s*$')~=option.value.name.raw then
            reject(option,'SEM-MERGE-IN','Expected one IN= variable per MERGE input')
          end
          flags[i]=option.value.name
        else options[#options+1]=option end
      end
      options=dataset_options({options=options,span=ref.span},ctx,false)
      local input={name=name,span=ref.span,columns={}}
      local schema=columns_for(name,ref,ctx)
      for _,col in ipairs(projection(schema,options,ref,ctx)) do
        input.columns[#input.columns+1]=version(col.name,col.type,col.attributes,col.source_name)
      end
      input.full_width=#input.columns==#schema
      local scope=column_index(input.columns)
      if options.where then
        if options.rename then reject(ref,'SEM-WHERE','Combined input WHERE and RENAME is unsupported') end
        input.where=test(options.where,scope)
      end
      scopes[i],step.inputs[i],schemas[i]=scope,input,schema
    end
    local markers={}
    for i=1,#scopes do
      local flag=flags[i]
      if flag then
        local key=flag.key
        for _,scope in ipairs(scopes) do
          if scope[key] or sums[key] or bindings[key] or key=='_n_' or key=='_error_' then
            reject(st,'SEM-MERGE-IN','MERGE IN= variables must have distinct, unused names')
          end
        end
        local col=version(spelling(flag,ctx.options),numeric)
        merge_flags[key],bindings[key],markers[i]=true,col,col
        merge_constants[col.version_id]=true
      end
    end
    local left_only,right_only=false,false
    if flags[1] then
      local filter=next_statement(position)
      if filter==by then filter=next_statement(by_position) end
      local condition=filter and filter.kind=='SubsettingIf' and filter.condition
      while condition and condition.tag=='ParenthesizedExpr' do condition=condition.expression end
      local idiomatic=ctx.options.spark_fidelity=='idiomatic'
      if condition and (condition.tag=='VariableRef' and condition.name.key==flags[1].key or
          idiomatic and indicator(condition,flags[1])==1) then
        skip[filter],left_only=true,true
      elseif idiomatic and #scopes==2 and condition and condition.tag=='BinaryExpr'
          and condition.operator:lower()=='and' and next_statement(position)==by then
        local function unmatched(x,y)
          return indicator(x,flags[1])==0 and indicator(y,flags[2])==1
        end
        -- FIRST/LAST and _N_ observe the unfiltered stream before subsetting.
        local function observes_order(node)
          if type(node)~='table' then return false end
          if node.tag=='FirstLastRef' or node.tag=='VariableRef' and node.name.key=='_n_' then return true end
          for key,child in pairs(node) do
            if key~='span' and observes_order(child) then return true end
          end
          return false
        end
        if (unmatched(condition.left,condition.right) or unmatched(condition.right,condition.left))
            and not observes_order(ast.statements) then
          skip[filter],right_only=true,true
        end
      end
    end
    -- An ungrouped SQL summary without remerge has at most one row.
    -- Every existing key is therefore both sorted and unique.
    local function singleton(input)
      local output=ctx.outputs[symbols.dataset_key(input.name)]
      return output and output.singleton
    end
    -- Shared PDV slots require per-observation reads, not a lookup join.
    local overlaps,by_names,seen={},{},{}
    for _,key in ipairs(by.variables) do by_names[key.name.key]=true end
    for _,scope in ipairs(scopes) do
      for key,col in pairs(scope) do
        local prior=seen[key]
        if prior and not by_names[key] then overlaps[key]=true end
        if prior then calendar_peers(ctx,prior.type,col.type,st) end
        if not prior or ctx.calendar_fields and (col.type.semantic_kind or ctx.calendar_fields[col.type]) then
          seen[key]=col
        end
      end
    end
    if ctx.calendar_fields then
      -- A derived WORK number can lack an external binding. Give only
      -- this read the slot's established type, leaving its producer intact.
      for _,scope in ipairs(scopes) do
        for key,col in pairs(scope) do
          local peer=seen[key].type
          if col.type.kind=='numeric' and not col.type.semantic_kind and not ctx.calendar_fields[col.type] then
            if ctx.calendar_fields[peer] then
              -- A calendar function following MERGE can supply the unit
              -- later. Share its input binding for the duration of this read.
              col.type=peer
            elseif peer.semantic_kind=='date' or peer.semantic_kind=='datetime' then
              col.type={kind='numeric',length=col.type.length,semantic_kind=peer.semantic_kind,representation='sas'}
            end
          end
        end
      end
    end
    local sequential=next(overlaps)~=nil and ctx.options.spark_fidelity=='idiomatic'
    if not sequential and not right_only and #scopes==2 and ctx.options.spark_fidelity=='idiomatic' then
      -- An ordered right input may contribute several observations per key.
      -- Pair those reads instead of treating that side as a unique lookup.
      local right=step.inputs[2]
      local meta=order_metadata(right.name,by,ctx)
      if (meta.sequence or meta.key and meta.stable and meta.unique) and
          not singleton(right) and not merge_key_is_unique(right,by,scopes[2],ctx) then
        sequential=true
      end
    end
    -- Fold lookups in source order. Each right side must be unique so the
    -- joins preserve SAS group cardinality, including unmatched groups.
    local left,columns=scopes[1],step.inputs[1].columns
    local plans={}
    for index=2,#scopes do
      local right,input=scopes[index],step.inputs[index]
      local final=index==#scopes
      local plan={left_only=left_only,right_only=right_only,keys={},fields={},markers={[2]=markers[index]}}
      if index==2 then plan.markers[1]=markers[1] end
      plans[index-1]=plan
      local next_columns={}
      local joined={}
      for _,key in ipairs(by.variables) do
        local name=key.name.key
        local a,b=left[name],right[name]
        if joined[name] or not a or not b or a.type.kind~=b.type.kind then
          reject(by,'SEM-MERGE-KEY','Each BY column must appear once with matching types on both inputs')
        end
        local typ=a.type
        if typ.kind=='character' and typ.length~=b.type.length then
          if ctx.options.spark_fidelity~='idiomatic' then
            reject(by,'SEM-MERGE-KEY','Character BY lengths must match on both inputs')
          end
          -- Avoid truncating distinct right keys during comparison or output.
          if b.type.length>typ.length then typ=b.type end
          warn(key.name,'SEM-MERGE-KEY','Different lengths for BY column '..name..' ('..a.type.length..' and '..b.type.length..
              '). Using '..typ.length..' to preserve both keys. SAS may truncate to the first length.')
        end
        joined[name]=typ
        plan.keys[#plan.keys+1]={left=a.version_id,right=b.version_id,type=typ}
      end
      if not sequential and not right_only and not singleton(input) and not merge_key_is_unique(input,by,right,ctx) then
        if not ctx.options.check_merge_uniqueness and ctx.options.spark_fidelity~='idiomatic' then
          reject(by,'SEM-MERGE-UNIQUE','Supply a unique BY key for right MERGE input '..input.name..
            ' in observation_order.unique_by or enable check_merge_uniqueness')
        end
        plan.check_right_unique=input.name
        if ctx.options.spark_fidelity=='idiomatic' then
          warn(by,'SAS-MERGE-002','Each lookup must have unique BY keys. Duplicate lookup keys stop execution. Review sequential SAS matching.')
        end
      end
      local function add(col,a,b)
        local key=col.name:lower()
        local typ=joined[key] or col.type
        if sequential and overlaps[key] and declared[key] and typ.kind=='character'
            and bindings[key].type.kind=='character' then
          typ=bindings[key].type
        end
        local attrs=col.attributes
        if typ~=col.type and attrs then
          attrs={}
          for k,v in pairs(col.attributes) do attrs[k]=v end
          attrs.length=typ.length
        end
        local result=version(col.name,typ,attrs,col.source_name)
        if final then
          bind_input(result,st)
          step.input_schema[#step.input_schema+1]=result
        end
        next_columns[#next_columns+1]=result
        plan.fields[#plan.fields+1]={target=result,left=a and a.version_id,right=b and b.version_id}
      end
      for _,col in ipairs(columns) do
        local key=col.name:lower()
        if right[key] and not joined[key] then
          if not sequential then
            reject(st,'SEM-MERGE-COLUMN','Overlapping non-BY column '..col.name..' needs idiomatic PySpark')
          end
          local other=right[key]
          if col.type.kind~=other.type.kind then
            reject(st,'SEM-MERGE-COLUMN','Conflicting MERGE types for '..col.name)
          end
          local width=declared[key] and bindings[key].type.length or col.type.length
          if col.type.kind=='character' and math.max(col.type.length,other.type.length)>width then
            warn(st,'SEM-MERGE-TRUNCATION','MERGE may truncate '..col.name..' to '..width..' bytes')
          end
        end
        add(col,col,right[key])
      end
      for _,col in ipairs(input.columns) do
        if not left[col.name:lower()] then add(col,nil,col) end
      end
      columns,left=next_columns,column_index(next_columns)
      if index>2 then
        for i=1,index-1 do
          local flag=markers[i]
          if flag then
            plan.fields[#plan.fields+1]={left=flag.version_id,target=flag,indicator=true}
          end
        end
      end
    end
    for index,input in ipairs(step.inputs) do
      if not singleton(input) then
        if ctx.options.spark_fidelity=='idiomatic' and #(order_metadata(input.name,by,ctx).sorted_by or {})==0 then
          warn(by,'SAS-MERGE-001','MERGE uses BY equality without verified input sorting. Review order-sensitive downstream steps.')
        else verify_by_sort(input,by,scopes[index],ctx) end
      end
    end
    step.merge=plans[#plans]
    if sequential then
      local spec={keys={},sources={}}
      for i,key in ipairs(by.variables) do spec.keys[i]=key.name.key end
      for i,input in ipairs(step.inputs) do
        local meta=order_metadata(input.name,input,ctx)
        local source={marker=markers[i],order={}}
        spec.sources[i]=source
        source.unique=singleton(input) or merge_key_is_unique(input,by,scopes[i],ctx)
        if not source.unique then
          local physical=column_index(schemas[i],true)
          if meta.sequence or meta.key then
            source_order(input,physical,by,ctx) -- validate the physical ordering columns
            for j,term in ipairs(meta.sequence or {{name=meta.key}}) do
              local col=physical[term.name:lower()]
              source.order[j]={name=col.source_name or col.name,type=col.type,descending=term.descending}
            end
          else
            warn(by,'SAS-MERGE-003','Inputs without a verified sequence must have unique BY keys. Checked at execution. For repeated keys, recompile the SAS source with compiler option --observation-order order.csv.')
          end
        end
      end
      step.merge.sequential=spec
    end
    if ctx.options.spark_fidelity=='idiomatic' then
      -- A lookup join can repeat the right value. In a sequential match
      -- either side can exhaust its rows before another source does.
      local may_repeat={}
      if sequential then
        for i,source in ipairs(step.merge.sequential.sources) do
          may_repeat[i]=#source.order>0 and not (right_only and i==1)
        end
      else
        local i=right_only and 2 or 1
        local input=step.inputs[i]
        merge_order_schema=column_index(schemas[i],true)
        may_repeat[i]=not singleton(input) and not merge_key_is_unique(input,by,scopes[i],ctx)
      end
      for _,field in ipairs(step.merge.fields) do
        local col=field.target
        local key=col.name:lower()
        local carried,repeated=false,false
        for i,scope in ipairs(scopes) do
          if may_repeat[i] then
            if scope[key] then repeated=true else carried=true end
          end
        end
        if carried and not field.indicator then
          merge_carried[key]={field=field,repeated=repeated}
          col.retained={initial={kind='variable',name=col.name,version_id=col.version_id,type=col.type,span=st.span}}
        end
      end
    end
    step.merge_plans=plans
    step.master_flag=markers[1]
    by_plan(by,column_index(step.input_schema))
    step.by_plan.sort=by.variables
    skip[by]=true
  end
  local statement_options,projections={},{}
  local where,inline_infile,inline_fields
  attribute=function(st)
    if #st.options~=0 or #st.entries==0 then
      reject(st,'SEM-DATA-UNSUPPORTED','Unsupported '..st.attribute..' declaration')
    end
    local mode,entries=st.attribute,st.entries
    if mode=='LABEL' then
      for i=1,#entries,3 do reserve(entries[i].value.key) end
    elseif mode=='KEEP' or mode=='DROP' then
      projections[#projections+1]=st
    elseif mode=='RENAME' and #entries%3==0 then
      statement_options.rename=statement_options.rename or {}
      for i=1,#entries,3 do
        local a,eq,b=entries[i],entries[i+1],entries[i+2]
        if a.kind~='Identifier' or eq.kind~='Equals' or b.kind~='Identifier' or statement_options.rename[a.value.key] then
          reject(st,'SEM-PROJECTION','Expected distinct RENAME name pairs')
        end
        statement_options.rename[a.value.key]=spelling(b.value,ctx.options)
      end
    elseif mode=='LENGTH' then
      declare_lengths(st)
    elseif mode=='FORMAT' or mode=='INFORMAT' then
      local names={}
      for _,entry in ipairs(entries) do
        if entry.kind=='Identifier' then
          local key=entry.value.key
          if mode=='INFORMAT' and inline_fields and inline_fields[key] then
            reject(st,'SEM-DATALINES','Place inline INFORMAT declarations before INPUT')
          end
          reserve(key)
          names[#names+1]=entry.value
        elseif entry.kind=='FormatSpec' and #names>0 then
          local width=tonumber(entry.value:match('^%$[%a_]*(%d+)%.$'))
          if width and (width<1 or width>32767) then reject(st,'SEM-FORMAT','Invalid character format width') end
          for _,id in ipairs(names) do
            remember_descriptor(id,entry.value,st)
            if mode=='INFORMAT' then informats[id.key]=entry.value end
          end
          names={}
        else
          reject(st,'SEM-FORMAT','Expected a variable list followed by a SAS format')
        end
      end
      if mode=='INFORMAT' then
        for _,id in ipairs(names) do informats[id.key]=false end
      end
    else reject(st,'SEM-DATA-UNSUPPORTED','No validated DATA-step plan for '..mode) end
  end
  local function inline_input(st,position)
    if step.inline or #step.inputs>0 or #step.statements>0 or #st.fields==0 then
      reject(st,'SEM-DATALINES','Expected one simple list INPUT before executable statements')
    end
    local raw
    for i=position+1,#ast.statements do
      if ast.statements[i].kind=='RawDataStatement' then raw=ast.statements[i];break end
    end
    if not raw then reject(st,'SEM-DATALINES','List INPUT requires a DATALINES or CARDS block') end
    local plan={span=st.span,columns={}}
    local seen,input_formats={},{}
    inline_fields=seen
    for i,field in ipairs(st.fields) do
      local key=field.name.key
      if seen[key] or retained[key] then reject(st,'SEM-DATALINES','Repeated or retained INPUT variable '..key) end
      seen[key]=true
      local declared_type=declared[key] and bindings[key].type
      local format=inline_data.informat(field.informat or informats[key],
        field.character or declared_type and declared_type.kind=='character')
      if not format then reject(st,'SEM-DATALINES','Unsupported INPUT informat for '..field.name.raw) end
      input_formats[i]=format
      local typ={kind=format.kind}
      if typ.kind=='character' then
        typ.length=declared_type and declared_type.length or format.width or 8
      elseif format.semantic_kind then
        typ.semantic_kind,typ.representation=format.semantic_kind,'sas'
      end
      local col=version(spelling(field.name,ctx.options),typ)
      if col.name:find('[\r\n]') then reject(st,'SEM-DATALINES','INPUT field names must fit on one line') end
      bind_input(col,st)
      step.input_schema[i],plan.columns[i]=col,col
    end
    local name='__sas_inline_order'
    while seen[name] do name=name..'_' end
    local ordinal=version(name,numeric)
    plan.columns[#plan.columns+1]=ordinal
    plan.order={guarantee='derived',provenance='inline',keys={{version_id=ordinal.version_id}}}
    plan.rows=inline_data.rows(raw.region,plan.columns,input_formats,inline_infile and inline_infile.options or {},
      function(line,message) reject(raw,'SEM-DATALINES',message..' on line '..line) end,ctx.options.yearcutoff)
    step.inline=plan
    skip[raw]=true
  end
  ctx.prx_capture=nil
  for position,st in ipairs(ast.statements) do
    local capture_call=st.kind=='CallStatement' and st.routine.key=='prxposn'
    if captures and #captures.fields>0 and not symputx(st) and st.kind~='CommentStatement' then
      reject(st,'SEM-SYMPUTX','Use contiguous CALL SYMPUTX statements at the end of DATA _NULL_')
    end
    if st.kind~='Assignment' and st.kind~='IfStatement' and st.kind~='CommentStatement' and not capture_call then ctx.prx_capture=nil end
    if skip[st] then
      -- MERGE consumed the BY statement and its optional left-side filter.
    elseif st.kind=='HashKeyCheck' then
      local original=column_index(step.inputs[1].columns)
      for _,id in ipairs(st.keys) do
        if not original[id.key] or bindings[id.key]~=original[id.key] then
          reject(st,'SEM-HASH','Hash key '..id.raw..' must be an unchanged SET column')
        end
      end
    elseif st.kind=='MergeStatement' then
      if step.inline then reject(st,'SEM-DATALINES','Inline list INPUT cannot be combined with MERGE') end
      match_merge(st,position)
    elseif st.kind=='InputStatement' then
      inline_input(st,position)
    elseif st.kind=='InlineInfileStatement' then
      if inline_infile or step.inline or #step.inputs>0 then
        reject(st,'SEM-DATALINES','Expected one inline INFILE before INPUT')
      end
      inline_infile=st
    elseif st.kind=='SetStatement' then
      if step.inline then reject(st,'SEM-DATALINES','Inline list INPUT cannot be combined with SET') end
      if #step.inputs>0 or #step.statements>0 then
        reject(st,'SEM-SET','Expected one unconditional SET statement before execution')
      end
      local controls={}
      for _,control in ipairs(st.controls) do
        local key=control.name.key
        if (key~='nobs' and key~='end') or controls[key] then
          reject(st,'SEM-SET','SET accepts one NOBS= and one END= option')
        end
        controls[key]=control.value
      end
      local flags={}
      for i,ref in ipairs(st.sources) do
        local name=dataset(ref,ctx,true)
        local input_key=symbols.dataset_key(name)
        local target=targets[input_key]
        if target then
          -- Lazy WORK rebinds a DataFrame. For persistent Delta, require the
          -- explicit WORK schema on both sides (bare names use the current DB).
          local lazy=lazy_work(ctx,input_key)
          local delta=ctx.options.spark_profile=='minio-delta' and name:lower()==input_key
            and target.name:lower()==input_key and input_key:match('^work%.') and #st.sources==1
          local permanent=#st.sources==1 and lazy_permanent(ctx,input_key)
          if #ast.outputs~=1 or not (lazy or delta or permanent) then
            reject(ref,'SEM-OVERWRITE','In-place SET requires a single WORK output or a permanent DATA step output already built by this job with --spark-lazy-work')
          end
          target.properties=permanent and {permanent_update=true} or {work_update=true}
        end
        local options={}
        for _,option in ipairs(ref.options) do
          if option.name.key=='in' then
            if flags[i] or not option.value.name or option.value.raw:match('^%s*(.-)%s*$')~=option.value.name.raw then
              reject(option,'SEM-SET-IN','Expected one IN= variable per SET input')
            end
            flags[i]=option.value.name
          else options[#options+1]=option end
        end
        options=dataset_options({options=options,span=ref.span},ctx,false,ctx.options.dialect=='pyspark')
        local input={name=name,span=ref.span,columns={}}
        local scope={}
        local schema=columns_for(name,ref,ctx)
        if #st.sources==1 then single_set_schema=schema end
        input.slice=observation_slice(input,options,schema,ref,ctx,warn)
        for option,id in pairs(controls) do
          if column_index(schema)[id.key] then
            reject(st,'SEM-SET',option:upper()..' variable conflicts with an input column')
          end
        end
        for _,source in ipairs(projection(schema,options,ref,ctx)) do
          local key=source.name:lower()
          local col=version(source.name,source.type,source.attributes,source.source_name)
          input.columns[#input.columns+1]=col
          scope[key]=col
          if retained[key] then
            retained[key]=nil
            if not declared[key] then bindings[key]=nil end
          end
          -- The declaration or first contributing source fixes the PDV width.
          -- Input WHERE predicates still read the original scan columns.
          local pdv=bindings[key]
          if not pdv or declared[key] and not declared[key].from_input then
            local typ=col.type
            if pdv and typ.kind=='character' and pdv.type.kind=='character'
                and pdv.type.length~=typ.length then
              typ=pdv.type
            end
            pdv=#st.sources==1 and typ==col.type and col or version(col.name,typ,col.attributes)
            bind_input(pdv,ref)
            step.input_schema[#step.input_schema+1]=pdv
          elseif pdv.type.kind~=col.type.kind then
            reject(ref,'SEM-SET','SET inputs disagree on type of '..col.name..' in '..name)
          elseif ctx.calendar_fields and col.type.kind=='numeric' then
            pdv.type=stacked_type(ctx,pdv.type,col.type,ref)
          end
          if col.type.kind=='character' and pdv.type.length~=col.type.length then
            if col.type.length>pdv.type.length then
              ctx.report({code='SEM-SET-TRUNCATION',severity='warning',span=ref.span,
                message=('SET may truncate %s.%s from %d to %d bytes'):format(
                  name,col.name,col.type.length,pdv.type.length)})
            end
            local value={kind='variable',name=col.name,version_id=col.version_id,type=col.type,span=ref.span}
            input.conversions=input.conversions or {}
            input.conversions[col.version_id]=fit_assignment(value,pdv.type,ref)
          end
        end
        -- SAS applies input RENAME= before WHERE= resolves variable names.
        if options.where then input.where=test(options.where,scope) end
        input.full_width=#input.columns==#schema
        if lookups then
          input.lookups,step.hash_lookup=lookups.joins,true
          for _,helper in ipairs(lookups.helpers) do
            local col=version(helper.name,helper.type,nil,helper.name)
            input.columns[#input.columns+1]=col
            step.input_schema[#step.input_schema+1]=col
            bindings[helper.name],hidden[helper.name]=col,true
          end
          input.full_width=false
        end
        step.inputs[#step.inputs+1]=input
      end
      for i=1,#step.inputs do
        local flag=flags[i]
        if flag then
          local key=flag.key
          if bindings[key] or sums[key] or descriptors[key] or key=='_n_' or key=='_error_' then
            reject(st,'SEM-SET-IN','SET IN= requires distinct unused variable names')
          end
          local col=version(spelling(flag,ctx.options),numeric)
          col.set_flag,col.automatic=i,true
          step.input_schema[#step.input_schema+1]=col
          bindings[key],merge_flags[key]=col,'set'
        end
      end
      for _,control in ipairs(st.controls) do
        local id=control.value
        if bindings[id.key] then reject(st,'SEM-SET',control.name.key:upper()..' variable already defined') end
        local col=version(spelling(id,ctx.options),numeric)
        bind(col,st)
        hidden[id.key]=true
        if control.name.key=='nobs' then
          col.nobs=true
          nobs=col
        else
          col.automatic=true
          col.end_of_input=true
          col.span=control.span
          end_flag=col
        end
      end
      -- BY is declarative. Bind its flags before resolving executable statements.
      if by_statement then
        local by=by_statement
        local input=step.inputs[1]
        local scope=column_index(#step.inputs==1 and input.columns or step.input_schema)
        by_plan(by,scope)
        local meta=order_metadata(input.name,by,ctx)
        if #step.inputs>1 then
          if by.notsorted or next(flags) then
            reject(by,'SEM-BY-SOURCE','Interleaving requires sorted SET inputs without IN= flags')
          end
          for _,src in ipairs(step.inputs) do verify_by_sort(src,by,column_index(src.columns),ctx) end
          require_order(by)
        elseif by.notsorted then require_order(by)
        elseif ctx.options.spark_fidelity~='idiomatic' or meta.sorted_by or not (meta.key or meta.sequence) then
          verify_by_sort(input,by,scope,ctx)
          -- A verified BY sort and the sequence that breaks ties can be
          -- supplied separately. Keep the sort proof for partition rewrites.
          if ctx.options.spark_fidelity=='idiomatic' then step.by_plan.sorted=true end
        else
          warn(by,'SAS-BY-001','Verify that '..input.name..' is grouped in BY order. No sorted_by metadata was supplied.')
        end
        skip[by]=true
      end
    elseif st.kind=='ByStatement' then
      reject(st,'SEM-BY-SOURCE','Expected BY after SET or MERGE')
    elseif st.kind=='SumStatement' then sum_statement(st)
    elseif st.kind=='Assignment' then
      statement_assignment(st)
    elseif symputx(st) then
      if not captures or not st.runtime_binding or not st.arguments[2] then
        reject(st,'SEM-SYMPUTX','Expected a final CALL SYMPUTX with a quoted name in DATA _NULL_')
      end
      local function capture_field(name,value)
        while bindings[name] or descriptors[name] do name=name..'_' end
        assignment({target={raw=name,key=name},span=st.span},nil,nil,nil,value)
        local keep=step.output_targets[1].keep
        keep[#keep+1]=name
        return name
      end
      if has_input and not captures.ordinal then
        if not iteration then
          local col=version('iteration_number',numeric)
          col.automatic=true
          iteration={span=st.span,target=col}
        elseif iteration.target.type.semantic_kind=='reference_id' then
          reject(st,'SEM-SYMPUTX','Use sequential _N_ when capturing the final observation')
        end
        captures.ordinal=capture_field('__sas_capture_order',{kind='variable',span=st.span,
          version_id=iteration.target.version_id,name=iteration.target.name,type=numeric})
      end
      local value=assignment_value(scalar(st.arguments[2],bindings,ctx),st)
      if value.type.kind~='numeric' and value.type.kind~='character' then
        reject(st,'SEM-SYMPUTX','Expected a numeric or character value')
      end
      local field=capture_field('__sas_capture_'..st.runtime_binding,value)
      captures.fields[#captures.fields+1]={id=st.runtime_binding,field=field,type=value.type}
    elseif st.kind=='PutList' then
      if not records or st~=ast.statements[#ast.statements] or bindings._sas_record or #st.items==0 then
        reject(st,'SEM-PUT-LIST','Expected one final list PUT in idiomatic DATA _NULL_')
      end
      local args={}
      for i,item in ipairs(st.items) do args[i]=scalar(item,bindings,ctx) end
      warn(st,'SAS-PUT-001','PUT returns a line DataFrame in queries. Review display formats and line order before logging.')
      assignment({target={raw='_sas_record',key='_sas_record'},span=st.span},nil,nil,nil,
        {kind='call',function_id='SAS_PUT_LIST',args=args,type={kind='character',length=32767},span=st.span})
    elseif st.kind=='PutVarying' then
      if not records or st~=ast.statements[#ast.statements] or bindings._sas_record or st.width<1 or st.width>32767 then
        reject(st,'SEM-PUT-VARYING','Expected one final PUT field $VARYINGw. length in DATA _NULL_ (1-32767 bytes)')
      end
      local function variable(id) return scalar({tag='VariableRef',name=id,span=st.span},bindings,ctx) end
      local field,length=variable(st.field),variable(st.length)
      if field.type.kind~='character' or length.type.kind~='numeric' then
        reject(st,'SEM-PUT-VARYING','Expected a character field and numeric length variable')
      end
      assignment({target={raw='_sas_record',key='_sas_record'},span=st.span},nil,nil,nil,
        {kind='call',function_id='SAS_VARYING',args={field,length,{kind='literal',value=st.width,type=numeric,span=st.span}},
         type={kind='character',length=st.width},span=st.span})
    elseif st.kind=='CallStatement' and st.routine.key=='missing' then call_missing(st)
    elseif st.kind=='CallStatement' and st.routine.key=='sortc' then
      local args,seen={},{}
      local variables=arrays.expand_of(st.arguments,step_arrays,reject)
      if #variables==0 then reject(st,'FUNC-ARITY','CALL SORTC needs character variables') end
      for i,arg in ipairs(variables) do
        local key=arg.tag=='VariableRef' and arg.name.key
        if not key or seen[key] or retained[key] or sums[key] then
          reject(arg,'FUNC-SORTC','CALL SORTC requires distinct mutable variables')
        end
        seen[key]=true
        args[i]=scalar(arg,bindings,ctx)
        if args[i].type.kind~='character' then reject(arg,'FUNC-TYPE','CALL SORTC requires character variables') end
      end
      -- Snapshot every input version before assigning any of the targets.
      for i,arg in ipairs(variables) do
        local values={table.unpack(args)}
        values[#values+1]={kind='literal',value=i-1,type=numeric,span=st.span}
        assignment({target=arg.name,span=st.span},nil,nil,nil,
          {kind='call',function_id='SAS_SORTC',args=values,type=args[i].type,span=st.span})
      end
    elseif st.kind=='CallStatement' and ctx.options.dialect:lower()=='pyspark' and
        (st.routine.key=='prxchange' or st.routine.key=='prxsubstr' or st.routine.key=='prxnext' or capture_call) then
      local a=st.arguments
      local routine=st.routine.key
      local min=routine=='prxnext' and 6 or capture_call and 4 or 3
      local max=routine=='prxnext' and 6 or 4
      if #a<min or #a>max then reject(st,'FUNC-PRX-CALL','Invalid CALL '..routine:upper()..' arity') end
      local function result(name,args,identity)
        return spark_runtime.resolve(st,name,args,identity and function(arg) return arg end or
          function(arg) return scalar(arg,bindings,ctx) end,reject)
      end
      local function distinct(outputs)
        local seen={}
        for _,arg in ipairs(outputs) do
          if arg.tag~='VariableRef' or seen[arg.name.key] then
            reject(arg,'FUNC-PRX-CALL','CALL PRX requires distinct output variables')
          end
          seen[arg.name.key]=true
        end
      end
      local function store(arg,value)
        if arg.tag~='VariableRef' or retained[arg.name.key] or sums[arg.name.key] then
          reject(arg,'FUNC-PRX-CALL','CALL PRX output requires a mutable, non-retained variable')
        end
        assignment({target=arg.name,span=st.span},nil,nil,nil,value)
      end
      if routine=='prxchange' then
        store(a[4] or a[3],result('PRXCHANGE',{a[1],a[2],a[3]}))
      elseif routine=='prxnext' then
        distinct({a[2],a[5],a[6]})
        local args={a[1],a[2],a[3],a[4]}
        local position=result('SAS_PRXNEXT_POSITION',args)
        local length=result('SAS_PRXNEXT_LENGTH',args)
        local start=result('SAS_PRXNEXT_START',args)
        store(a[5],position)
        store(a[6],length)
        store(a[2],start)
        ctx.prx_capture={handle=position.args[1],start=position.args[2],stop=position.args[3],source=position.args[4]}
      elseif capture_call then
        distinct({a[3],a[4]})
        local last=ctx.prx_capture
        local handle=scalar(a[1],bindings,ctx)
        if not last or not handle.version_id or handle.version_id~=last.handle.version_id then
          reject(st,'FUNC-PRX-CAPTURE','CALL PRXPOSN requires a preceding match with the same handle')
        end
        local args={handle,scalar(a[2],bindings,ctx),last.source,last.start,last.stop}
        local name='SAS_PRXPOSN'..(last.start and '_NEXT' or '')
        local position=result(name..'_POSITION',args,true)
        local length=result(name..'_LENGTH',args,true)
        store(a[3],position)
        store(a[4],length)
      else
        distinct({a[3],a[4]})
        local position=result('SAS_PRXSUBSTR_POSITION',{a[1],a[2]})
        local length=a[4] and result('SAS_PRXSUBSTR_LENGTH',{a[1],a[2]})
        store(a[3],position)
        if length then store(a[4],length) end
        ctx.prx_capture={handle=position.args[1],source=position.args[2]}
      end
    elseif st.kind=='StopStatement' or st.kind=='DeleteStatement' then
      -- An unconditional STOP before any OUTPUT prevents implicit output
      -- on the first iteration. Conditional STOP requires ordered execution.
      if st.kind=='StopStatement' then
        for _,op in ipairs(step.statements) do
          if op.kind=='output' or op.kind=='counted_loop' and #op.outputs>0 then
            reject(st,'SEM-STOP','STOP after explicit OUTPUT requires ordered execution')
          end
        end
      end
      subset(st,{kind='literal',value=0,type=numeric,span=st.span})
    elseif st.kind=='SubsettingIf' then
      ctx.queue_call=queue_resolver()
      subset(st,test(st.condition))
      ctx.queue_call=nil
    elseif st.kind=='WhereStatement' then
      if where then reject(st,'SEM-WHERE','Combining multiple WHERE statements is unsupported') end
      where=st
    elseif st.kind=='OutputStatement' then output(st)
    elseif st.kind=='IfStatement' then conditional(st)
    elseif st.kind=='SelectGroup' then select_group(st)
    elseif st.kind=='CountedDo' or st.kind=='ConditionalDo' then append_loop(st)
    elseif st.kind=='Continue' or st.kind=='Leave' then loop_control(st)
    elseif st.kind=='AttributeStatement' and st.attribute=='ARRAY' then declare_array(st)
    elseif st.kind=='AttributeStatement' and st.attribute=='RETAIN' then
      retained_state.declare(st,step_arrays['\0members'],retain_slot,reject)
    elseif st.kind=='AttributeStatement' then attribute(st)
    elseif st.kind~='CommentStatement' then
      reject(st,'SEM-DATA-UNSUPPORTED','No validated DATA-step plan for '..st.kind)
    end
  end
  if inline_infile and not step.inline then reject(inline_infile,'SEM-DATALINES','Inline INFILE requires INPUT and DATALINES') end
  for _,sum in pairs(sums) do sum.operation.initial=sum.initial or 0 end
  if iteration then
    if iteration.target.type.semantic_kind=='reference_id' then
      step.reference_id=iteration
      warn(iteration,'SAS-REFERENCE-ID','Unique _N_ values can have gaps and are stable only within this generated snapshot.')
    elseif step.inline or #step.inputs==0 then
      local expr={kind='literal',value=1,type=numeric,span=iteration.span}
      if step.inline then
        local ordinal=step.inline.columns[#step.inline.columns]
        expr={kind='variable',name=ordinal.name,version_id=ordinal.version_id,type=numeric,span=iteration.span}
      end
      table.insert(initials,1,{kind='assign',span=iteration.span,target=iteration.target,expr=expr,temporary=true})
    else
      -- The folded IF left must run after the iteration counter, so
      -- observations belonging only to the right input still increment it.
      if step.merge and step.merge.left_only then step.merge.left_marker=step.master_flag end
      iteration.order=require_order(iteration,step.merge~=nil,nil,captures and 'symputx')
      step.iteration=iteration
    end
  end
  if end_flag and end_flag.accessed then
    -- Like _N_, END= sees the scan after WHERE/slicing, before subsetting IF.
    step.end_of_input={target=end_flag,span=end_flag.span,order=require_order(end_flag,false,nil,'end')}
  end
  if step.by_plan then
    local plan=step.by_plan
    plan.flags={}
    local include_right_only=false
    for _,flag in ipairs(plan.candidates) do
      if flag.target.accessed then
        flag.target.accessed=nil
        plan.flags[#plan.flags+1]=flag
        if flag.depth<#plan.prefix then include_right_only=true end
      end
    end
    plan.candidates=nil
    if #plan.flags>0 then
      -- SAS computes BY flags before evaluating IF left. Right-only rows can
      -- be at either boundary of a wider BY prefix.
      local full_merge=step.merge and step.merge.left_only and (include_right_only or step.merge.left_marker~=nil)
      if full_merge then step.merge.left_marker=step.master_flag end
      local meta=order_metadata(step.inputs[1].name,plan,ctx)
      if ctx.options.spark_fidelity=='idiomatic' and not step.merge and not by_statement.notsorted
          and not meta.sequence and not meta.key then
        -- Only boundary flags can use this partial order. LAG, sums and
        -- retained state still require a verified observation sequence.
        local keys={}
        for _,term in ipairs(meta.sorted_by or {}) do
          local key=type(term)=='table' and term or {name=term}
          if type(key.name)~='string' then reject(plan,'SEM-BY-SORT','Expected named sort columns') end
          keys[#keys+1]=key
        end
        plan.order=require_order(plan,false,keys)
        warn(plan,'SEM-BY-TIES','FIRST./LAST. use sort keys alone. Spark may choose different rows for ties. Supply a unique observation sequence for stable results.')
      else
        plan.order=require_order(plan,full_merge)
      end
    end
  end
  if where then
    local input=step.inputs[1]
    if #step.inputs~=1 or input.where then reject(where,'SEM-WHERE','WHERE requires one SET input without an input WHERE option') end
    local scope={}
    for _,col in ipairs(input.columns) do scope[col.name:lower()]=col end
    input.where=test(where.condition or where.expression,scope)
  end
  for _,input in ipairs(step.inputs) do
    for _,col in ipairs(input.columns) do
      if ctx.date_inputs[col.version_id] then col.date_input=true end
    end
  end
  -- Only materialize NOBS after a read. It counts the full inputs, before
  -- WHERE or observation limits, and is never part of the output PDV.
  if nobs and nobs.accessed then
    step.count_sources={}
    step.input_schema[#step.input_schema+1]=nobs
    for i,input in ipairs(step.inputs) do
      step.count_sources[i]=input.name
      input.count_name=nobs.name
      input.columns[#input.columns+1]=i==1 and nobs or version(nobs.name,numeric)
      input.full_width=false
    end
  end
  local order={}
  local function format_column(col)
    local key=col.name:lower()
    col.attributes=with_informat(with_format(col.attributes,formats[key]),informats[key])
    col.type=calendar_type(col.type,col.attributes,ctx)
    if labels[key] then
      local attr={}
      for k,v in pairs(col.attributes or {}) do attr[k]=v end
      attr.label=labels[key]
      col.attributes=attr
    end
    return col
  end
  for _,key in ipairs(keys) do
    local col=bindings[key] or bindings[descriptor_scope](key)
    if not col then reject(ast,'SEM-FORMAT','Column is otherwise undefined: '..key) end
    if not hidden[key] then order[#order+1]=format_column(col) end
  end
  local statements,uninitialized={},{}
  for _,st in ipairs(initials) do
    if st.declaration and st.declaration.attribute and st.expr.kind=='missing' and
        bindings[st.target.name:lower()]==st.target and not st.declaration.from_input then
      uninitialized[#uninitialized+1]=st.target.name
    end
    if (not st.declaration or not st.declaration.from_input) and
        (not st.retain or retained[st.target.name:lower()]) then statements[#statements+1]=st end
  end
  if #uninitialized>0 then
    warn(ast,'SAS-UNINITIALIZED','Declared but never populated. Using missing values for '..table.concat(uninitialized,', ')..'.')
  end
  if fold_retained and has_input then
    retained_state.fold(step,initials,retained,bindings,require_order,warn,reject)
  end
  for _,st in ipairs(step.statements) do statements[#statements+1]=st end
  step.statements=statements
  -- Projection lists can reference columns introduced later in the step.
  for _,st in ipairs(projections) do
    local key=st.attribute:lower()
    local names=statement_options[key] or {}
    local function invalid(message) reject(st,'SEM-PROJECTION',message) end
    local members,at=arrays.members(st.entries,1,step_arrays['\0members'],invalid,function(count)
      if count+#names>32767 then invalid('Variable list exceeds 32767 entries') end
    end)
    if st.entries[at] then invalid('Expected a column name or variable list') end
    for _,id in ipairs(members) do names[#names+1]=id.key end
    statement_options[key]=names
  end
  local visible={}
  for _,target in ipairs(step.output_targets) do
    local effective={}
    for _,key in ipairs{'keep','drop','rename'} do
      if target[key] and statement_options[key] then reject(ast,'SEM-PROJECTION','Combined dataset and statement '..key..' is unsupported') end
      effective[key]=target[key] or statement_options[key]
      target[key]=effective[key]
    end
    if effective.keep and effective.drop then reject(ast,'SEM-PROJECTION','Combined KEEP and DROP is unsupported') end
    visible[#visible+1]={name=target.name,columns=projection(order,effective,target,ctx),
      in_place=target.properties and (target.properties.work_update or target.properties.permanent_update)}
  end
  -- A variable first assigned after an OUTPUT needs an initialized PDV value.
  -- The current SSA model requires it to exist at each reachable output.
  local available={}
  for _,col in ipairs(step.input_schema) do available[col.name:lower()]=col end
  local emitted={}
  local explicit=false
  local function snapshot(st,overrides)
      explicit=true
      if #st.targets==0 then
        for _,target in ipairs(step.output_targets) do emitted[target.name]=true end
      else
        for _,target in ipairs(st.targets) do emitted[target]=true end
      end
      st.output_versions={}
      for _,col in ipairs(order) do
        local key=col.name:lower()
        local current=overrides and overrides[key] or available[key]
        if not current then reject(st,'SEM-OUTPUT','OUTPUT precedes initialization of '..col.name) end
        st.output_versions[#st.output_versions+1]=format_column(current)
      end
  end
  for _,st in ipairs(step.statements) do
    if st.kind=='assign' or st.kind=='ordered_sum' or st.kind=='ordered_value' and st.mode~='queue' then
      if not st.temporary then available[st.target.name:lower()]=st.target end
    elseif st.kind=='retained_chain' then
      for _,item in ipairs(st.assignments) do
        if not item.temporary then available[item.target.name:lower()]=item.target end
      end
    elseif st.kind=='output' then snapshot(st)
    elseif st.kind=='counted_loop' then
      for _,event in ipairs(st.outputs) do
        local overrides={}
        event.columns={}
        for _,field in ipairs(st.fields) do
          local col=field.final
          local saved=version(col.name,col.type,col.attributes)
          event.columns[#event.columns+1]=saved
          overrides[col.name:lower()]=saved
        end
        snapshot(event,overrides)
      end
      for _,field in ipairs(st.fields) do available[field.final.name:lower()]=field.final end
    end
  end
  if explicit then
    for _,target in ipairs(step.output_targets) do
      if not emitted[target.name] then reject(ast,'SEM-OUTPUT','No explicit OUTPUT writes to '..target.name) end
    end
  elseif step.inline and #step.statements==0 and #visible==1 and ctx.options.spark_lazy_work
      and symbols.dataset_key(visible[1].name):match('^work%.') then
    visible[1].inline_order={target=step.output_targets[1],ordinal=step.inline.columns[#step.inline.columns]}
  end
  if single_set_schema and not explicit then
    inherit_set_order(step.inputs[1],visible,ctx)
  elseif ctx.options.spark_fidelity=='idiomatic' then
    if single_set_schema then
      inherit_output_order(step,visible,ctx)
      inherit_loop_order(step,visible,ctx)
    elseif step.merge and not step.merge.sequential and step.merge.left_only then inherit_merge_keys(step,visible,ctx) end
  end
  if policy then policy.finish() end
  step.final_versions=order
  if captures then
    if explicit then reject(ast,'SEM-SYMPUTX','CALL SYMPUTX does not support explicit OUTPUT') end
    for _,field in ipairs(captures.fields) do ctx.runtime_bindings[field.id]=field end
  end
  return step,nil,nil,records and {} or visible
end

local function sql_statement(st,ctx)
  local target=st.kind=='CreateTableAs' and dataset(st.name,ctx) or nil
  local q=target and st.query or st
  if q.kind~='SelectStatement' or #q.from~=1 or #q.joins>0 or q.where or q.having
    or #q.group_by>0 or #q.order_by>0 or q.distinct then
    reject(q,'SEM-SQL-UNSUPPORTED','Expected a single-table PROC SQL projection')
  end
  local src=q.from[1]
  if src.kind~='TableReference' or #src.dataset_options>0 then
    reject(src,'SEM-SQL-SOURCE','Expected a named table without dataset options')
  end
  local name=dataset(src.name,ctx)
  if target and symbols.dataset_key(target)==symbols.dataset_key(name) then reject(st,'SEM-OVERWRITE','CREATE TABLE reads its destination') end
  local schema=columns_for(name,src,ctx)
  local lookup,selected,seen={}, {}, {}
  local source_parts={}
  for part in name:gmatch('[^.]+') do source_parts[#source_parts+1]=part end
  local plan={kind='select',columns={},from={name={parts=source_parts}}}
  for _,col in ipairs(schema) do lookup[col.name:lower()]=col end
  local function project(col,alias,item)
    if not col then reject(item,'SEM-UNBOUND','Unknown PROC SQL column') end
    local out=alias and spelling(alias,ctx.options) or col.name
    if out=='' or out:find('%z') then reject(item,'SEM-NAME','Invalid SQL column alias') end
    if seen[out:lower()] then reject(item,'SEM-SQL-COLUMN','Duplicate output column '..out) end
    seen[out:lower()]=true
    local attributes=with_format(col.attributes,item.format)
    plan.columns[#plan.columns+1]={expr={kind='identifier',identifier={name=col.source_name or col.name},
      type=col.type,span=item.span},alias=out,attributes=attributes}
    selected[#selected+1]={name=out,type=col.type,attributes=attributes}
  end
  for _,item in ipairs(q.items) do
    if item.length then reject(item,'SEM-SQL-LENGTH','SELECT LENGTH= requires Spark or PySpark') end
    local expr=item.expression
    if expr.kind=='Star' and not item.alias and not item.format then
      for _,col in ipairs(schema) do project(col,nil,item) end
    elseif expr.kind=='ColumnReference' and #expr.parts==1 then
      project(lookup[expr.parts[1].key],item.alias,item)
    else reject(item,'SEM-SQL-COLUMN','Only column projections and * are integrated') end
  end
  local target_path
  if target then
    target_path={parts={}}
    for i,id in ipairs(st.name.parts) do target_path.parts[i]=spelling(id,ctx.options) end
  end
  return {kind='proc',proc_kind='sql',plan=plan,span=st.span,output_target=target_path},target,selected
end

local aggregates={COUNT='COUNT',FREQ='COUNT',N='COUNT',NMISS='NMISS',SUM='SUM',AVG='AVG',MEAN='AVG',
  MIN='MIN',MAX='MAX',RANGE='RANGE',STD='STDDEV_SAMP',VAR='VAR_SAMP'}

local function scan_sql_expression(value,visit,grouped,seen)
  if type(value)~='table' then return end
  -- CALCULATED aliases form a DAG. Inspect each shared producer only once.
  seen=seen or {}
  if seen[value] then return end
  seen[value]=true
  if grouped and grouped(value) then return end
  if value.kind=='aggregate' or value.column_id then visit(value); return end
  for key,child in pairs(value) do
    if key~='resolved_signature' and key~='span' and key~='type' then
      scan_sql_expression(child,visit,grouped,seen)
    end
  end
end
-- ORDER BY on a projected unique key supplies logical order even if the
-- physical write skips sorting. Only key-preserving equijoins qualify.
local function sql_order(plan,cols,relations,ctx)
  if not plan.from or not relations[1] or #(plan.order_by or {})==0 then return end
  for _,rel in ipairs(relations) do if not rel.name then return end end
  for i,join in ipairs(plan.joins) do
    local on,right=join.on,relations[i+1]
    local how=join.type:lower()
    if (how~='left' and how~='inner') or not on or on.operator~='=' or
        not on.left.column_id or not on.right.column_id then return end
    local a,b=on.left.column_id,on.right.column_id
    if a:sub(1,#right.prefix)==right.prefix then a,b=b,a end
    if a:sub(1,#right.prefix)==right.prefix then return end
    local unique=false
    for _,key in ipairs(unique_keys(order_metadata(right.name,join,ctx))) do
      if #key==1 and b==right.prefix..key[1]:lower() then unique=true end
    end
    if not unique then return end
  end
  local projected,ordered,terms={},{},{}
  for i,field in ipairs(plan.columns) do
    if field.expr.column_id then projected[field.expr.column_id]=cols[i].name end
  end
  for i,item in ipairs(plan.order_by) do
    local id=(item.semantic_expr or item.expr).column_id
    if not projected[id] then return end
    ordered[id]=true
    terms[i]={name=projected[id],descending=item.direction=='desc'}
  end
  local left=relations[1]
  for _,key in ipairs(unique_keys(order_metadata(left.name,plan,ctx))) do
    local names={}
    for i,name in ipairs(key) do
      local id=left.prefix..name:lower()
      if not ordered[id] then break end
      names[i]=projected[id]
    end
    if #names>0 and #names==#key then
      return {sorted_by=terms,sequence=terms,unique_by={names}}
    end
  end
end

-- A scalar summary correlated by equality has at most one row per set of
-- keys. Keep unmatched outer rows so SAS missing comparisons still apply.
local function correlated_summary(n,inner,links,alias,lookup,value)
  local aggregate=inner.columns[1].expr
  if aggregate.kind~='aggregate' or #inner.order_by>0 or #inner.joins>0 then
    reject(n,'SEM-SQL-SCALAR','Correlated WHERE requires a single summary function over one source')
  end
  inner.columns[1].alias=alias
  local join={type='left',source={query=inner,alias=alias}}
  local keys={}
  for i,link in ipairs(links) do
    local key=link.inner
    local ref=keys[key.column_id]
    if not ref then
      local name=alias..'_key_'..i
      while lookup[name]~=nil do name=name..'_' end
      inner.group_by[#inner.group_by+1]=key
      inner.columns[#inner.columns+1]={expr=key,alias=name}
      ref={kind='identifier',identifier={identifier={name=name},qualifier=alias},
        type=key.type,column_id=alias..'.'..name,output_name=name}
      keys[key.column_id]=ref
    end
    local on=binary(link.node,'=',link.outer,ref,true)
    join.on=join.on and binary(link.node,'and',join.on,on,true) or on
  end
  -- An empty input has count zero. Other summaries yield missing.
  if aggregate.function_id=='COUNT' or aggregate.function_id=='NMISS' then
    value={kind='conditional',test=binary(n,'=',value,sql_missing(numeric,n),true),
      if_true={kind='literal',value=0,type=numeric,span=n.span},if_false=value,type=numeric,span=n.span}
  end
  return join,value
end

-- Project completed operands by name before ordinary positional UNION.
-- This keeps DISTINCT inside an earlier arm ahead of any later projection.
local function corresponding_union(arm,left,first,right,second)
  local function index(columns)
    local by_name={}
    for _,field in ipairs(columns) do by_name[field.name:lower()]=field end
    return by_name
  end
  local a,b=index(first),index(second)
  local function project(plan)
    return {kind='select',from={query=plan,alias='__sas_union'},columns={}}
  end
  local lhs,rhs=project(left),project(right)
  local cols,other={},{}
  local function append(out,schema,source,field)
    local value
    if source then
      value={kind='identifier',identifier={name=source.name},type=source.type}
    else
      value=sql_missing(field.type,arm,field.type.length)
    end
    out.columns[#out.columns+1]={expr=value,alias=field.name,set_key=not arm.all}
    schema[#schema+1]={name=field.name,type=value.type,attributes=field.attributes}
  end
  local function align(field)
    local key=field.name:lower()
    append(lhs,cols,a[key],field)
    append(rhs,other,b[key],field)
  end
  for _,field in ipairs(first) do
    if arm.outer or b[field.name:lower()] then align(field) end
  end
  if arm.outer then
    for _,field in ipairs(second) do
      if not a[field.name:lower()] then align(field) end
    end
  end
  if #cols==0 then reject(arm,'SEM-SQL-UNION','UNION CORR requires a common column name') end
  return lhs,cols,rhs,other
end

-- Existence is a row-preserving filter, even when there are repeated right
-- keys. Under OR/NOT use a single marker per normalized key instead of
-- filtering the left table before the enclosing predicate is evaluated.
local function exists_filter(n,plan,inner,links,alias,negated,marker)
  if not plan.from then reject(n,'SEM-SQL-EXISTS','EXISTS requires an outer table') end
  local function ref(name,typ)
    return {kind='identifier',identifier={identifier={name=name},qualifier=alias},type=typ,
      column_id=alias..'.'..name,output_name=name}
  end
  local matched=ref('matched',numeric)
  if #links==0 then
    -- A global COUNT always yields one row, including for the empty set.
    local counted={kind='select',from={query=inner,alias=alias},
      columns={{expr={kind='aggregate',function_id='COUNT',star=true,args={},type=numeric},alias='matched'}}}
    plan.joins[#plan.joins+1]={type='cross',source={query=counted,alias=alias}}
    plan.hidden_join_columns=true
    return binary(n,negated and '=' or '>',matched,{kind='literal',value=0,type=numeric},true)
  end
  -- Only the link fields must survive the inner projection. SELECT 1,
  -- SELECT * and SELECT key all test the existence of the same rows.
  inner.columns,inner.order_by,inner.distinct={},{},marker
  local on
  for i,link in ipairs(links) do
    local key,name=link.inner,'__key_'..i
    if marker then
      if link.operator~='=' then
        reject(n,'SEM-SQL-EXISTS','EXISTS under OR or nested NOT requires equality links')
      end
      if key.type.kind=='character' then key={kind='call',function_id='TRIMN',args={key},type=key.type} end
    end
    inner.columns[i]={expr=key,alias=name}
    local test=binary(link.node,link.operator,link.outer,ref(name,key.type),true)
    on=on and binary(link.node,'and',on,test,true) or test
  end
  local how=marker and 'left' or negated and 'left_anti' or 'left_semi'
  plan.joins[#plan.joins+1]={type=how,source={query=inner,alias=alias},on=on}
  if marker then
    inner.columns[#inner.columns+1]={expr={kind='literal',value=1,type=numeric},alias='matched'}
    plan.hidden_join_columns=true
    return binary(n,negated and '=' or '^=',matched,sql_missing(numeric,n),true)
  end
end

local function spark_sql_statement(st,ctx,noprint)
  local into_singleton
  local target=st.kind=='CreateTableAs' and dataset(st.name,ctx) or nil
  local target_key=target and symbols.dataset_key(target)
  local output_properties
  local function path(name)
    local parts={}
    for part in name:gmatch('[^.]+') do parts[#parts+1]=part end
    return {parts=parts}
  end

  local query
  query=function(q,set_input,correlation)
    if q.kind=='SetQuery' then
      local plan,cols=query(q.first)
      local order
      for i,arm in ipairs(q.unions) do
        local branch=arm.query
        -- The parser consumes a trailing ORDER BY in the last SELECT.
        -- Bind it in the first arm's output namespace, after all set operations.
        if i==#q.unions and #branch.order_by>0 then
          order=branch.order_by
          branch=setmetatable({order_by={}},{__index=branch})
        end
        local right,other=query(branch)
        if arm.corresponding then
          plan,cols,right,other=corresponding_union(arm,plan,cols,right,other)
        end
        if #cols~=#other then reject(arm,'SEM-SQL-UNION','UNION requires equal column counts') end
        for i,col in ipairs(cols) do
          local t=other[i].type
          if col.type.kind~=t.kind then reject(arm,'SEM-SQL-UNION','UNION requires compatible column types') end
          if ctx.calendar_fields and t.kind=='numeric' then
            col.type=stacked_type(ctx,col.type,t,arm)
          end
          if t.kind=='character' and t.length>col.type.length then
            -- Keep the first arm's name and formats, but size the descriptor
            -- for both arms. Its attributes may be shared with the input.
            local attr={}
            for k,v in pairs(col.attributes or {}) do attr[k]=v end
            attr.length=t.length
            col.type,col.attributes=t,attr
          end
        end
        plan={kind='set_operation',op=arm.all and 'union_all' or 'union',left=plan,right=right,
          set_columns=cols}
      end
      if order then
        local source={kind='SubqueryTable',span=q.span}
        return query({kind='SelectStatement',span=q.span,from={source},joins={},group_by={},
          items={{expression={kind='Star'}}},order_by=order},{plan,cols})
      end
      return plan,cols
    end
    if q.kind~='SelectStatement' or #q.from>1 then
      reject(q,'SEM-SQL-UNSUPPORTED','Expected SELECT with at most one FROM source and explicit JOINs')
    end
    if q.into and (q~=st or not noprint or ctx.options.dialect:lower()~='pyspark') then
      reject(q.into,'SEM-SQL-INTO','SELECT INTO a macro variable requires PROC SQL NOPRINT and Python output with --target pyspark')
    end
    local sources, qualified, lookup, aliases={}, {}, {}, {}
    local function membership_filter(n)
      if not n then return false end
      if n.kind=='ExistsExpression' then return true end
      if n.kind=='InExpression' then return ctx.options.spark_fidelity=='idiomatic' and n.subquery~=nil end
      if n.kind=='BinaryExpression' then return membership_filter(n.lhs) or membership_filter(n.rhs) end
      if n.kind=='UnaryExpression' then return membership_filter(n.rhs) end
    end
    local qualify=#q.joins>0 or membership_filter(q.where)
    -- Resolve SAS references through their original aliases, but let Spark
    -- qualify joined columns by member name when that name is unambiguous.
    local use_members=qualify and ctx.options.spark_fidelity=='idiomatic'
    if use_members then
      local seen={}
      local function check(src)
        local parts=src and src.name and src.name.parts
        local key=parts and parts[#parts].key
        if not key or seen[key] then use_members=false; return end
        seen[key]=true
      end
      check(q.from[1])
      for _,join in ipairs(q.joins) do check(join.table) end
    end
    local relations={}
    local idiomatic=ctx.options.spark_fidelity=='idiomatic'
    local function relation(src)
      local name,alias,inner,fields
      if (idiomatic or set_input) and src.kind=='SubqueryTable' then
        if set_input then inner,fields=table.unpack(set_input)
        else inner,fields=query(src.query) end
        alias=src.alias and spelling(src.alias,ctx.options) or ('__sas_derived_'..(#relations+1))
      else
        if src.kind~='TableReference' or #src.dataset_options>0 then
          reject(src,'SEM-SQL-SOURCE','Expected a named table without dataset options')
        end
        name=dataset(src.name,ctx)
        if target_key and target_key==symbols.dataset_key(name) then
          if not lazy_work(ctx,target_key) then reject(src,'SEM-OVERWRITE','CREATE TABLE reads its destination') end
          output_properties={work_update=true}
        end
        alias=spelling(src.alias or src.name.parts[#src.name.parts],ctx.options)
        fields=columns_for(name,src,ctx)
      end
      local key=alias:lower()
      if qualified[key] then reject(src,'SEM-SQL-SOURCE','Duplicate table alias '..alias) end
      local qualifier=use_members and name:match('[^.]+$') or alias
      local binding={by_name={},columns={}}
      qualified[key]=binding
      relations[#relations+1]={name=name,prefix=key..'.'}
      for _,col in ipairs(fields) do
        local colkey=col.name:lower()
        local entry={kind='identifier',identifier={identifier={name=col.source_name or col.name},
          qualifier=(src.alias or qualify) and qualifier or nil},span=src.span,type=col.type,
          column_id=key..'.'..colkey,output_name=col.name,attributes=col.attributes}
        sources[#sources+1]=entry
        binding.by_name[colkey]=entry
        binding.columns[#binding.columns+1]=entry
        lookup[colkey]=lookup[colkey]==nil and entry or false
      end
      if inner then return {query=inner,alias=alias} end
      return {name=path(name),alias=not use_members and src.alias and alias or nil}
    end
    local expr
    local projecting,projection_references,filter_alias=false,{},false
    local where_plan
    local unqualified_aliases=false
    local function alias_expr(alias,n,allow_aggregate)
      if not alias then reject(n,'SEM-UNBOUND','Unknown PROC SQL alias') end
      if not allow_aggregate then
        scan_sql_expression(alias.expr,function(v)
          if v.kind=='aggregate' then reject(n,'SEM-SQL-AGG','Invalid aggregate placement or arity') end
        end)
      end
      return alias.expr
    end
    local function predicate(node,allow_aggregate)
      local e=expr(node,allow_aggregate)
      if not truth(e) then reject(node,'SEM-SQL-PREDICATE','Expected a numeric or Boolean predicate') end
      e.predicate_type=e.type.kind
      return e
    end
    -- PROC SQL predicates are Boolean internally, but a SAS flag used as a
    -- projected value or numeric summary argument must be a numeric 0/1.
    local function numeric_flag(value)
      if value.type.kind~='boolean' then return value end
      return {kind='cast',operand=value,target_type=numeric,type=numeric,span=value.span}
    end
    expr=function(n,allow_aggregate)
      local kind=n.kind
      if idiomatic and kind=='ScalarSubquery' and where_plan then
        local scope={outer=qualified,links={}}
        local inner,fields,singleton=query(n.query,nil,scope)
        -- An ungrouped summary without HAVING returns exactly one row,
        -- including on empty input. Never cross join a multi-row result.
        if not singleton or #fields~=1 or inner.having or not where_plan.from then
          reject(n,'SEM-SQL-SCALAR','WHERE requires a single ungrouped summary column without HAVING')
        end
        local alias='__sas_scalar_'..(#where_plan.joins+1)
        while qualified[alias] or lookup[alias]~=nil do alias=alias..'_' end
        local value={kind='identifier',identifier={identifier={name=alias},qualifier=alias},
          type=fields[1].type,column_id=alias..'.'..alias,output_name=alias}
        local join
        if #scope.links>0 then
          join,value=correlated_summary(n,inner,scope.links,alias,lookup,value)
        else
          local field={kind='identifier',identifier={name=fields[1].name},type=fields[1].type}
          local scalar={kind='select',columns={{expr=field,alias=alias}},
            from={query=inner,alias=alias}}
          join={type='cross',source={query=scalar,alias=alias}}
        end
        where_plan.joins[#where_plan.joins+1]=join
        where_plan.hidden_join_columns=true
        return value
      end
      if n.macro_parts then validate_macro_text(n,ctx) end
      if kind=='ColumnReference' and n.runtime_binding then return runtime_scalar(n,ctx) end
      if kind=='ColumnReference' and #n.parts<=2 then
        local entry
        if #n.parts==1 then entry=lookup[n.parts[1].key]
        else
          local binding=qualified[n.parts[1].key]
          entry=binding and binding.by_name[n.parts[2].key]
        end
        if entry==nil and unqualified_aliases and #n.parts==1 and aliases[n.parts[1].key] then
          return alias_expr(aliases[n.parts[1].key],n,allow_aggregate)
        end
        if not entry then reject(n,'SEM-UNBOUND','Unknown or ambiguous PROC SQL column') end
        return entry
      elseif kind=='CalculatedReference' then
        local value=alias_expr(aliases[n.identifier.key],n,allow_aggregate)
        if projecting and not value.column_id then projection_references[value]=true end
        if where_plan and not value.column_id then filter_alias=true end
        return value
      elseif kind=='NumericLiteral' then
        return number_literal(n)
      elseif kind=='StringLiteral' and not n.value:find('%z') then
        return {kind='literal',span=n.span,value=n.value,type={kind='character',length=n.stub_width or math.max(1,#n.value)},macro_parts=n.macro_parts}
      elseif kind=='SasTypedLiteral' and ({d=true,dt=true,t=true})[n.suffix] then
        if n.date_binding then return bound_date(n) end
        local parsed,issues=literals.scan(n.raw,1,ctx.options.yearcutoff)
        if not parsed or #issues>0 then reject(n,'SEM-DATE-LITERAL','Invalid SAS temporal literal') end
        local result=temporal_literal(parsed)
        result.span=n.span
        return result
      elseif kind=='SasMissingLiteral' or kind=='NullLiteral' then
        if kind=='SasMissingLiteral' and n.code~='.' and (ctx.options.strict or ctx.options.missing_policy=='preserve') then
          reject(n,'SEM-291','Special SAS missing requires an explicit representation or nonstrict collapse')
        end
        return {kind='missing',span=n.span,type=numeric,missing_kind=n.code or '.',
          null_represents_ordinary_missing=true}
      elseif kind=='BinaryExpression' then
        local op=n.operator:lower()
        local boolean_op=op=='and' or op=='or'
        local resolve=boolean_op and predicate or expr
        return binary(n,op,resolve(n.lhs,allow_aggregate),resolve(n.rhs,allow_aggregate),true,ctx)
      elseif kind=='UnaryExpression' then
        local op=n.operator:lower()
        local operand=(op=='not' and predicate or expr)(n.rhs,allow_aggregate)
        if op=='not' or operand.type.kind=='numeric' then
          return {kind='unary',operator=op,operand=operand,type=op=='not' and boolean or numeric,span=n.span}
        end
      elseif kind=='InExpression' and not n.subquery and #n.values>0 then
        return membership(n,function(item) return expr(item,allow_aggregate) end,'SEM-SQL-PREDICATE',false,ctx)
      elseif where_predicates[kind] then
        return where_predicate(n,kind,function(item) return expr(item,allow_aggregate) end)
      elseif kind=='CallExpression' and #n.callee==1 then
        if n.date_binding then return bound_date(n) end
        local name=n.callee[1].key:upper()
        if spark_formats.functions[name] and not n.distinct then
          return spark_formats.resolve(n,name,n.args,function(arg) return expr(arg,allow_aggregate) end,ctx,reject)
        end
        local aggregate=aggregates[name] or (idiomatic and name=='MEDIAN' and 'MEDIAN')
        local summary_call=aggregate and #n.args==1
        if runtime_supported(ctx,name) and not n.distinct and not summary_call then
          return runtime_scalar_function(n,name,n.args,function(arg) return expr(arg,allow_aggregate) end,ctx,true)
        end
        if (spark_scalar_functions[name] or character.functions[name] and name~='SAS_RESIZE') and not n.distinct then
          return spark_scalar_function(n,name,n.args,function(arg) return expr(arg,allow_aggregate) end)
        end
        -- A like-named SAS function takes over when a summary call has multiple arguments.
        if row_functions.functions[name] and not summary_call then
          return row_functions.resolve(n,name,n.args,function(arg) return expr(arg,allow_aggregate) end,reject,true)
        end
        if aggregate then
          if not allow_aggregate or #n.args~=1 then reject(n,'SEM-SQL-AGG','Invalid aggregate placement or arity') end
          local fn=aggregate
          local star=n.args[1].kind=='Star'
          if star and (name~='COUNT' or n.distinct) then reject(n,'SEM-SQL-AGG','Only COUNT(*) accepts a wildcard') end
          local args=star and {} or {numeric_flag(expr(n.args[1],false))}
          local count=fn=='COUNT' or fn=='NMISS'
          if not star and not count and args[1].type.kind~='numeric' then
            reject(n,'SEM-SQL-AGG','Aggregate requires a SAS numeric argument')
          end
          local function summary(function_id)
            return {kind='aggregate',function_id=function_id,args=args,star=star,sas_character_count=count and
              not star and args[1].type.kind=='character',distinct=n.distinct,
              type=(function_id=='MIN' or function_id=='MAX') and args[1].type or numeric,span=n.span}
          end
          if fn=='RANGE' then return binary(n,'-',summary('MAX'),summary('MIN'),true) end
          return summary(fn)
        end
        if temporal.functions[name] and not n.distinct then
          local args={}
          for i,arg in ipairs(n.args) do args[i]=expr(arg,allow_aggregate) end
          return temporal_call(n,name,args,ctx)
        end
        reject(n,'SEM-SQL-COLUMN','Unsupported PROC SQL function call: '..name)
      elseif kind=='CaseExpression' and #n.branches>0 then
        local result={kind='case',branches={},span=n.span}
        local base=n.base and expr(n.base,allow_aggregate)
        local values=ctx.options.spark_temporal_mode=='native' and {}
        local function branch_value(node)
          if node.kind=='NullLiteral' then return nil end
          local value=numeric_flag(expr(node,allow_aggregate))
          if values then values[#values+1]=value end
          if result.type and result.type.kind~=value.type.kind then reject(node,'SEM-SQL-CASE','CASE result types differ') end
          if not result.type or (value.type.length or 0)>(result.type.length or 0) then result.type=value.type end
          return value
        end
        for _,branch in ipairs(n.branches) do
          local when
          if base then
            local rhs=branch.condition.kind=='NullLiteral' and sql_missing(base.type,branch.condition)
              or expr(branch.condition,allow_aggregate)
            when=binary(branch.condition,'=',base,rhs,true)
          else when=predicate(branch.condition,allow_aggregate) end
          result.branches[#result.branches+1]={when=when,then_expr=branch_value(branch.value)}
        end
        if n.otherwise then result.else_expr=branch_value(n.otherwise)
        end
        result.type=values and calendar_choice(values,1) or result.type or numeric
        for i,b in ipairs(result.branches) do
          if not b.then_expr then
            b.then_expr=sql_missing(result.type,n.branches[i].value,result.type.length)
          end
        end
        if not result.else_expr and (result.type.kind=='character' or n.otherwise) then
          result.else_expr=sql_missing(result.type,n.otherwise or n,result.type.length)
        end
        return result
      end
      reject(n,'SEM-SQL-COLUMN','Unsupported PROC SQL expression '..kind)
    end

    local plan={kind='select',columns={},joins={},group_by={},order_by={},distinct=q.distinct}
    if q.from[1] then plan.from=relation(q.from[1]) end
    for _,join in ipairs(q.joins) do
      if join.using then reject(join,'SEM-SQL-SOURCE','JOIN USING requires a resolved merged column') end
      local source=relation(join.table)
      plan.joins[#plan.joins+1]={type=join.join_type,source=source,on=join.on and predicate(join.on,false)}
    end
    if q.mutation then
      for i,value in ipairs(q.values) do plan.columns[i]={expr=expr(value,false)} end
      if q.where then plan.where=predicate(q.where,false) end
      return plan,{}
    end
    local cols={}
    local function project(value,alias,item)
      value=numeric_flag(value)
      local name=alias and spelling(alias,ctx.options) or value.output_name or ('_col'..(#cols+1))
      local key=name:lower()
      if name=='' or name:find('%z') or aliases[key] then reject(item,'SEM-SQL-COLUMN','Invalid or duplicate output column '..name) end
      if item.length then
        if value.type.kind=='character' and value.type.semantic_kind~='digest' then
          if item.length<1 or item.length>32767 then
            reject(item,'SEM-SQL-LENGTH','Character LENGTH must be between 1 and 32767 bytes')
          end
          value=character_width(item,value,item.length,'SAS_CHAR_PAD')
        elseif value.type.kind~='numeric' or item.length~=8 then
          reject(item,'SEM-SQL-LENGTH','Expected a character column or numeric LENGTH=8')
        end
      end
      local attributes=with_format(value.attributes,item.format)
      local typ=calendar_type(value.type,attributes,ctx)
      if typ~=value.type then
        -- Preserve the numeric operand and type only this conversion.
        -- CALCULATED can consume the calendar alias in the same SELECT.
        value={kind='cast',operand=value,target_type=numeric,type=typ,span=item.span}
      end
      local id=value.identifier and value.identifier.identifier
      aliases[key]={name=name,expr=value}
      plan.columns[#plan.columns+1]={expr=value,alias=(not id or id.name~=name) and name or nil,
        attributes=attributes}
      if not item.format and value.kind=='aggregate' and (value.function_id=='MIN' or value.function_id=='MAX') then
        typ=copied_type(typ,value.args[1].attributes,ctx)
      end
      cols[#cols+1]={name=name,type=typ,attributes=attributes}
    end
    projecting=true
    for _,item in ipairs(q.items) do
      local node=item.expression
      local wildcard
      if not item.alias and not item.format and not item.length then
        if node.kind=='Star' then
          wildcard=sources
        elseif node.kind=='ColumnReference' and #node.parts==2 and node.parts[2].kind=='Wildcard' then
          local binding=qualified[node.parts[1].key]
          if not binding then reject(node,'SEM-UNBOUND','Unknown PROC SQL source '..node.parts[1].name) end
          wildcard=binding.columns
        end
      end
      if wildcard and correlation and correlation.exists and #q.items==1 and #q.joins>0
          and #q.group_by==0 and not q.having then
        -- SELECT * inside EXISTS need not name duplicate fields on a join.
        project({kind='literal',value=1,type=numeric,span=node.span},nil,item)
      elseif wildcard then
        local first=#plan.columns+1
        for _,value in ipairs(wildcard) do project(value,nil,item) end
        if ctx.options.spark_native_inputs and #wildcard>0 then
          plan.columns[first].wildcard_width=#wildcard
          plan.columns[first].qualified_star=node.kind~='Star'
        end
      else project(expr(node,true),item.alias,item) end
    end
    projecting=false
    if #cols==0 then reject(q,'SEM-SQL-COLUMN','SELECT has no output columns') end
    -- Only an explicit reference to a non-shadowed outer alias can correlate
    -- a WHERE summary. Do not make outer columns visible to other expressions.
    local function outer_column(node)
      if node.kind~='ColumnReference' or #node.parts~=2 then return end
      local name=node.parts[1].key
      local source=not qualified[name] and correlation.outer[name]
      return source and source.by_name[node.parts[2].key]
    end
    -- A semi/anti join tests membership without multiplying left-hand rows
    -- for duplicate keys. Resolve the nested SELECT in its own scope.
    local function where_clause(n,marker)
      local negated=n.kind=='UnaryExpression' and n.operator:lower()=='not'
      local exists=negated and n.rhs or n
      if exists.kind=='ExistsExpression' then
        local scope={outer=qualified,links={},exists=true}
        local inner=query(exists.query,nil,scope)
        local alias='__sas_exists_'..(#plan.joins+1)
        while qualified[alias] or lookup[alias]~=nil do alias=alias..'_' end
        return exists_filter(exists,plan,inner,scope.links,alias,negated,marker)
      end
      if negated and membership_filter(n.rhs) then
        return {kind='unary',operator='not',operand=where_clause(n.rhs,true),type=boolean,span=n.span}
      end
      local op=n.kind=='BinaryExpression' and (comparisons[n.operator:lower()]
        or (n.operator=='<>' or n.operator=='!=') and '^=')
      if correlation and not marker and op and (op=='=' or correlation.exists) then
        local outer,other=outer_column(n.lhs),n.rhs
        if not outer then
          outer,other=outer_column(n.rhs),n.lhs
          op=({['<']='>',['<=']='>=',['>']='<',['>=']='<='})[op] or op
        end
        if outer and other.kind=='ColumnReference' then
          local inner=expr(other,false)
          correlation.links[#correlation.links+1]={node=n,inner=inner,outer=outer,operator=op}
          return
        end
      end
      if n.kind=='BinaryExpression' and (membership_filter(n) or
          (correlation and not marker and n.operator:lower()=='and')) then
        local op=n.operator:lower()
        if op~='and' and op~='or' then reject(n,'SEM-SQL-IN','Expected a Boolean membership condition') end
        local a=where_clause(n.lhs,marker or op=='or')
        local b=where_clause(n.rhs,marker or op=='or')
        if a and b then return binary(n,op,a,b,true) end
        return a or b
      end
      if idiomatic and n.kind=='InExpression' and n.subquery then
        local right,fields=query(n.subquery)
        if #fields~=1 or not plan.from then
          reject(n,'SEM-SQL-IN','IN requires one subquery column and an outer table')
        end
        local alias='__sas_in_'..(#plan.joins+1)
        while qualified[alias] or lookup[alias]~=nil do alias=alias..'_' end
        local field=fields[1]
        local ref={kind='identifier',identifier={identifier={name=field.name},qualifier=alias},
          type=field.type,column_id=alias..'.'..field.name:lower(),output_name=field.name}
        local left=expr(n.value,false)
        if marker then
          -- Under OR/NOT, filtering early would discard rows needed by the
          -- other predicate. Join one marker per normalized membership key.
          local key=ref
          if field.type.kind=='character' then
            key={kind='call',function_id='TRIMN',args={ref},type=field.type}
          end
          local marked={kind='select',distinct=true,from={query=right,alias=alias},
            columns={{expr=key,alias='member_key'},
              {expr={kind='literal',value=1,type=numeric},alias='matched'}}}
          local function member(name,t)
            return {kind='identifier',identifier={identifier={name=name},qualifier=alias},type=t,
              column_id=alias..'.'..name,output_name=name}
          end
          plan.joins[#plan.joins+1]={type='left',source={query=marked,alias=alias},
            on=binary(n,'=',left,member('member_key',field.type),true)}
          plan.hidden_join_columns=true
          return binary(n,n.negated and '=' or '^=',member('matched',numeric),sql_missing(numeric,n),true)
        end
        local on=binary(n,'=',left,ref,true)
        plan.joins[#plan.joins+1]={type=n.negated and 'left_anti' or 'left_semi',
          source={query=right,alias=alias},on=on}
        return
      end
      return predicate(n,false)
    end
    if q.where then
      where_plan=plan
      plan.where=where_clause(q.where)
      where_plan=nil
    end
    local groups,group_expressions={},{}
    unqualified_aliases=true
    for _,g in ipairs(q.group_by) do
      local value
      if g.kind=='NumericLiteral' then
        local position=tonumber(g.value)
        if not position or not plan.columns[position] then
          reject(g,'SEM-SQL-GROUP','GROUP BY position must refer to a selected column')
        end
        value=alias_expr(plan.columns[position],g,false)
      else value=expr(g,false) end
      if value.column_id then groups[value.column_id]=true
      else group_expressions[#group_expressions+1]=value end
      plan.group_by[#plan.group_by+1]=value
    end
    if q.having then
      plan.having=predicate(q.having,true)
    end
    unqualified_aliases=false
    for _,o in ipairs(q.order_by) do
      local n=o.expression
      local value=n.kind=='ColumnReference' and #n.parts==1 and aliases[n.parts[1].key]
        or n.kind=='CalculatedReference' and aliases[n.identifier.key]
      if value then
        local out=value.name
        plan.order_by[#plan.order_by+1]={expr={kind='identifier',identifier={name=out},type=value.expr.type},
          semantic_expr=value.expr,direction=o.direction:lower()}
      else
        if n.kind=='NumericLiteral' then reject(n,'SEM-SQL-ORDER','Positional ORDER BY is unsupported') end
        plan.order_by[#plan.order_by+1]={expr=expr(n,true),direction=o.direction:lower()}
      end
    end

    local summaries,ungrouped={},false
    local function check(value)
      if value.kind=='aggregate' then summaries[value]=true
      elseif not groups[value.column_id] then ungrouped=true end
    end
    local function is_group_expression(value)
      if not value.kind then return false end
      for _,key in ipairs(group_expressions) do
        if sql_stages.equivalent(key,value) then return true end
      end
      return false
    end
    scan_sql_expression(plan.columns,check,is_group_expression)
    scan_sql_expression(plan.having,check,is_group_expression)
    for _,o in ipairs(plan.order_by) do scan_sql_expression(o.semantic_expr or o.expr,check,is_group_expression) end
    local has_aggregate=next(summaries)~=nil
    if correlation and correlation.exists and #correlation.links>0 then
      if has_aggregate or #q.group_by>0 or q.having then
        reject(q,'SEM-SQL-EXISTS','Correlated EXISTS requires a detail query without grouping or summaries')
      end
      -- The parent replaces the projection with the link fields. Staging
      -- CALCULATED aliases first could hide those source columns.
      return plan,cols
    end
    if q.into then
      local list=q.into.separator or q.into.runtime_count
      if not q.into.runtime_binding or #cols~=1 or #q.items~=1 or q.items[1].format or
         (cols[1].type.kind~='numeric' and cols[1].type.kind~='character') or
         q.into.last and not q.into.runtime_count or not list and #q.from==0 and q.where then
        reject(q.into,'SEM-SQL-INTO','SELECT INTO requires one unformatted numeric or character expression')
      end
      local scalar=(#q.from==0 or has_aggregate and not ungrouped and #q.group_by==0) and not q.having
      if not scalar and #q.order_by==0 then
        ctx.report({code='SAS-INTO-ORDER',severity='warning',span=q.into.span,
          message='SELECT INTO has no ORDER BY. Add a deterministic ORDER BY when list or first-row order matters.'})
      end
      into_singleton=scalar
    end
    local ordering
    if idiomatic and has_aggregate and not ungrouped then
      ordering=sql_stages.grouped_order(plan,cols)
    end
    if filter_alias then
      local mapped
      projection_references,sources,mapped=sql_stages.before_filter(plan,cols,projection_references,
        sources,#q.joins)
      -- Keep the grouping and remerge checks tied to the rewritten nodes.
      local rewritten={}
      for summary in pairs(summaries) do rewritten[mapped[summary] or summary]=true end
      summaries=rewritten
      for i,key in ipairs(group_expressions) do group_expressions[i]=mapped[key] or key end
    end
    local global_remerge=has_aggregate and ungrouped and #plan.group_by==0
    if has_aggregate and ungrouped then
      local needs_stage=plan.having~=nil
      for _,o in ipairs(plan.order_by) do
        if not o.semantic_expr then needs_stage=true end
      end
      for aggregate in pairs(summaries) do
        local fn=aggregate.function_id
        if not idiomatic and aggregate.distinct and (fn=='STDDEV_SAMP' or fn=='VAR_SAMP') then
          reject(aggregate,'SEM-SQL-REMERGE-DISTINCT','Remerge DISTINCT for STD and VAR is unsupported')
        end
        aggregate.partition_by=plan.group_by
      end
      plan.group_by={}
      if needs_stage and not (idiomatic and next(projection_references)) then
        local inner=plan
        plan={kind='select',columns={},distinct=inner.distinct,order_by=inner.order_by}
        plan.from={query=inner,alias='__sas_remerge'}
        inner.distinct,inner.order_by=false,{}
        for i,col in ipairs(cols) do
          inner.columns[i].alias=col.name
          plan.columns[i]={expr={kind='identifier',identifier={name=col.name},type=col.type},
            attributes=col.attributes}
        end
        local function stage_value(value)
          local alias='__sas_remerge_'..(#inner.columns+1)
          while aliases[alias] do alias=alias..'_' end
          inner.columns[#inner.columns+1]={expr=value,alias=alias}
          return {kind='identifier',identifier={name=alias},type=value.type,predicate_type=value.type.kind}
        end
        if inner.having then plan.where=stage_value(inner.having); inner.having=nil end
        for _,o in ipairs(plan.order_by) do
          if not o.semantic_expr then
            if plan.distinct then reject(q,'SEM-SQL-ORDER','DISTINCT remerge must order by selected output names') end
            o.expr=stage_value(o.expr)
          end
        end
      end
    end
    if idiomatic and has_aggregate and (not ungrouped or next(projection_references)) then
      plan=sql_stages.after_group(plan,cols,projection_references,is_group_expression) or plan
    elseif ctx.options.spark_code_style=='clean' and not has_aggregate and
        #q.group_by==0 and not q.having and not q.into then
      plan=sql_stages.clean_calculated(plan,cols,sources,projection_references)
    end
    if global_remerge then plan.global_remerge=true end
    if idiomatic and #(plan.joins or {})==#q.joins and not has_aggregate and #plan.group_by==0 then
      ordering=sql_order(plan,cols,relations,ctx)
    end
    for _,o in ipairs(plan.order_by) do o.semantic_expr=nil end
    if not has_aggregate then
      if plan.having then reject(q,'SEM-SQL-GROUP','HAVING without a summary aggregate is unsupported') end
      if #plan.order_by==0 then
        for _,group in ipairs(plan.group_by) do
          local order=group
          for i,col in ipairs(plan.columns) do
            if sql_stages.equivalent(group,col.expr) then
              order={kind='identifier',identifier={name=cols[i].name},type=cols[i].type}
              break
            end
          end
          plan.order_by[#plan.order_by+1]={expr=order,direction='asc'}
        end
      end
      plan.group_by={}
    end
    return plan,cols,has_aggregate and not ungrouped and #q.group_by==0,ordering
  end
  local plan,cols,singleton,ordering=query(target and st.query or st)
  if target and ctx.options.spark_write_order=='skip' then
    -- Keep source names through CALCULATED/remerge rewrites. Only a successful
    -- native table projection may skip this sort. SQL fallbacks retain it.
    local q=st.query
    if q.kind=='SetQuery' then q=q.unions[#q.unions].query end
    local keys={}
    for i,term in ipairs(q.order_by or {}) do
      local n=term.expression
      local id=n.kind=='ColumnReference' and n.parts[#n.parts] or n.kind=='CalculatedReference' and n.identifier
      local key=id and id.name or ('expression at SAS line '..term.span.start_line)
      keys[i]=key..' '..term.direction
    end
    if #keys>0 then plan.requested_order=table.concat(keys,', '):gsub('[%c]',' ') end
  end
  local capture=st.into and st.into.runtime_binding
  local macro
  if capture then
    macro={id=capture,name=st.into.name.key,separator=st.into.separator,count=st.into.runtime_count,
      required=st.into.runtime_required,required_name=st.into.runtime_required_name,
      singleton=into_singleton,type=cols[1].type}
    for i=0,(macro.count or 1)-1 do ctx.runtime_bindings[capture+i]=macro end
  end
  return {kind='proc',proc_kind='sql',plan=plan,span=st.span,output_target=target and path(target),
    output_properties=output_properties,
    macro_capture=capture,macro_capture_name=st.into and st.into.name.key,macro=macro,noprint=noprint},target,cols,
    target and {{name=target,columns=cols,singleton=singleton,inherited_order=ordering,
      in_place=output_properties and output_properties.work_update}} or nil
end

-- Metadata files can still use the SAS libraries they were exported from.
-- Build fresh indexes per compilation, leaving caller-owned maps untouched.
local function same_metadata(a,b)
  if a==b then return true end
  if type(a)~='table' or type(b)~='table' then return false end
  for k,v in pairs(a) do if not same_metadata(v,b[k]) then return false end end
  for k in pairs(b) do if a[k]==nil then return false end end
  return true
end

local function map_metadata(options,report,span,groups)
  local function aliases(a,b)
    if not groups or type(a)~='string' or type(b)~='string' then return false end
    local x,y=a:lower():match('^([^.]+)%.'),b:lower():match('^([^.]+)%.')
    return x~=y and groups[x] and groups[x]==groups[y]
  end
  for _,field in ipairs{'schema_provider','observation_order','transpose_domains','expected_schema'} do
    local source=options[field]
    if type(source)=='table' and not source.get_schema then
      local index,origins={},{}
      for key,value in pairs(source) do
        local name=key
        -- Observation order also accepts a single global set of facts.
        local global=field=='observation_order' and not tostring(key):find('.',1,true)
        if type(key)=='string' and not global then
          name=symbols.spark_dataset(key,options.spark_schema):lower()
        end
        local original=origins[name]
        if not original then
          index[name],origins[name]=value,key
        elseif not aliases(original,key) or not same_metadata(index[name],value) then
          local reason=aliases(original,key) and ' has conflicting metadata for aliases of ' or ' has multiple entries for '
          report({code='SEM-SCHEMA-COLLISION',severity='error',span=span,
            message=field..reason..name..' ('..original..' and '..key..'). Supply one definition per table.'})
        end
      end
      options[field]=index
    end
  end
end

function M.analyze(ast,context)
  local ctx={options=context.options,removed={},outputs={},observation_orders={},formats={},runtime_bindings={}}
  if ctx.options.spark_temporal_mode=='native' then
    ctx.calendar_inputs,ctx.calendar_fields={},{}
  end
  local model={kind='program',span=ast.span,steps={},output_schema={},lets=ast.lets,macro_stubs=ast.macro_stubs}
  local output_spans={}
  local facts={{kind='program',span=ast.span}}
  local diagnostics={}
  ctx.report=function(d) diagnostics[#diagnostics+1]=d end
  if ctx.options.spark_schema then
    map_metadata(ctx.options,ctx.report,ast.span,ast.source_map and ast.source_map.library_groups)
  end
  -- Failed producers shadow stale CSV entries, including permanent outputs.
  -- Propagate the first failing line through subsequent dependent steps.
  if ctx.options.spark_fidelity=='idiomatic' then ctx.failed={} end
  local function mark_failed(node,line)
    local function mark(ref)
      local ok,name=pcall(dataset,ref,ctx,true)
      if ok then ctx.failed[symbols.dataset_key(name)]=line end
    end
    if node.kind=='DataStep' then
      for _,ref in ipairs(node.outputs) do mark(ref) end
    elseif node.kind=='CreateTableAs' then mark(node.name)
    elseif node.kind=='ProcStep' then
      local source,target
      for _,opt in ipairs(node.options or {}) do
        if opt.dataset and opt.name then
          local key=opt.name.key
          if key=='DATA' then source=opt.dataset end
          if key=='OUT' or key=='DUPOUT' then mark(opt.dataset) end
          if key=='OUT' then target=opt.dataset end
        end
      end
      if node.analytical then
        -- These destinations are parsed by the procedure-specific grammar.
        -- Even on a failed fit specification, shadow any stale catalog entry.
        require('sas2pyspark.semantic.analytics').destinations(node,mark)
      end
      if node.procedure=='SORT' and source and not target then mark(source) end
    end
  end
  local function add(node,build)
    ctx.labels,ctx.step_formats,ctx.date_inputs=nil,nil,nil
    ctx.external_inputs=(ctx.options.spark_native_inputs or ctx.options.spark_temporal_mode=='native') and {} or nil
    ctx.step=node
    ctx.drop_warnings={}
    ctx.mpmath_warnings=nil
    ctx.blocked_by=nil
    local before=#diagnostics
    local ok,step,target,cols,outputs=pcall(build,node,ctx)
    ctx.queue_call=nil
    -- Prefer the cheap, specialized windows. Retry a dependent recurrence
    -- with its assignments represented as an ordered PDV transition.
    if not ok and build==spark_data_step and type(step)=='table' and step.code=='SEM-RETAIN-UPDATE' then
      for i=#diagnostics,before+1,-1 do diagnostics[i]=nil end
      ctx.external_inputs=(ctx.options.spark_native_inputs or ctx.options.spark_temporal_mode=='native') and {} or nil
      ctx.drop_warnings,ctx.mpmath_warnings,ctx.blocked_by={},nil,nil
      ok,step,target,cols,outputs=pcall(build,node,ctx,true)
      ctx.queue_call=nil
    end
    if not ok then
      if type(step)~='table' or not step.source_error then error(step,0) end
      step.source_error=nil
      if ctx.failed then
        if ctx.blocked_by then step.severity='info' end
        mark_failed(node,ctx.blocked_by or node.span.start_line or '?')
      end
      diagnostics[#diagnostics+1]=step
      return
    end
    if not step then return end
    step.external_inputs=ctx.external_inputs
    if #ctx.drop_warnings>0 then
      step.warnings=step.warnings or {}
      step.warnings['SEM-PROJECTION']=table.concat(ctx.drop_warnings,'. ')
    end
    if ctx.mpmath_warnings then
      local messages={}
      for _,message in pairs(ctx.mpmath_warnings) do messages[#messages+1]=message end
      step.warnings=step.warnings or {}
      step.warnings['SEM-STANDALONE-MPMATH']=messages
    end
    local function remove(key)
      ctx.outputs[key],ctx.observation_orders[key],ctx.removed[key]=nil,nil,true
      model.output_schema[key],output_spans[key]=nil,nil
    end
    if step.remove then remove(symbols.dataset_key(step.remove)) end
    if step.clear_work then
      ctx.work_cleared=true
      for key in pairs(ctx.outputs) do if key:match('^work%.') then remove(key) end end
    end
    outputs=outputs or (target and {{name=target,columns=cols}} or {})
    step.output_schemas={}
    for _,output in ipairs(outputs) do
      if ctx.outputs[symbols.dataset_key(output.name)] and not step.updates_output and not output.in_place then
        diagnostics[#diagnostics+1]={code='SEM-OVERWRITE',severity='error',span=node.span,
          message='Replacing an earlier output requires a replacement strategy for '..output.name}
        return
      end
    end
    for _,output in ipairs(outputs) do
      local key=symbols.dataset_key(output.name)
      local recorded=not output.logical_sort and (not step.updates_output or model.output_schema[key]~=nil)
      local columns={}
      local resolved={}
      for position,col in ipairs(output.columns) do
        local stored={}
        for k,v in pairs(col) do stored[k]=v end
        stored.type=calendar_type(col.type,col.attributes,ctx)
        stored.source_name=output.logical_sort and col.source_name or col.name
        resolved[position]=stored
        local attributes=col.attributes or {}
        columns[position]={name=col.name, type=col.type.kind, varnum=position,
          length=attributes.length or col.type.length or (col.type.kind=='numeric' and 8 or nil),
          label=attributes.label, format=attributes.format, informat=attributes.informat, semantic_kind=stored.type.semantic_kind}
        local field=ctx.calendar_fields and ctx.calendar_fields[stored.type]
        if field and not stored.type.semantic_kind then
          field.projections=field.projections or {}
          field.projections[#field.projections+1]=columns[position]
        end
      end
      if recorded then
        step.output_schemas[#step.output_schemas+1]={name=output.name,columns=columns}
        model.output_schema[key],output_spans[key]=columns,node.span
      end
      output.columns=resolved
      output.order_invalidated=step.updates_output
      if ctx.options.spark_lazy_work and not key:match('^work%.') then
        local previous=ctx.outputs[key]
        if output.logical_sort then
          output.lazy_producer=previous and previous.lazy_producer
        elseif step.output_targets and #step.output_targets==1 then
          local producer=step.output_targets[1]
          if producer.properties and producer.properties.permanent_update then
            -- Bind intermediate schemas as DataFrames. Publishing them to
            -- Delta would conflict with the final schema on the next run.
            local prior=previous.lazy_producer
            prior.properties=prior.properties or {}
            prior.properties.defer_write=true
          end
          output.lazy_producer=producer
        end
      end
      ctx.removed[key]=nil
      ctx.outputs[key]=output
      if ctx.failed then ctx.failed[key]=nil end
      ctx.observation_orders[key]=nil
    end
    model.steps[#model.steps+1]=step
    facts[#facts+1]={kind=step.proc_kind and 'proc_'..step.proc_kind or 'data_step',span=node.span,
      requires_staging=step.statements and #step.statements>0}
  end
  local mutations=require('sas2pyspark.semantic.mutations')
  local function mutate(node)
    return mutations.build(node,ctx,{reject=reject,columns=columns_for,dataset=dataset,
      spelling=spelling,query=spark_sql_statement})
  end
  for _,step in ipairs(ast.units or ast.steps) do
    if step.kind=='DataStep' then add(step,spark(ctx) and spark_data_step or data_step)
    elseif step.kind=='ProcSql' then
      for _,st in ipairs(step.statements) do
        if st.tables then
          for _,ref in ipairs(st.tables) do add({name=ref,action='drop',span=st.span},mutate) end
        elseif st.kind=='SqlMutation' then add(st,mutate)
        else
          add(st,function(node,context)
            if spark(context) then return spark_sql_statement(node,context,step.noprint) end
            local into=node.into or node.query and node.query.into
            if into then reject(into,'SEM-SQL-INTO','SELECT INTO a macro variable requires --target pyspark') end
            return sql_statement(node,context)
          end)
        end
      end
    elseif step.kind=='ProcStep' and step.analytical and ctx.options.dialect=='pyspark' then
      add(step,function(node,context)
        return require('sas2pyspark.semantic.analytics').build(node,context,{
          reject=reject,columns=columns_for,dataset=dataset,order=order_metadata,
          options=dataset_options,project=projection})
      end)
    elseif step.kind=='ProcStep' and step.management then
      local operations,issue=mutations.management(step)
      if issue then diagnostics[#diagnostics+1]=issue
      else for _,op in ipairs(operations) do add(op,mutate) end end
    elseif step.kind=='ProcStep' and spark(ctx) and (step.procedure=='CONTENTS' or step.procedure=='COMPARE') then
      add(step,function(node,context)
        return require('sas2pyspark.semantic.inspection').build(node,context,{
          reject=reject,columns=columns_for,dataset=dataset,order=order_metadata,
          options=dataset_options,project=projection})
      end)
    elseif step.kind=='ProcStep' and step.procedure=='SORT' then add(step,sort_statement)
    elseif step.kind=='ProcStep' and step.procedure=='FREQ' and spark(ctx) then
      for _,request in ipairs(procedures.frequency_steps(step)) do add(request,spark_procedure) end
    elseif step.kind=='ProcStep' and step.procedure=='FORMAT' and spark(ctx) then
      add(step,function(node,context) spark_formats.compile(node,context,reject) end)
    elseif step.kind=='ProcStep' and spark(ctx) and
        ({RANK=true,MEANS=true,SUMMARY=true,FREQ=true,TRANSPOSE=true,APPEND=true,
          EXPORT=ctx.options.dialect=='pyspark'})[step.procedure] then
      add(step,spark_procedure)
    else
      diagnostics[#diagnostics+1]={code='SEM-STEP-UNSUPPORTED',severity='error',span=step.span,
        message='No validated lowering for '..tostring(step.procedure or step.kind or step.tag)}
    end
  end
  local validation,issues=validate({nodes=facts,span=ast.span},ctx.options)
  for _,d in ipairs(diagnostics) do
    if d.severity=='error' or d.severity=='fatal' then validation.ok=false; validation.support_level=3 end
  end
  for _,d in ipairs(issues) do diagnostics[#diagnostics+1]=d end
  if validation.ok and ctx.options.expected_schema then
    local ok, schema_issues=verify_schema(model.output_schema,ctx.options.expected_schema,output_spans)
    validation.ok=ok
    for _,d in ipairs(schema_issues) do diagnostics[#diagnostics+1]=d end
  end
  model.validation=validation
  return model,diagnostics
end
return M
