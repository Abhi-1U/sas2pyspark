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

--- Resolve Spark procedure plans and output descriptors from the SAS parser AST.
local symbols=require('sas2pyspark.semantic.symbols')
local M={}
local numeric={kind='numeric'}

local function options(list,allowed,reject)
  local values={}
  for _,option in ipairs(list or {}) do
    local key=option.name.key
    if option.kind~='ProcOption' or not allowed[key] or values[key] then
      reject(option,'SEM-PROC-OPTION','Unsupported or repeated option '..key)
    end
    values[key]=option
  end
  return values
end

local function statements(ast,allowed,reject)
  local result={}
  for _,statement in ipairs(ast.statements) do
    local key=statement.name and statement.name.key
    if not key or statement.kind~='ProcStatement' or not allowed[key] or result[key] then
      reject(statement,'SEM-PROC-STATEMENT','Unsupported or repeated '..tostring(key)..' statement')
    end
    result[key]=statement
  end
  return result
end

local function column(scope,id,node,reject)
  local resolved=symbols.identifier(id.raw)
  local col=scope[resolved.key]
  if not col then reject(node,'SEM-PROC-COLUMN','Unknown input column '..id.raw) end
  return col
end

local function column_list(st,scope,reject,key_field)
  local result,seen={},{}
  if not st then return result end
  if not key_field and not st.explicit_names then
    reject(st,'SEM-PROC-COLUMN','Use explicit column names in the variable list')
  end
  for _,item in ipairs(st.items) do
    local id=item[key_field or 'identifier']
    if not id then reject(st,'SEM-PROC-COLUMN','Unsupported variable list item') end
    local col=column(scope,id,st,reject)
    if seen[col.name:lower()] then reject(st,'SEM-PROC-COLUMN','Repeated variable '..col.name) end
    seen[col.name:lower()]=true
    result[#result+1]=col
  end
  if #result==0 then reject(st,'SEM-PROC-COLUMN','Expected a variable list') end
  return result
end

local function plain_groups(keys,st,reject)
  for _,key in ipairs(keys) do
    if key.attributes and key.attributes.format then
      reject(st,'SEM-PROC-FORMATTED','Formatted class, frequency, or ID grouping requires explicit formatted-value semantics')
    end
  end
end

local statistics={N='COUNT',NMISS='NMISS',SUM='SUM',MEAN='AVG',MIN='MIN',MAX='MAX',
  STD='STDDEV_SAMP',VAR='VAR_SAMP',MEDIAN='MEDIAN'}

local function means(ast,source,scope,header,ctx,api)
  local reject=api.reject
  local body=statements(ast,{CLASS=true,VAR=true,BY=true,OUTPUT=true},reject)
  if not body.OUTPUT or not body.VAR then reject(ast,'SEM-MEANS','Expected VAR and OUTPUT OUT= with explicit statistics') end
  local analysis=column_list(body.VAR,scope,reject)
  for _,col in ipairs(analysis) do
    if col.type.kind~='numeric' then reject(body.VAR,'SEM-MEANS','VAR requires numeric analysis variables') end
  end
  local class=column_list(body.CLASS,scope,reject)
  local by=api.by(source,body.BY,scope,ctx)
  plain_groups(class,body.CLASS,reject)
  local limit=31
  if #class>limit then reject(body.CLASS,'SEM-MEANS','At most '..limit..' CLASS columns are supported for this grouping') end
  local output=options(body.OUTPUT.options,setmetatable({OUT=true,AUTONAME=true},{__index=statistics}),reject)
  local target=api.target(output.OUT,ast,ctx)
  local columns={}
  for _,group in ipairs{by,class} do for _,col in ipairs(group) do columns[#columns+1]=col end end
  columns[#columns+1]={name='_TYPE_',type=numeric}
  columns[#columns+1]={name='_FREQ_',type=numeric}
  local stats={}
  for _,option in ipairs(body.OUTPUT.options) do
    local key=option.name.key
    if statistics[key] then
      local aliases=option.value_tokens
      if #aliases~=#analysis or not option.explicit_names then
        reject(option,'SEM-MEANS','Supply one '..key..' output name per VAR column')
      end
      for i,col in ipairs(analysis) do
        local name=api.spelling(aliases[i].identifier,ctx.options)
        columns[#columns+1]={name=name,type=numeric,attributes={
          format=key~='N' and key~='NMISS' and col.attributes and col.attributes.format or nil}}
        stats[#stats+1]={column=col,stat=statistics[key],name=name}
      end
    end
  end
  if output.AUTONAME then reject(body.OUTPUT,'SEM-MEANS','Use explicit statistic aliases in place of AUTONAME') end
  local defaults=#stats==0
  if defaults then
    columns[#columns+1]={name='_STAT_',type={kind='character',length=8}}
    for _,col in ipairs(analysis) do columns[#columns+1]=col end
  end
  -- PROC MEANS reports may request other statistics than its OUTPUT dataset.
  return {kind='means',source=source,target=target,by=by,class=class,
    include_missing=header.MISSING~=nil,nway=header.NWAY~=nil,stats=stats,
    default_variables=defaults and analysis or nil},columns
end

local function freq(ast,source,scope,header,ctx,api)
  local reject=api.reject
  local body=statements(ast,{TABLES=true,TABLE=true},reject)
  local statement=body.TABLES or body.TABLE
  if not statement or body.TABLES and body.TABLE or #statement.requests~=1 then
    reject(ast,'SEM-FREQ','Expected one TABLES request with one or two dimensions')
  end
  local request=statement.requests[1]
  local dims={}
  if #request.variables<1 or #request.variables>2 or request.cross_tab~=(#request.variables==2) or
      not request.explicit_names then reject(statement,'SEM-FREQ','Unsupported TABLES request') end
  for _,id in ipairs(request.variables) do dims[#dims+1]=column(scope,id,statement,reject) end
  plain_groups(dims,statement,reject)
  local opts=options(statement.options,{OUT=true,MISSING=true,OUTPCT=true,NOPERCENT=true,NOCUM=true,NOROW=true,NOCOL=true},reject)
  if header.ORDER and header.ORDER.value:upper()~='INTERNAL' then
    reject(header.ORDER,'SEM-FREQ','Only ORDER=INTERNAL is supported')
  end
  local target=api.target(opts.OUT,ast,ctx)
  local columns={table.unpack(dims)}
  for _,name in ipairs({'COUNT','PERCENT'}) do columns[#columns+1]={name=name,type=numeric} end
  if opts.OUTPCT then
    if #dims~=2 then reject(opts.OUTPCT,'SEM-FREQ','OUTPCT requires a two-way table') end
    for _,name in ipairs({'PCT_TABL','PCT_ROW','PCT_COL'}) do columns[#columns+1]={name=name,type=numeric} end
  end
  return {kind='freq',source=source,target=target,dims=dims,
    include_missing=header.MISSING~=nil or opts.MISSING~=nil,outpct=opts.OUTPCT~=nil},columns
end

local function append(ast,source,scope,header,ctx,api,data)
  local reject=api.reject
  if #ast.statements~=0 then reject(ast,'SEM-APPEND','PROC APPEND accepts BASE= and DATA=') end
  local target=api.target(header.BASE,ast,ctx)
  if symbols.dataset_key(target)==symbols.dataset_key(source) then reject(ast,'SEM-APPEND','BASE= and DATA= must differ') end
  local extend=ctx.options.dialect=='pyspark' and ctx.options.spark_profile~='minio-hive'
  local columns=api.columns(target,ast,ctx,extend)
  local create=not columns
  local key=symbols.dataset_key(target)
  local external=ctx.options.spark_lazy_work and key:match('^work%.') and
    not ctx.outputs[key] and not ctx.removed[key] and not ctx.work_cleared
  columns=columns or data
  local force=header.FORCE
  if force and not extend then reject(ast,'SEM-APPEND','FORCE requires generic or Delta PySpark') end
  local warnings={}
  local fields,base={},{}
  for i,col in ipairs(columns) do
    local key=col.name:lower()
    local input=scope[key]
    local function width(c) return c.attributes and c.attributes.length or c.type.length or 8 end
    if input and (col.type.kind~=input.type.kind or
        col.type.kind=='character' and width(col)~=width(input)) then
      if not force then reject(ast,'SEM-APPEND-SCHEMA','Append requires matching type and character length for '..col.name) end
      if col.type.kind~=input.type.kind then
        warnings[#warnings+1]=col.name..' set to missing due to type mismatch'
        input=nil
      elseif width(input)>width(col) then warnings[#warnings+1]=col.name..' truncated to BASE width' end
    end
    fields[i]={input=input,target=col,resize=input and col.type.kind=="character" and width(col)~=width(input)}
    base[key]=true
  end
  for key in pairs(scope) do
    if not base[key] then
      if not force then reject(ast,'SEM-APPEND-SCHEMA','DATA= column is absent from BASE= '..key) end
      warnings[#warnings+1]=key..' dropped'
    end
  end
  table.sort(warnings)
  local notes={}
  if #warnings>0 then
    notes['SAS-APPEND-FORCE']=table.concat(warnings,', ')
    ctx.report({code='SAS-APPEND-FORCE',severity='warning',span=ast.span,message=notes['SAS-APPEND-FORCE']})
  end
  return {kind='append',source=source,target=target,fields=fields,create=create,external=external,force=force~=nil,warnings=notes},columns
end

local function transpose(ast,source,scope,header,ctx,api)
  local reject=api.reject
  local body=statements(ast,{BY=true,ID=true,VAR=true},reject)
  local ids=column_list(body.ID,scope,reject)
  local vars=column_list(body.VAR,scope,reject)
  if #ids~=1 or #vars==0 then reject(ast,'SEM-TRANSPOSE','Expected exactly one ID and an explicit VAR list') end
  local id=ids[1]
  plain_groups(ids,body.ID,reject)
  local by=api.by(source,body.BY,scope,ctx)
  local metadata=ctx.options.transpose_domains or {}
  local by_dataset=metadata[symbols.dataset_key(source)] or metadata[source:lower()]
  local domain=type(by_dataset)=='table' and by_dataset[id.name:lower()]
  if type(domain)~='table' or #domain==0 then
    reject(body.ID,'SEM-TRANSPOSE-DOMAIN','Supply an ordered ID domain and output names for '..source..'.'..id.name)
  end
  local target=api.target(header.OUT,ast,ctx)
  local name=header.NAME and api.spelling({raw=header.NAME.value},ctx.options) or '_NAME_'
  local columns={table.unpack(by)}
  columns[#columns+1]={name=name,type={kind='character',length=32}}
  local typ=vars[1].type
  local var_names,by_names,source_parts={},{},{}
  for part in source:gmatch('[^.]+') do source_parts[#source_parts+1]=part end
  for i,col in ipairs(by) do by_names[i]={name=col.source_name or col.name,output_name=col.name,type=col.type} end
  for i,col in ipairs(vars) do
    if col.type.kind~=typ.kind or col.type.kind=='character' and col.type.length~=typ.length then
      reject(body.VAR,'SEM-TRANSPOSE','VAR columns must have the same SAS type and character length')
    end
    var_names[i]={name=col.source_name or col.name,output_name=col.name}
  end
  local entries,values={},{}
  for index in pairs(domain) do
    if type(index)~='number' or index<1 or index>#domain or index%1~=0 then
      reject(body.ID,'SEM-TRANSPOSE-DOMAIN','Transpose ID domain must be an ordered list')
    end
  end
  for i,item in ipairs(domain) do
    local value=type(item)=='table' and item.value
    local valid=id.type.kind=='numeric' and type(value)=='number' and value==value and math.abs(value)<math.huge or
      id.type.kind=='character' and type(value)=='string' and value:find('%S') and not value:find('%z')
    if not valid or type(item.column_name)~='string' or item.column_name=='' or item.column_name:find('%z') then
      reject(body.ID,'SEM-TRANSPOSE-DOMAIN','Invalid transpose ID or output column name')
    end
    if type(value)=='string' then value=value:gsub(' +$','') end
    if values[value] then reject(body.ID,'SEM-TRANSPOSE-DOMAIN','Duplicate transpose ID value') end
    values[value]=true
    entries[i]={value=value,column_name=item.column_name}
    columns[#columns+1]={name=item.column_name,type=typ}
  end
  if #entries~=#domain then reject(body.ID,'SEM-TRANSPOSE-DOMAIN','Transpose ID list is sparse') end
  local seq=header.LET and api.sequence(source,scope,ast,ctx)
  return {kind='transpose',source=source,target=target,spec={kind='proc_transpose',
    source={parts=source_parts},by=by_names,id={name=id.source_name or id.name,type=id.type},
    vars=var_names,id_domain=entries,id_domain_complete=true,output={name_column=name},
    duplicate_resolution=seq and 'last' or 'unique',let_validated=seq~=nil,
    order=seq and {parts=seq,unique=true},
    check_unique=not seq,check_domain=true,
    missing_id_policy='excluded',missing_id_excluded_proven=true,
    id_equality='sql_exact',var_types_compatible=true,output_name_column_validated=true,
    result_type=typ,span=ast.span}},columns
end

local function rank(ast,source,scope,header,ctx,api,input)
  local reject=api.reject
  local body=statements(ast,{BY=true,VAR=true,RANKS=true},reject)
  local target=api.target(header.OUT,ast,ctx)
  local mode,groups
  for _,key in ipairs{'GROUPS','PERCENT','FRACTION','NPLUS1'} do
    if header[key] then
      if mode then reject(header[key],'SEM-RANK','Choose only one PROC RANK method') end
      mode=key
    end
  end
  if header.GROUPS then
    local raw=header.GROUPS.value
    groups=raw:match('^%d+$') and tonumber(raw)
    if not groups or groups<1 or groups>2147483647 then
      reject(header.GROUPS,'SEM-RANK','GROUPS= requires a positive 32-bit integer')
    end
  end
  local ties=header.TIES and header.TIES.value:upper() or (mode and not groups and 'HIGH' or 'MEAN')
  if not ({LOW=true,HIGH=true,MEAN=true,DENSE=true})[ties] then
    reject(header.TIES,'SEM-RANK','TIES= must be LOW, HIGH, MEAN or DENSE')
  end

  -- Partition windows by value, independent of physical input order.
  local by,keys={},{}
  if body.BY then
    if body.BY.notsorted or #body.BY.variables==0 then
      reject(body.BY,'SEM-RANK','Expected ordinary BY variables')
    end
    for _,item in ipairs(body.BY.variables) do
      local col=column(scope,item.name,body.BY,reject)
      if keys[col.name] then reject(body.BY,'SEM-RANK','Repeated BY variable '..col.name) end
      keys[col.name]=true
      by[#by+1]=col
    end
  end
  local vars=column_list(body.VAR,scope,reject)
  if body.RANKS and (not body.VAR or not body.RANKS.explicit_names or #body.RANKS.items~=#vars) then
    reject(body.RANKS,'SEM-RANK','Supply VAR and one explicit RANKS name per variable')
  end
  if not body.VAR then
    for _,col in ipairs(input) do
      if col.type.kind=='numeric' and not keys[col.name] then vars[#vars+1]=col end
    end
  end
  if #vars==0 then reject(ast,'SEM-RANK','No numeric analysis variables') end
  local columns,positions,fields={},{},{}
  for i,col in ipairs(input) do
    columns[i]=col
    positions[col.name]=i
  end
  for i,col in ipairs(vars) do
    if col.type.kind~='numeric' or keys[col.name] then
      reject(body.VAR,'SEM-RANK','VAR requires numeric variables outside the BY list')
    end
    local name=body.RANKS and api.spelling(body.RANKS.items[i].identifier,ctx.options) or col.name
    local position=body.RANKS and #columns+1 or positions[col.name]
    columns[position]={name=name,type=numeric}
    fields[i]={column=col,name=name,position=position}
  end
  return {kind='rank',source=source,target=target,input=input,by=by,fields=fields,
    method=mode,groups=groups,ties=ties,descending=header.DESCENDING~=nil},columns
end

-- EXPORT is a file sink, never a catalog table or a query result.
local function export_file(ast,ctx,api)
  local reject=api.reject
  local h=options(ast.options,{DATA=true,OUTFILE=true,DBMS=true,REPLACE=true,LABEL=true},reject)
  local dbms=h.DBMS and h.DBMS.value:lower()
  if dbms~='csv' and dbms~='xlsx' then reject(ast,'SEM-EXPORT','Use DBMS=CSV or DBMS=XLSX') end
  local body=statements(ast,{PUTNAMES=true,SHEET=dbms=='xlsx',DELIMITER=dbms=='csv'},reject)
  local function quoted(option,name)
    local raw=option and option.value
    local literal=raw and require('sas2pyspark.lexer.literals').scan(raw,1)
    if not literal or literal.kind~='string' or literal.raw~=raw or literal.value=='' or
        literal.value:find('%z') then
      reject(option or ast,'SEM-EXPORT','Expected a nonempty quoted '..name)
    end
    return literal.value
  end
  local path=quoted(h.OUTFILE,'OUTFILE')
  local sheet=body.SHEET and quoted(body.SHEET,'SHEET')
  if sheet and (not utf8.len(sheet) or utf8.len(sheet)>31 or sheet:find('[:/\\%?%*%[%]%c]') or
      sheet:sub(1,1)=="'" or sheet:sub(-1)=="'") then
    reject(body.SHEET,'SEM-EXPORT','Invalid Excel worksheet name')
  end
  local delimiter=body.DELIMITER and quoted(body.DELIMITER,'DELIMITER')
  if delimiter and (utf8.len(delimiter)~=1 or delimiter:find('[\r\n"]')) then
    reject(body.DELIMITER,'SEM-EXPORT','Expected a single CSV delimiter other than a quote or newline')
  end
  local names=body.PUTNAMES and body.PUTNAMES.value:upper() or 'YES'
  if names~='YES' and names~='NO' then reject(body.PUTNAMES,'SEM-EXPORT','Expected PUTNAMES=YES or NO') end
  if not h.DATA or not h.DATA.dataset then reject(ast,'SEM-EXPORT','Expected an explicit DATA= dataset') end
  if ctx.options.standalone and dbms=='xlsx' then
    -- Retain the step for diagnostics, without binding or reading its input.
    local code='SEM-STANDALONE-OPENPYXL'
    local message=('Skipped PROC EXPORT DBMS=XLSX at SAS line %s because it requires openpyxl.'):format(ast.span.start_line or '?')
    ctx.report({code=code,severity='warning',span=ast.span,message=message})
    return {kind='proc',proc_kind='procedure',span=ast.span,warnings={[code]={message}},
      plan={kind='export',procedure_name='EXPORT',dbms=dbms,skipped=true}}
  end
  local plan,warnings=api.export_input(h.DATA.dataset)
  plan.kind,plan.procedure_name,plan.dbms,plan.path='export','EXPORT',dbms,path
  plan.sheet,plan.delimiter,plan.header=sheet,delimiter,names=='YES'
  plan.replace,plan.labels=h.REPLACE~=nil,h.LABEL~=nil
  return {kind='proc',proc_kind='procedure',span=ast.span,plan=plan,warnings=warnings}
end

function M.build(ast,ctx,api)
  local kind=ast.procedure
  if kind=='EXPORT' then return export_file(ast,ctx,api) end
  local allowed={
    MEANS=setmetatable({DATA=true,NOPRINT=true,NWAY=true,MISSING=true},{__index=statistics}),
    SUMMARY=setmetatable({DATA=true,NOPRINT=true,NWAY=true,MISSING=true},{__index=statistics}),
    FREQ={DATA=true,NOPRINT=true,ORDER=true,MISSING=true},
    RANK={DATA=true,OUT=true,GROUPS=true,TIES=true,DESCENDING=true,PERCENT=true,FRACTION=true,NPLUS1=true},
    TRANSPOSE={DATA=true,OUT=true,NAME=true,LET=true},
    APPEND={DATA=true,BASE=true,FORCE=true},
  }
  local opts=options(ast.options,allowed[kind],api.reject)
  local source=api.target(opts.DATA,ast,ctx)
  local input=api.columns(source,ast,ctx)
  local scope={}
  for _,col in ipairs(input) do scope[col.name:lower()]=col end
  local method=({RANK=rank,MEANS=means,SUMMARY=means,FREQ=freq,APPEND=append,TRANSPOSE=transpose})[kind]
  local plan,columns=method(ast,source,scope,opts,ctx,api,input)
  plan.procedure_name=kind
  if kind~='APPEND' and symbols.dataset_key(plan.target)==symbols.dataset_key(source) then
    api.reject(ast,'SEM-OVERWRITE','Procedure output cannot overwrite its input')
  end
  local seen={}
  for _,col in ipairs(columns) do
    if col.name=='' or col.name:find('%z') or seen[col.name:lower()] then
      api.reject(ast,'SEM-PROC-COLUMN','Invalid or duplicate output column '..col.name)
    end
    seen[col.name:lower()]=true
  end
  return {kind='proc',proc_kind='procedure',span=ast.span,plan=plan,output_target=plan.target,
    warnings=plan.warnings,updates_output=kind=='APPEND' and not plan.create},plan.target,columns
end

return M
