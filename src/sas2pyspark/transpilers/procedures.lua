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

--- Spark SQL and PySpark DataFrame emission for the tabular procedure plans.
local transpose=require('sas2pyspark.transpilers.proc_transpose')
local is_text=require('sas2pyspark.dialects.spark_output').is_text
local M={}

local function table_name(d,name)
  local parts={}
  for part in name:gmatch('[^.]+') do parts[#parts+1]=d.quote_identifier(part) end
  return table.concat(parts,'.')
end

local function physical(d,col) return d.quote_identifier(col.source_name or col.name) end
local function blank(d,col)
  return d.render_literal(string.rep(' ',col.type.length),col.type)
end
local function normalized(d,col)
  return d.render_partition_key(physical(d,col),col.type)
end
local function output_group(d,value,col)
  if is_text(col.type) then
    value="RPAD(COALESCE("..value..", ''), "..col.type.length..", ' ')"
  end
  return value..' AS '..d.quote_identifier(col.name)
end
local function present(d,key)
  local sql=normalized(d,key)
  return is_text(key.type) and sql.." <> ''" or sql..' IS NOT NULL'
end

local function means(d,plan)
  local groups,classes,selects,where={},{},{},{}
  local names={}
  for _,key in ipairs(plan.by) do
    local sql=normalized(d,key)
    groups[#groups+1]=sql
    selects[#selects+1]=output_group(d,sql,key)
    names[#names+1]=d.quote_identifier(key.name)
  end
  for i,key in ipairs(plan.class) do
    local sql=normalized(d,key)
    classes[i]=sql
    selects[#selects+1]=output_group(d,sql,key)
    names[#names+1]=d.quote_identifier(key.name)
    if not plan.include_missing then where[#where+1]=present(d,key) end
  end
  local mask=tostring((1 << #classes)-1)
  local type_value=mask
  if #classes>0 and not plan.nway then
    type_value=mask..' - GROUPING_ID('..table.concat(classes,', ')..')'
    groups[#groups+1]='CUBE ('..table.concat(classes,', ')..')'
  else
    for _,key in ipairs(classes) do groups[#groups+1]=key end
  end
  selects[#selects+1]=type_value..' AS '..d.quote_identifier('_TYPE_')
  selects[#selects+1]='COUNT(*) AS '..d.quote_identifier('_FREQ_')
  names[#names+1]=d.quote_identifier('_TYPE_')
  names[#names+1]=d.quote_identifier('_FREQ_')
  local function aggregate(stat)
    local fn,arg=stat.stat,physical(d,stat.column)
    if fn=='NMISS' then fn,arg='COUNT','CASE WHEN '..arg..' IS NULL THEN 1 END' end
    local expr=fn..'('..arg..')'
    if fn=='SUM' then expr='COALESCE('..expr..', 0D)' end
    if d.finite_summary then expr=d.finite_summary(fn,expr) end
    selects[#selects+1]=expr..' AS '..d.quote_identifier(stat.name)
  end
  for _,stat in ipairs(plan.stats) do aggregate(stat) end
  local rows={}
  if plan.default_variables then
    local occupied={}
    for _,name in ipairs(names) do occupied[name:lower()]=true end
    for i,stat in ipairs{{'N','COUNT'},{'MIN','MIN'},{'MAX','MAX'},{'MEAN','AVG'},{'STD','STDDEV_SAMP'}} do
      local fields={table.unpack(names)}
      fields[#fields+1]=d.render_literal(stat[1],{kind='character'})..' AS '..d.quote_identifier('_STAT_')
      for j,col in ipairs(plan.default_variables) do
        local alias='__sas_stat_'..i..'_'..j
        while occupied[d.quote_identifier(alias):lower()] do alias=alias..'_' end
        aggregate{stat=stat[2],column=col,name=alias}
        fields[#fields+1]=d.quote_identifier(alias)..' AS '..d.quote_identifier(col.name)
      end
      rows[i]='SELECT '..table.concat(fields,', ')..' FROM sas_statistics'
    end
  end
  local query='SELECT '..table.concat(selects,', ')..'\nFROM '..table_name(d,plan.source)
  if #where>0 then query=query..'\nWHERE '..table.concat(where,' AND ') end
  if #groups>0 then query=query..'\nGROUP BY '..table.concat(groups,', ') end
  if #rows>0 then query='WITH sas_statistics AS (\n'..query..'\n)\n'..table.concat(rows,'\nUNION ALL\n') end
  return query
end

local function freq(d,plan)
  local groups,selects,conditions,fields,sort={},{},{},{},{}
  local q=d.quote_identifier
  local count='f'
  if not plan.include_missing then
    for i,key in ipairs(plan.dims) do conditions[i]=present(d,key) end
    count='(CASE WHEN '..q('k1')..' IS NOT NULL THEN f END)'
  end
  local complete=table.concat(conditions,' AND ')
  for i,key in ipairs(plan.dims) do
    local sql=normalized(d,key)
    if not plan.include_missing then sql='CASE WHEN '..complete..' THEN '..sql..' END' end
    groups[i]=sql
    local alias=q('k'..i)
    selects[i]=sql..' AS '..alias
    fields[i]=output_group(d,alias,key)
    sort[i]=alias..' ASC NULLS FIRST'
  end
  selects[#selects+1]='COUNT(*) AS f'
  fields[#fields+1]='f AS '..q('COUNT')
  local function percent(partition)
    return 'TRY_DIVIDE('..count..' * 100D, SUM('..count..') OVER ('..(partition or '')..'))'
  end
  fields[#fields+1]=percent()..' AS '..q('PERCENT')
  if plan.outpct then
    fields[#fields+1]=percent()..' AS '..q('PCT_TABL')
    fields[#fields+1]=percent('PARTITION BY '..q('k1'))..' AS '..q('PCT_ROW')
    fields[#fields+1]=percent('PARTITION BY '..q('k2'))..' AS '..q('PCT_COL')
  end
  local query='SELECT '..table.concat(fields,', ')..'\nFROM (SELECT '..table.concat(selects,', ')..
    '\nFROM '..table_name(d,plan.source)
  return query..'\nGROUP BY '..table.concat(groups,', ')..') AS counts\nORDER BY '..table.concat(sort,', ')
end

local function rank(d,plan)
  local keys,outputs,inner,used={},{},{},{}
  for i,col in ipairs(plan.input) do
    local name=physical(d,col)
    outputs[i]=name..' AS '..d.quote_identifier(col.name)
    inner[i]=name
    used[(col.source_name or col.name):lower()]=true
  end
  for i,col in ipairs(plan.by) do keys[i]=normalized(d,col) end
  local partition=#keys>0 and 'PARTITION BY '..table.concat(keys,', ') or ''
  local source=table_name(d,plan.source)
  local dense_count=plan.ties=='DENSE' and plan.method
  for i,field in ipairs(plan.fields) do
    local value='NANVL(CAST('..physical(d,field.column)..' AS DOUBLE), CAST(NULL AS DOUBLE))'
    local order=(partition=='' and '' or partition..' ')..'ORDER BY '..value..
      (plan.descending and ' DESC' or ' ASC')..' NULLS LAST'
    -- RANGE includes all peers. The cumulative count is the last rank
    -- of each tie, and RANK gives its first rank using the same sort.
    local low='RANK() OVER ('..order..')'
    local high='COUNT('..value..') OVER ('..order..' RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)'
    local position=({LOW=low,HIGH=high,MEAN='(('..low..' + '..high..') / 2D)',
      DENSE='DENSE_RANK() OVER ('..order..')'})[plan.ties]
    local n='COUNT('..value..') OVER ('..order..' ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)'
    if dense_count then
      -- Spark cannot nest windows or use COUNT(DISTINCT) as a window.
      -- The maximum nonmissing dense rank is the distinct population.
      local name='__sas_dense_'..i
      while used[name] do name=name..'_' end
      local alias=d.quote_identifier(name)
      inner[#inner+1]='CASE WHEN '..value..' IS NOT NULL THEN '..position..' END AS '..alias
      position=alias
      n='MAX('..alias..') OVER ('..partition..')'
    end
    local result=position
    if plan.groups then
      result='FLOOR('..position..' * '..plan.groups..'D / ('..n..' + 1D))'
    elseif plan.method then
      local numerator=plan.method=='PERCENT' and position..' * 100D' or position
      result='('..numerator..' / ('..n..(plan.method=='NPLUS1' and ' + 1D' or '')..'))'
    end
    outputs[field.position]='CASE WHEN '..value..' IS NOT NULL THEN CAST('..result..
      ' AS DOUBLE) END AS '..d.quote_identifier(field.name)
  end
  if dense_count then
    source='(SELECT '..table.concat(inner,',\n  ')..'\nFROM '..source..') AS ranked'
  end
  return 'SELECT '..table.concat(outputs,',\n  ')..'\nFROM '..source
end

local function append(d,plan)
  local fields,names={},{}
  for i,field in ipairs(plan.fields) do
    local target=field.target
    local sql=field.input and physical(d,field.input) or
      target.type.kind=='character' and blank(d,target) or 'NULL'
    fields[i]=d.render_cast(sql,target.type)
    names[i]=physical(d,target)
  end
  local insert='INSERT INTO '..table_name(d,plan.target)..' ('..table.concat(names,', ')..')'
  return insert..'\nSELECT '..table.concat(fields,', ')..'\nFROM '..table_name(d,plan.source)
end

-- Keep grouping keys separate from analysis variables. SAS classifies a
-- blank string and a null string together, ignoring trailing padding.
local py=require('sas2pyspark.transpilers.python')
local lit,call=py.literal,py.call
local function col(name) return 'F.col('..lit(name)..')' end
local function alias(value,name) return value..'.alias('..lit(name)..')' end
local function source_column(ctx,key)
  return col(physical(ctx.dialect,key))
end
local function group_key(ctx,key)
  local value=source_column(ctx,key)
  if is_text(key.type) then return 'F.rtrim(F.coalesce('..value..', F.lit("")))' end
  return value
end

function M.export_dataframe(plan,ctx)
  local frame=py.scan(ctx,plan.scan,table_name(ctx.dialect,plan.source))
  if not frame then return end
  local args={frame,lit(plan.path),'dbms='..lit(plan.dbms)}
  local columns,headers,formats,temporal={},{},{},{}
  local output=require('sas2pyspark.dialects.spark_output')
  for i,c in ipairs(plan.fields) do
    local attr=c.attributes or {}
    columns[i]=alias(source_column(ctx,c),c.name)
    if plan.labels and attr.label and attr.label~='' then headers[#headers+1]=lit(c.name)..': '..lit(attr.label) end
    if attr.format then formats[#formats+1]=lit(c.name)..': '..lit(attr.format) end
    local mapped=output.map_column({name=c.name,type=c.type.kind,semantic_kind=c.type.semantic_kind,
      format=attr.format,informat=attr.informat},ctx.options.spark_fidelity)
    if mapped.sas.temporal then temporal[#temporal+1]=lit(c.name)..': '..lit(mapped.sas.temporal.kind) end
  end
  args[1]=call(frame..'.select',columns)
  if plan.replace then args[#args+1]='replace=True' end
  if not plan.header then args[#args+1]='header=False' end
  if plan.sheet then args[#args+1]='sheet='..lit(plan.sheet) end
  if plan.delimiter then args[#args+1]='delimiter='..lit(plan.delimiter) end
  if #headers>0 then args[#args+1]='labels={'..table.concat(headers,', ')..'}' end
  if #formats>0 and plan.dbms=='csv' then args[#args+1]='formats={'..table.concat(formats,', ')..'}' end
  if #temporal>0 and plan.dbms=='xlsx' then args[#args+1]='temporal={'..table.concat(temporal,', ')..'}' end
  return {call('export_file',args)}
end

function M.append_dataframe(plan,ctx,schema)
  local fields={}
  for i,field in ipairs(plan.fields) do
    local output=schema.columns[i]
    local value
    if field.input then
      value=source_column(ctx,field.input)
      if field.resize then value='SAS.char_pad('..value..', '..field.target.type.length..')' end
    elseif field.target.type.kind=='character' then
      value='F.lit('..lit(string.rep(' ',field.target.type.length))..')'
    else value='F.lit(None)' end
    fields[i]=alias(value..'.cast('..lit(output.spark_type:lower())..')',output.name)
  end
  local source=py.input(ctx,plan.source,table_name(ctx.dialect,plan.source))
  return call(source..'.select',fields),table_name(ctx.dialect,plan.target)
end

local function frame_rank(plan,ctx,schema,source)
  local lines={'rows = '..source}
  local keys,values,inputs,used={},{},{},{}
  for i,key in ipairs(plan.by) do keys[i]=group_key(ctx,key) end
  lines[#lines+1]='rank_group = '..call('Window.partitionBy',keys)
  for i,key in ipairs(plan.input) do
    inputs[i]=source_column(ctx,key)
    used[(key.source_name or key.name):lower()]=true
  end
  local outputs={table.unpack(inputs)}
  for i,field in ipairs(plan.fields) do
    local value='rank_value_'..i
    local order='rank_order_'..i
    local direction=plan.descending and '.desc_nulls_last()' or '.asc_nulls_last()'
    lines[#lines+1]=value..' = F.nanvl('..source_column(ctx,field.column)..'.cast("double"), F.lit(None).cast("double"))'
    lines[#lines+1]=order..' = rank_group.orderBy('..value..direction..')'
    local low='F.rank().over('..order..')'
    -- A cumulative RANGE includes every peer even when the peer order is arbitrary.
    local high='F.count('..value..').over('..order..'.rangeBetween(Window.unboundedPreceding, Window.currentRow))'
    local position=({LOW=low,HIGH=high,MEAN='(('..low..' + '..high..') / 2.0)',
      DENSE='F.dense_rank().over('..order..')'})[plan.ties]
    local present=value..'.isNotNull()'
    if plan.method then
      local population='F.count('..value..').over(rank_group)'
      if plan.ties=='DENSE' then
        -- Stage the nonmissing dense ranks before taking their maximum.
        local name='__sas_dense_'..i
        while used[name] do name=name..'_' end
        used[name]=true
        values[#values+1]=alias('F.when('..present..', '..position..')',name)
        position=col(name)
        population='F.max('..position..').over(rank_group)'
      end
      local denominator=population
      if plan.groups or plan.method=='NPLUS1' then denominator='('..population..' + 1.0)' end
      local multiplier=plan.groups or (plan.method=='PERCENT' and 100)
      if multiplier then position=position..' * '..multiplier..'.0' end
      position='F.try_divide('..position..', '..denominator..')'
      if plan.groups then position='F.floor('..position..')' end
    end
    outputs[field.position]='F.when('..present..', '..position..')'
  end
  if #values>0 then
    for _,value in ipairs(values) do inputs[#inputs+1]=value end
    lines[#lines+1]='rows = '..call('rows.select',inputs)
  end
  for i,value in ipairs(outputs) do
    local output=schema.columns[i]
    outputs[i]=alias(value..'.cast('..lit(output.spark_type:lower())..')',output.name)
  end
  lines[#lines+1]='result = '..call('rows.select',outputs)
  return lines,'result'
end

local function frame_means(plan,ctx,lines,groups,fields)
  local stats,defaults,analysis={},{},{}
  local function aggregate(fn,key,name)
    local value=source_column(ctx,key)
    value=analysis[value] or value
    if fn=='NMISS' then fn,value='COUNT','F.when('..value..'.isNull(), 1)' end
    local result='F.'..fn:lower()..'('..value..')'
    if fn=='SUM' then result='F.coalesce('..result..', F.lit(0.0))' end
    if fn=='SUM' or fn=='AVG' then result='SAS.finite('..result..')' end
    stats[#stats+1]=alias(result..'.cast("double")',name)
  end
  local mask=(1 << #plan.class)-1
  local cube=mask>0 and not plan.nway
  local grouped='rows'
  if #groups>0 then
    -- A single struct keeps BY columns together when generating subtotals.
    if cube then
      local keys,dimensions={},{}
      if #plan.by>0 then
        local by={}
        for i=1,#plan.by do
          by[i]=groups[i]
          fields[i]=col('by_keys')..'['..lit('key_'..i)..']'
        end
        keys[1]=alias(call('F.struct',by),'by_keys')
        dimensions[1]=col('by_keys')
      end
      for i=#plan.by+1,#groups do
        keys[#keys+1]=groups[i]
        dimensions[#dimensions+1]=fields[i]
      end
      local function project(key)
        local value=source_column(ctx,key)
        if not analysis[value] then
          local name='value_'..(#keys+1)
          keys[#keys+1]=alias(value,name)
          analysis[value]=col(name)
        end
      end
      for _,stat in ipairs(plan.stats) do project(stat.column) end
      for _,key in ipairs(plan.default_variables or {}) do project(key) end
      lines[#lines+1]='rows = '..call('rows.select',keys)
      stats[#stats+1]='F.grouping_id().alias("group_id")'
      grouped=call('rows.cube',dimensions)
    else grouped=call('rows.groupBy',groups) end
  end
  fields[#fields+1]=cube and '(F.lit('..mask..') - F.col("group_id"))' or 'F.lit('..mask..')'
  stats[#stats+1]='F.count(F.lit(1)).alias("frequency")'
  fields[#fields+1]=col('frequency')
  for i,stat in ipairs(plan.stats) do
    aggregate(stat.stat,stat.column,'stat_'..i)
    fields[#fields+1]=col('stat_'..i)
  end
  if plan.default_variables then
    -- Aggregate once and expand five rows per group for default OUTPUT.
    for i,stat in ipairs{{'N','COUNT'},{'MIN','MIN'},{'MAX','MAX'},{'MEAN','AVG'},{'STD','STDDEV_SAMP'}} do
      local values={alias('F.lit('..lit(stat[1])..')','label')}
      for j,key in ipairs(plan.default_variables) do
        local name='stat_'..i..'_'..j
        aggregate(stat[2],key,name)
        values[#values+1]=alias(col(name),'v'..j)
      end
      defaults[i]=call('F.struct',values)
    end
  end
  lines[#lines+1]='summary = '..call(grouped..'.agg',stats)
  if cube and #plan.by>0 then
    lines[#lines+1]='summary = summary.filter(F.col("group_id") <= '..mask..')'
  end
  if #defaults>0 then
    lines[#lines+1]='summary = '..call('summary.withColumn',{lit('statistic'),call('F.explode',{call('F.array',defaults)})})
    fields[#fields+1]='F.col("statistic.label")'
    for j in ipairs(plan.default_variables) do fields[#fields+1]=col('statistic.v'..j) end
  end
end

local function frame_freq(plan,lines,groups,fields)
  lines[#lines+1]='summary = '..call('rows.groupBy',groups)..'.agg(F.count(F.lit(1)).alias("frequency"))'
  local count=col('frequency')
  if not plan.include_missing then
    lines[#lines+1]='eligible_count = F.when('..fields[1]..'.isNotNull(), '..count..')'
    count='eligible_count'
  end
  local function percent(key)
    return 'F.try_divide('..count..' * 100.0, F.sum('..count..').over(Window.partitionBy('..(key or '')..')))'
  end
  fields[#fields+1]=col('frequency')
  fields[#fields+1]=percent()
  if plan.outpct then
    fields[#fields+1]=percent()
    fields[#fields+1]=percent(fields[1])
    fields[#fields+1]=percent(fields[2])
  end
end

function M.dataframe(plan,ctx,schema)
  if plan.kind=='transpose' then return transpose.dataframe(plan.spec,ctx,schema) end
  if plan.kind~='rank' and plan.kind~='means' and plan.kind~='freq' then return end
  local source=py.input(ctx,plan.source,table_name(ctx.dialect,plan.source))
  if plan.kind=='rank' then return frame_rank(plan,ctx,schema,source) end
  local groups,fields,keys,filters={},{},{},{}
  local function group(key,exclude)
    local value=group_key(ctx,key)
    local name='key_'..(#groups+1)
    groups[#groups+1]=value
    fields[#fields+1]=col(name)
    keys[#keys+1]=key
    if exclude and not plan.include_missing then
      filters[#filters+1]=is_text(key.type) and '('..value..' != "")' or value..'.isNotNull()'
    end
  end
  for _,key in ipairs(plan.by or {}) do group(key,false) end
  for _,key in ipairs(plan.dims or plan.class) do group(key,true) end
  local lines={'rows = '..source}
  if #filters>0 then
    local complete=table.concat(filters,' & ')
    if plan.kind=='freq' then
      -- FREQ OUT= combines incomplete observations into a missing-count
      -- row and excludes them from all percentage calculations.
      lines[#lines+1]='complete = '..complete
      for i,value in ipairs(groups) do groups[i]=call('F.when',{'complete',value}) end
    else lines[#lines+1]='rows = '..call('rows.filter',{complete}) end
  end
  for i,value in ipairs(groups) do groups[i]=alias(value,'key_'..i) end
  if plan.kind=='means' then frame_means(plan,ctx,lines,groups,fields)
  else frame_freq(plan,lines,groups,fields) end
  for i,field in ipairs(fields) do
    local key,output=keys[i],schema.columns[i]
    if key and is_text(key.type) then
      field='SAS.pad_group(F.coalesce('..field..', F.lit("")), '..key.type.length..')'
    end
    fields[i]=alias(field..'.cast('..lit(output.spark_type:lower())..')',output.name)
  end
  lines[#lines+1]='result = '..call('summary.select',fields)
  if plan.kind=='freq' then
    -- Window partitioning can reorder the rows, so apply ORDER=INTERNAL last.
    local order={}
    for i in ipairs(plan.dims) do
      order[i]=col(ctx.dialect.quote_identifier(schema.columns[i].name))..'.asc_nulls_first()'
    end
    lines[#lines+1]='result = '..call('result.orderBy',order)
  end
  return lines,'result'
end

function M.emit(plan,ctx)
  local d=ctx.dialect
  if plan.kind=='append' then
    if ctx.options and ctx.options.spark_profile=='minio-delta' and ctx.options.spark_fidelity~='idiomatic' then
      return nil,{{code='DELTA-APPEND',severity='error',
        message='PROC APPEND requires a Delta append and replay policy'}}
    end
    if ctx.options and ctx.options.spark_profile=='minio-hive' then
      return nil,{{code='SPARK-PARTITION-APPEND',severity='error',
        message='PROC APPEND cannot be replayed idempotently. Supply complete replacement partitions for the MinIO/Hive profile.'}}
    end
    return {statements={append(d,plan)}},{}
  end
  local query,issues
  if plan.kind=='transpose' then
    local bundle
    bundle,issues=transpose.emit(plan.spec,ctx)
    query=bundle.sql
  else
    query=({rank=rank,means=means,freq=freq})[plan.kind](d,plan)
  end
  if not query then return nil,issues end
  local sql,issue=d.create_table_as(table_name(d,plan.target),query)
  if not sql then return nil,{issue} end
  return {statements={sql}},{}
end

return M
