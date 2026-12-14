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

--- Spark SQL emission for the tabular procedure plans.
local transpose=require('sas2pyspark.transpilers.proc_transpose')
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
  if col.type.kind=='character' then
    value="RPAD(COALESCE("..value..", ''), "..col.type.length..", ' ')"
  end
  return value..' AS '..d.quote_identifier(col.name)
end
local function present(d,key)
  local sql=normalized(d,key)
  return key.type.kind=='character' and sql.." <> ''" or sql..' IS NOT NULL'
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
  local groups,selects,where,fields,sort={},{},{},{},{}
  local q=d.quote_identifier
  for i,key in ipairs(plan.dims) do
    local sql=normalized(d,key)
    groups[i]=sql
    local alias=q('k'..i)
    selects[i]=sql..' AS '..alias
    fields[i]=output_group(d,alias,key)
    sort[i]=alias..' ASC NULLS FIRST'
    if not plan.include_missing then where[i]=present(d,key) end
  end
  selects[#selects+1]='COUNT(*) AS f'
  fields[#fields+1]='f AS '..q('COUNT')
  local percent='TRY_DIVIDE(f * 100D, SUM(f) OVER ())'
  fields[#fields+1]=percent..' AS '..q('PERCENT')
  if plan.outpct then
    fields[#fields+1]=percent..' AS '..q('PCT_TABL')
    fields[#fields+1]='TRY_DIVIDE(f * 100D, SUM(f) OVER (PARTITION BY '..q('k1')..')) AS '..q('PCT_ROW')
    fields[#fields+1]='TRY_DIVIDE(f * 100D, SUM(f) OVER (PARTITION BY '..q('k2')..')) AS '..q('PCT_COL')
  end
  local query='SELECT '..table.concat(fields,', ')..'\nFROM (SELECT '..table.concat(selects,', ')..
    '\nFROM '..table_name(d,plan.source)
  if #where>0 then query=query..'\nWHERE '..table.concat(where,' AND ') end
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

function M.emit(plan,ctx)
  local d=ctx.dialect
  if plan.kind=='append' then
    if ctx.options and ctx.options.spark_profile=='minio-delta' then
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
