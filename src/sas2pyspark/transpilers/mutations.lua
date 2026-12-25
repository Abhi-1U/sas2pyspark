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

--- Emit lazy WORK transformations and transactional catalog calls.
local py=require('sas2pyspark.transpilers.python')
local expressions=require('sas2pyspark.transpilers.dataframe_expressions')
local query=require('sas2pyspark.transpilers.dataframe_query')
local calendar=require('sas2pyspark.transpilers.native_temporal')
local M={}
local lit,call=py.literal,py.call

local function column(name)
  return 'F.col('..lit('`'..name:gsub('`','``')..'`')..')'
end
local function resolve(node)
  local id=node.identifier
  if id then return column((id.identifier or id).name) end
end
local function cast(c,value,ctx,expr)
  value=value or 'F.lit(None)'
  if ctx and ctx.temporal_sources then
    -- INSERT SELECT uses the numeric query backend. VALUES and UPDATE
    -- expressions may already be native, including a typed calendar literal.
    local kind=calendar.kind(c)
    value=calendar.convert(value,calendar.kind(expr),kind,ctx)
    if kind then return value end
  end
  if c.type.kind=='character' then return 'SAS.char_pad('..value..', '..c.type.length..')' end
  if c.type.semantic_kind=='reference_id' then return '('..value..').cast("bigint")' end
  return '('..value..').cast("double")'
end
local function assignment(c,expr,ctx)
  -- Numeric SAS literals normally become doubles. Avoid rounding an exact
  -- integer through a float before assigning it to a Spark reference key.
  if c.type.semantic_kind=='reference_id' then
    local negated=expr.kind=='unary' and expr.operator=='-'
    local n=negated and expr.operand or expr
    if n.kind=='literal' and not n.macro_parts and math.type(n.value)=='integer' then
      return 'F.lit('..(negated and '-' or '')..tostring(n.value)..')'
    end
  end
  return expressions.emit(expr,ctx,resolve)
end

local function insert_rows(p,ctx)
  local lines,frames={},{}
  local reads
  local function project(frame,items)
    local values,fields,sources={},{},{}
    for i,c in ipairs(p.dest) do
      local value=items and assignment(c,items[i].expr,ctx) or nil
      if not items then value=column('_insert_'..i) end
      if not value then return end
      values[c.name]=value
      if items then sources[c.name]=items[i].expr end
    end
    for i,c in ipairs(p.columns) do
      fields[i]=cast(c,values[c.name],ctx,sources[c.name])..'.alias('..lit(c.name)..')'
    end
    return call(frame..'.select',fields)
  end
  if p.query then
    local frame
    lines,frame,reads=query.emit(p.query,ctx)
    if not frame then return end
    local names={}
    for i in ipairs(p.dest) do names[i]=lit('_insert_'..i) end
    frames[1]=project(call(frame..'.toDF',names))
  else
    for i,row in ipairs(p.rows) do
      frames[i]=project('spark.range(1)',row)
      if not frames[i] then return end
    end
  end
  lines[#lines+1]='insert_rows = '..frames[1]
  for i=2,#frames do lines[#lines+1]='insert_rows = '..call('insert_rows.unionByName',{frames[i]}) end
  return lines,reads
end

function M.emit(p,ctx,index)
  local macros=ctx.macro_parameters
  local lazy=macros and macros.lazy_work
  local op=p.action
  local function key(name) return (name:lower():gsub('^work%.','')) end
  local function forget(k)
    lazy.outputs[k],lazy.work[k]=nil,nil
  end
  local function target(name)
    if lazy then return 'io.target('..lit(name)..')' end
    return lit(name)
  end
  if op=='kill' then
    local lines={}
    for k,var in pairs(lazy.outputs) do
      if not k:find('.',1,true) then
        lines[#lines+1]='del '..var
        forget(k)
      end
    end
    table.sort(lines)
    lines[#lines+1]='io.work.clear()'
    return lines
  end
  local k=key(p.target)
  local source=p.work and lazy.sources[k]
  if ctx.temporal_sources then
    local native=setmetatable({native_temporal=true},{__index=ctx})
    if not p.query then ctx=native end
    if source then source=py.input(native,p.target) end
  end
  if op=='drop' or op=='rename' then
    local old=lazy and lazy.outputs[k]
    if lazy then forget(k) end
    if p.work then
      local lines={'io.work.pop('..lit(k)..', None)'}
      if op=='rename' then lines[#lines+1]=py.output_call('minio-delta',source,p.to,macros) end
      if old then lines[#lines+1]='del '..old end
      return lines
    end
    local args={'spark',target(p.target)}
    if p.to then args[3]=target(p.to) end
    local command=call('tables.'..op,args)
    if lazy and p.to then command=lazy.outputs[key(p.to)]..' = '..command end
    return {command}
  end
  local function result(value)
    if p.work then return py.output_call('minio-delta',value,p.target,macros) end
    if lazy then return lazy.outputs[k]..' = '..value end
    return value
  end
  if op=='insert' then
    local lines,reads=insert_rows(p,ctx)
    if not lines then return end
    local value
    if p.work then value=source..'.unionByName(insert_rows)'
    elseif ctx.options.spark_profile=='minio-delta' then
      macros.append_runtime=true
      macros.insert_targets=macros.insert_targets or {}
      macros.insert_targets[p.target]=true
      value=call('tables.insert',{'spark',target(p.target),'insert_rows','append_run_id + ":'..index..'"'})
    else value='insert_rows.write.mode("append").insertInto('..target(p.target)..')' end
    lines[#lines+1]=result(value)
    return lines,reads
  end
  if op=='update' or op=='delete' then
    local test='F.lit(True)'
    if p.where then
      local pred=expressions.predicate(p.where,ctx,resolve)
      if not pred then return end
      test='F.coalesce('..pred..', F.lit(False))'
    end
    local args={'spark',target(p.target),test}
    local lines={}
    if p.work and p.where and op=='update' then
      lines[1]='matches = '..test
      test='matches'
    end
    if op=='delete' then
      if p.work then return {result(call(source..'.filter',{'~'..test}))} end
    else
      local fields={}
      for i,c in ipairs(p.fields) do
        local value=assignment(c,p.values[i].expr,ctx)
        if not value then return end
        value=cast(c,value,ctx,p.values[i].expr)
        if p.work and p.where then value=call('F.when',{test,value})..'.otherwise('..column(c.name)..')' end
        fields[i]=lit(c.name)..': '..value
      end
      args[4]='{'..table.concat(fields,', ')..'}'
      if p.work then
        lines[#lines+1]=result(call(source..'.withColumns',{args[4]}))
        return lines
      end
    end
    return {result(call('tables.'..op,args))}
  end
  local fields={}
  for i,c in ipairs(p.fields) do
    local name=lit(c.name)
    if op=='modify' then fields[i]=name..': '..cast(c,column(c.name))
    elseif op=='add' then fields[i]=name..': '..(p.work and cast(c) or lit(c.type.kind=='character' and 'STRING' or 'DOUBLE'))
    elseif op=='rename_columns' then fields[i]=name..': '..lit(c.to)
    else fields[i]=name end
  end
  local value
  if p.work and op=='drop_columns' then value=call(source..'.drop',fields)
  else
    local arg=op=='drop_columns' and '['..table.concat(fields,', ')..']' or '{'..table.concat(fields,', ')..'}'
    if p.work then value=call(source..(op=='rename_columns' and '.withColumnsRenamed' or '.withColumns'),{arg})
    elseif op=='modify' then value=call('tables.update',{'spark',target(p.target),'F.lit(True)',arg})
    else value=call('tables.'..op,{'spark',target(p.target),arg}) end
  end
  return {result(value)}
end
return M
