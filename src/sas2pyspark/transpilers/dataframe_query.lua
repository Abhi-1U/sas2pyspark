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

--- DataFrame lowering for validated PROC SQL plans.
local py=require('sas2pyspark.transpilers.python')
local expressions=require('sas2pyspark.transpilers.dataframe_expressions')
local M={}

local function identifier(node)
  local id=node.identifier
  if not id then return end
  if id.identifier then return id.identifier.name,id.qualifier end
  return id.name,id.qualifier
end

function M.emit(query,ctx,table_schema,options)
  options=options or {}
  local dialect=ctx.dialect
  local lines,serial={},0
  local function quote(name)
    return dialect.quote_identifier(name)
  end
  local function field_name(name)
    return py.identifier(ctx.macro_parameters,'columns',name)
  end
  local function column(name,alias)
    local macros=ctx.macro_parameters
    if macros and macros.names and macros.names.columns[name:lower()] then
      local prefix=alias and py.literal(quote(alias)..'.')..' + ' or ''
      return 'F.col('..prefix..field_name(name)..')'
    end
    if ctx.options.native_columns and name:match('^[%a_][%w_]*$') and
        (not alias or alias:match('^[%a_][%w_]*$')) then
      return 'F.col('..py.literal((alias and alias..'.' or '')..name)..')'
    end
    return 'F.col('..py.literal((alias and quote(alias)..'.' or '')..quote(name))..')'
  end
  local function frame(label,value)
    serial=serial+1
    local name=label..'_'..serial
    lines[#lines+1]=name..' = '..value
    return name
  end
  local function call(name,args) return py.call(name,args) end
  local fuse=ctx.options.native_columns and table_schema and not query.distinct and
    (#(query.order_by or {})==0 or ctx.options.spark_write_order=='skip')
  local emit
  local function source(from)
    if not from then return frame('source','spark.range(1).drop("id")') end
    local result
    if from.name then
      local parts={}
      for i,part in ipairs(from.name.parts) do parts[i]=quote(part) end
      result=frame('source','spark.table('..py.identifier(ctx.macro_parameters,'tables',table.concat(from.name.parts,'.'),table.concat(parts,'.'))..')')
    elseif from.query then
      result=emit(from.query)
    end
    if result and from.alias then
      result=frame('source',result..'.alias('..py.literal(from.alias)..')')
    end
    return result
  end

  -- Find explicit references to previously calculated SELECT outputs.
  local function collect(node,aliases,reserved,dependencies)
    if type(node)~='table' then return end
    if node.kind=='identifier' then
      local name,qualifier=identifier(node)
      if name then
        reserved[name:lower()]=true
        if not node.column_id and not qualifier and aliases[name:lower()] then
          dependencies[aliases[name:lower()]]=true
        end
      end
    end
    for key,item in pairs(node) do
      if key~='span' and key~='origin' and key~='attributes' and key~='type' and key~='semantics' and
          key~='macro_parts' and key~='identifier' then collect(item,aliases,reserved,dependencies) end
    end
  end

  emit=function(q)
    if q.kind~='select' or q.having or q.remerge or q.limit or q.macro_capture then return end
    local current=source(q.from)
    if not current then return end
    local calculated={}
    local function resolve(node)
      local name,qualifier=identifier(node)
      if not name then return end
      if not node.column_id and not qualifier then name=calculated[name:lower()] or name end
      return column(name,qualifier)
    end
    for _,join in ipairs(q.joins or {}) do
      local other=source(join.source)
      local how=join.type:lower()
      if not other then return end
      if how=='cross' and not join.on then
        current=frame('joined',current..'.crossJoin('..other..')')
      else
        if how~='left' and how~='right' and how~='inner' and how~='full' then return end
        local pred=expressions.predicate(join.on,ctx,resolve)
        if not pred then return end
        current=frame('joined',call(current..'.join',{other,pred,py.literal(how)}))
      end
    end
    if q.where then
      local pred=expressions.predicate(q.where,ctx,resolve)
      if not pred then return end
      current=frame('filtered',call(current..'.filter',{pred}))
    elseif options.list_filter and q==query then
      local key=resolve(q.group_by[1])
      if not key then return end
      current=frame('filtered',call(current..'.filter',{'F.rtrim('..key..').isin(items)'}))
    elseif options.filter and q==query then
      current=frame('filtered',call(current..'.filter',{options.filter}))
    end

    local names,aliases,reserved,dependencies={},{},{},{}
    for i,field in ipairs(q.columns) do
      collect(field.expr,aliases,reserved,dependencies)
      names[i]=field.alias or field.expr.output_name or identifier(field.expr)
      if not names[i] or aliases[names[i]:lower()] then return end
      aliases[names[i]:lower()]=i
      reserved[names[i]:lower()]=true
    end
    local groups,group_keys,group_names={},{},{}
    for i,key in ipairs(q.group_by or {}) do
      local name,qualifier=identifier(key)
      if key.kind~='identifier' or not name then return end
      groups[i]=column(name,qualifier)
      if options.list_filter and q==query then
        groups[i]='F.rtrim('..groups[i]..').alias('..py.literal(name)..')'
      end
      group_keys[key.column_id or name:lower()]=name
      group_names[name:lower()]=true
    end
    if #groups>0 and next(dependencies) then return end
    local native=ctx.options.spark_native_inputs and q==query and (fuse or not table_schema)
      and not options.list_filter and #groups==0 and not next(dependencies)
    local fields,stats={},{}
    local skip_until=0
    for i,field in ipairs(q.columns) do
      if i<=skip_until then goto continue end
      local node=field.expr
      if native and field.wildcard_width then
        local _,alias=identifier(node)
        local star='*'
        if field.qualified_star and alias then
          star=(alias:match('^[%a_][%w_]*$') and alias or quote(alias))..'.*'
        end
        fields[#fields+1]=py.literal(star)
        skip_until=i+field.wildcard_width-1
        goto continue
      end
      local key_name=node.kind=='identifier' and group_keys[node.column_id or (identifier(node) or ''):lower()]
      local value=expressions.emit(node,ctx,resolve)
      if not value then return end
      if dependencies[i] then
        local name='calculated_'..names[i]:lower():gsub('[^%w_]','_')
        if ctx.options.native_columns then name='derived_'..names[i]:lower():gsub('^calculated_',''):gsub('[^%w_]','_') end
        while reserved[name] do name=name..'_' end
        reserved[name]=true
        current=frame('calculated',call(current..'.withColumn',{py.literal(name),value}))
        calculated[names[i]:lower()]=name
        value=column(name)
      end
      if #groups>0 then
        if not key_name and group_names[names[i]:lower()] then return end
        if not key_name then stats[#stats+1]='('..value..').alias('..field_name(names[i])..')' end
        value=column(key_name or names[i])
      end
      if native and node.kind=='identifier' and node.column_id then
        if identifier(node)~=names[i] then value=value..'.alias('..field_name(names[i])..')' end
        fields[#fields+1]=value
      elseif q==query and fuse then
        local output=table_schema.columns[i]
        if not output then return end
        local alias={field_name(output.name)}
        if options.list_filter then
          if key_name and output.sas.length then
            value=call('SAS.pad_group',{value,tostring(output.sas.length)})
          end
          if output.sas.format then
            alias[2]='metadata={"sas_format": '..py.literal(output.sas.format)..'}'
          end
        end
        fields[#fields+1]=value..'.cast('..py.literal(output.spark_type:lower())..').alias('..table.concat(alias,', ')..')'
      elseif ctx.options.native_columns and node.kind=='identifier' and identifier(node)==names[i] then
        fields[#fields+1]=value
      else
        fields[#fields+1]='('..value..').alias('..field_name(names[i])..')'
      end
      ::continue::
    end
    if #groups>0 then
      if #stats==0 then return end
      current=frame('summary',call(call(current..'.groupBy',groups)..'.agg',stats))
    end
    if #fields~=1 or fields[1]~=py.literal('*') then
      current=frame('selected',call(current..'.select',fields))
    end
    if q.distinct then current=frame('distinct_rows',current..'.distinct()') end
    local skip_sort=q==query and table_schema and ctx.options.spark_write_order=='skip'
    if not skip_sort and #(q.order_by or {})>0 then
      local order={}
      for i,key in ipairs(q.order_by) do
        local name,qualifier=identifier(key.expr)
        if not name or not aliases[name:lower()] then return end
        if key.expr.column_id or qualifier then
          local projected=q.columns[aliases[name:lower()]].expr
          local _,source_qualifier=identifier(projected)
          if projected.column_id~=key.expr.column_id or source_qualifier~=qualifier then return end
        end
        local descending=key.direction and key.direction:lower()=='desc'
        local nulls=key.nulls and key.nulls:lower() or (descending and 'last' or 'first')
        if nulls~='first' and nulls~='last' then return end
        order[i]=column(name)..(descending and '.desc_nulls_' or '.asc_nulls_')..nulls..'()'
      end
      current=frame('ordered',call(current..'.orderBy',order))
    end
    return current,names
  end

  local current,names=emit(query)
  if not current then return end
  if table_schema and not fuse then
    local fields={}
    for i,output in ipairs(table_schema.columns) do
      if not names[i] then return end
      fields[i]=column(names[i])..'.cast('..py.literal(output.spark_type)..').alias('..field_name(output.name)..')'
    end
    current=frame('result',call(current..'.select',fields))
  end
  return lines,current
end

return M
