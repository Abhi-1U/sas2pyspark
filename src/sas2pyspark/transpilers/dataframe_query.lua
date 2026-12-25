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
local is_text=require('sas2pyspark.dialects.spark_output').is_text
local calendar=require('sas2pyspark.transpilers.native_temporal')
local calendars=require('sas2pyspark.transpilers.temporal_frames')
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
  local union=query.kind=='set_operation' and
    ctx.options.spark_fidelity=='idiomatic'
  local lazy=ctx.options.spark_lazy_work
  local function frame(label,value)
    if lazy then return value end
    serial=serial+1
    local name=label..'_'..serial
    lines[#lines+1]=name..' = '..value
    return name
  end
  local call=py.call
  local function method(receiver,name,args,width)
    if lazy then return receiver..'\n'..call('.'..name,args) end
    return call(receiver..'.'..name,args,width)
  end
  local fuse=ctx.options.native_columns and table_schema and not query.distinct and
    (#(query.order_by or {})==0 or ctx.options.spark_write_order=='skip')
  local reads
  if ctx.options.spark_fidelity=='idiomatic' and #(query.joins or {})>0 then reads={} end
  local function expression(current)
    if lazy and current:find('\n',1,true) then
      return '(\n    '..current:gsub('\n','\n    ')..'\n)'
    end
    return current
  end

  local emit,combine
  local function source(from,joined)
    if not from then
      if ctx.builder then ctx.builder.arguments.spark=true end
      return frame('source','spark.range(1).drop("id")')
    end
    local result
    if from.name then
      local parts={}
      for i,part in ipairs(from.name.parts) do parts[i]=quote(part) end
      local name=table.concat(from.name.parts,'.')
      local macros=ctx.macro_parameters
      local dynamic=macros and macros.names and macros.names.tables[name:lower()]
      local table_expr=py.input(ctx,name,table.concat(parts,'.'))
      if lazy then
        local alias=from.alias or (joined and from.name.parts[#parts])
        return alias and table_expr..'.alias('..py.literal(alias)..')' or table_expr
      end
      if reads then
        local member=from.name.parts[#parts]
        if dynamic then
          -- Runtime overrides can change the member, so bind its compiled name.
          return table_expr..'.alias('..py.literal(from.alias or member)..')'
        end
        local base='df_'..name:lower():gsub('[^%w_]','_')
        local var,n=base,1
        while reads[var] and reads[var].name~=name do n=n+1;var=base..'_'..n end
        reads[var]={name=name,member=member:lower(),expr=table_expr}
        return from.alias and var..'.alias('..py.literal(from.alias)..')' or var
      end
      result=union and table_expr or frame('source',table_expr)
    elseif from.query then
      if from.summary_stage then
        -- A compiler-generated GROUP BY feeds this projection directly.
        -- Its references are unqualified, unlike a user's derived table.
        return emit(from.query,nil,true)
      elseif from.query.kind=='set_operation' then
        result=combine(from.query)
      else
        result=emit(from.query)
      end
      if result then result=expression(result) end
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
        if not node.column_id and not node.output_name and not qualifier and aliases[name:lower()] then
          dependencies[aliases[name:lower()]]=true
        end
      end
    end
    for key,item in pairs(node) do
      if key~='span' and key~='origin' and key~='attributes' and key~='type' and key~='semantics' and
          key~='macro_parts' and key~='identifier' then collect(item,aliases,reserved,dependencies) end
    end
  end

  emit=function(q,arm,summary_stage)
    if q.kind~='select' or (q.having and ctx.options.spark_fidelity~='idiomatic') or q.remerge or q.limit or q.macro_capture then return end
    local joined=#(q.joins or {})>0
    local current=source(q.from,joined)
    if not current then return end
    local calculated={}
    local function resolve(node)
      local name,qualifier=identifier(node)
      if not name then return end
      if not node.column_id and not node.output_name and not qualifier then name=calculated[name:lower()] or name end
      return column(name,qualifier)
    end
    for _,join in ipairs(q.joins or {}) do
      local other=source(join.source,true)
      local how=join.type:lower()
      if not other then return end
      if how=='cross' and not join.on then
        current=frame('joined',method(current,'crossJoin',{other}))
      else
        if how~='left' and how~='right' and how~='inner' and how~='full' and how~='left_semi' and how~='left_anti' then return end
        local pred=expressions.predicate(join.on,ctx,resolve)
        if not pred then return end
        current=frame('joined',method(current,'join',{other,pred,py.literal(how)},reads and 112 or nil))
      end
    end
    if q.where then
      local pred=expressions.filter(q.where,ctx,resolve)
      if not pred then return end
      current=frame('filtered',method(current,'filter',{pred}))
    elseif options.list_filter and q==query then
      local key=resolve(q.group_by[1])
      if not key then return end
      current=frame('filtered',method(current,'filter',{'F.rtrim('..key..').isin(items)'}))
    elseif options.filter and q==query then
      current=frame('filtered',method(current,'filter',{options.filter}))
    end

    local names,aliases,reserved,dependencies={},{},{},{}
    local has_star=false
    for i,field in ipairs(q.columns) do
      if field.wildcard_width then has_star=true end
      collect(field.expr,aliases,reserved,dependencies)
      names[i]=field.alias or field.expr.output_name or identifier(field.expr)
      if not names[i] or aliases[names[i]:lower()] then return end
      aliases[names[i]:lower()]=i
      reserved[names[i]:lower()]=true
    end
    local function private_name(name)
      while reserved[name] do name=name..'_' end
      reserved[name]=true
      return name
    end
    local groups,group_keys,group_names,computed={},{},{},{}
    for _,key in ipairs(q.group_by or {}) do
      local name=identifier(key)
      if name then reserved[name:lower()]=true end
    end
    for i,key in ipairs(q.group_by or {}) do
      local name,qualifier=identifier(key)
      if key.kind=='identifier' and name then
        groups[i]=column(name,qualifier)
        -- A join can have two qualified BY keys with the same short name.
        -- Give later keys distinct names before agg() drops qualification.
        local duplicate=group_names[name:lower()]
        if duplicate then name=private_name('__sas_group_'..i) end
        local text=is_text(key.type) and not (options.list_filter and q==query)
        if text then groups[i]=expressions.text_key(groups[i]) end
        if text or duplicate then groups[i]=groups[i]..'.alias('..field_name(name)..')' end
      elseif ctx.options.spark_fidelity=='idiomatic' then
        local value=expressions.emit(key,ctx,resolve)
        if not value then return end
        name=private_name('__sas_group_'..i)
        computed[value]=name
        if is_text(key.type) then value=expressions.text_key(value) end
        groups[i]=value..'.alias('..py.literal(name)..')'
      else return end
      if options.list_filter and q==query then
        groups[i]='F.rtrim('..groups[i]..').alias('..py.literal(name)..')'
      end
      group_keys[key.column_id or name:lower()]=name
      group_names[name:lower()]=true
      reserved[name:lower()]=true
    end
    if #groups>0 and next(dependencies) then return end
    -- DISTINCT and preserved ordering prevent fusing storage casts, but
    -- do not change the types of trusted pass-through columns.
    local native=ctx.options.spark_native_inputs and (arm or q==query and (fuse or has_star or not table_schema))
      and not options.list_filter and #groups==0 and not next(dependencies)
    -- LENGTH= decorates the SELECT result. Group on the full source key
    -- so values with the same clipped prefix still form separate groups.
    local function grouped_key(node)
      local width
      if ctx.options.spark_fidelity=='idiomatic' and not options.list_filter
          and node.kind=='call' and node.function_id=='SAS_CHAR_PAD' then
        width=tonumber(node.args[2].value)
        if not width then return end
        node=node.args[1]
      end
      if next(computed) then
        local key=computed[expressions.emit(node,ctx,resolve)]
        if key then return key,width end
      end
      if node.kind=='identifier' then
        return group_keys[node.column_id or (identifier(node) or ''):lower()],width
      end
    end
    -- Spark returns keys in GROUP BY order followed by the aggregates.
    -- When that already matches SELECT, only update the formatted keys.
    local function direct_summary()
      if #groups==0 or options.list_filter or #q.columns<=#groups then return false end
      if not summary_stage and (q~=query or not table_schema or not ctx.options.native_columns
          or not ctx.options.spark_native_inputs) then
        return false
      end
      for i,field in ipairs(q.columns) do
        local node=field.expr
        local output=not summary_stage and table_schema.columns[i]
        if not summary_stage and (not output or output.name~=names[i]) then return false end
        if groups[i] then
          if grouped_key(node)~=names[i] or identifier(q.group_by[i])~=names[i] then return false end
        elseif node.kind~='aggregate' then
          return false
        elseif output then
          -- Computed arguments can change Spark's inferred result type.
          if output.spark_type~='DOUBLE' then return false end
          if node.function_id~='COUNT' and not (node.args[1] and node.args[1].kind=='identifier') then return false end
        end
      end
      return true
    end
    local skip_sort=q==query and table_schema and ctx.options.spark_write_order=='skip'
    local needs_order=not skip_sort and #(q.order_by or {})>0
    -- Append derived metrics only if every input is retained in place.
    -- Counts are cast in agg(), and SAS.finite returns doubles for SUM/AVG.
    -- Keep the ordinary projection for hidden keys, type changes or renames.
    local function summary_prefix()
      if q~=query or not table_schema or not ctx.options.spark_native_inputs or
          not q.from or not q.from.summary_stage or next(dependencies) or options.list_filter then return end
      local inputs=q.from.query.columns
      for i,input in ipairs(inputs) do
        local output,field=table_schema.columns[i],q.columns[i]
        if not output or not field or output.name~=names[i] or names[i]~=input.alias or
            field.expr.kind~='identifier' or identifier(field.expr)~=input.alias then return end
        local node=input.expr
        if node.kind=='aggregate' then
          local fn=node.function_id
          if output.spark_type~='DOUBLE' or (fn~='COUNT' and fn~='NMISS' and fn~='SUM' and fn~='AVG') then return end
        elseif node.kind~='identifier' or not node.column_id then return end
      end
      return #inputs
    end
    local prefix=summary_prefix()
    local direct=not q.having and (prefix~=nil or direct_summary())
    if direct and needs_order then
      for _,key in ipairs(q.order_by) do
        local name=identifier(key.expr)
        if not name or not aliases[name:lower()] then direct=false;prefix=nil;break end
      end
    end
    -- Global HAVING is a predicate over the single summary row.
    local having,condition
    if q.having and #groups==0 then
      condition=expressions.predicate(q.having,ctx,resolve)
      if not condition then return end
      having=private_name('__sas_having')
    end
    local fields,stats,updates,summaries={},{},{},{}
    local skip_until=prefix or 0
    for i,field in ipairs(q.columns) do
      if i<=skip_until then goto continue end
      local node=field.expr
      if native and field.wildcard_width and not q.hidden_join_columns then
        local _,alias=identifier(node)
        local star='*'
        if field.qualified_star and alias then
          star=(alias:match('^[%a_][%w_]*$') and alias or quote(alias))..'.*'
        end
        fields[#fields+1]=py.literal(star)
        skip_until=i+field.wildcard_width-1
        goto continue
      end
      local key_name,width=grouped_key(node)
      local value=expressions.emit(node,ctx,resolve)
      if not value then return end
      if dependencies[i] then
        local name='calculated_'..names[i]:lower():gsub('[^%w_]','_')
        if ctx.options.native_columns then name='derived_'..names[i]:lower():gsub('^calculated_',''):gsub('[^%w_]','_') end
        while reserved[name] do name=name..'_' end
        reserved[name]=true
        current=frame('calculated',method(current,'withColumn',{py.literal(name),value}))
        calculated[names[i]:lower()]=name
        value=column(name)
      end
      if #groups>0 then
        if key_name then
          value=column(key_name)
          if width then
            value=call('SAS.char_pad',{value,tostring(width)})
            if direct then updates[#updates+1]={field_name(key_name),value} end
          end
        else
          -- Spark keeps grouping keys in agg(). Avoid ambiguous references
          -- until the final SELECT restores the SAS output name.
          local alias=names[i]
          if group_names[alias:lower()] then
            if ctx.options.spark_fidelity~='idiomatic' then return end
            alias=private_name('__sas_agg_'..i)
          end
          summaries[value]=alias
          -- Counts in a direct or nested summary bypass the final schema cast.
          if (direct or q~=query or not table_schema) and
              (node.function_id=='COUNT' or node.function_id=='NMISS') then
            value=value..'.cast("double")'
          elseif not direct then
            value='('..value..')'
          end
          stats[#stats+1]=value..'.alias('..field_name(alias)..')'
          value=column(alias)
        end
        if direct then goto continue end
      end
      if prefix then
        local output=table_schema.columns[i]
        if not output or output.name~=names[i] then return end
        if not (ctx.native_temporal and calendar.kind(node)) then
          value=value..'.cast('..py.literal(output.spark_type:lower())..')'
        end
        updates[#updates+1]={field_name(output.name),value}
      elseif native and node.kind=='identifier' and node.column_id then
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
        local typed=node.kind=='cast' or native and (node.function_id=='INPUT' or node.function_id=='PUT' or
          node.kind=='case' and output.spark_type=='STRING')
        if not typed and not (ctx.native_temporal and calendar.kind(node)) then
          value=value..'.cast('..py.literal(output.spark_type:lower())..')'
        end
        fields[#fields+1]=value..'.alias('..table.concat(alias,', ')..')'
      elseif ctx.options.native_columns and node.kind=='identifier' and (key_name or identifier(node))==names[i] then
        fields[#fields+1]=value
      else
        fields[#fields+1]='('..value..').alias('..field_name(names[i])..')'
      end
      ::continue::
    end
    if having then fields[#fields+1]='('..condition..').alias('..py.literal(having)..')' end
    local post
    if #groups>0 then
      -- Resolve HAVING and ORDER BY against grouped outputs. Reuse selected aggregates
      -- and introduce hidden columns only for additional summaries.
      if q.having or needs_order then
        post=setmetatable({}, {__index=ctx})
        post.grouped_value=function(node)
          if node.kind=='aggregate' then
            local value=expressions.emit(node,ctx,resolve)
            if not value then return end
            if not summaries[value] then
              local name=private_name('__sas_having_'..(#stats+1))
              summaries[value]=name
              stats[#stats+1]='('..value..').alias('..py.literal(name)..')'
            end
            return column(summaries[value])
          end
          local name=group_keys[node.column_id]
          if not name and next(computed) then name=computed[expressions.emit(node,ctx,resolve)] end
          if name then return column(name) end
        end
        if q.having then
          condition=expressions.predicate(q.having,post,resolve)
          if not condition then return end
        end
      end
    end
    -- Sort on the projected row when possible. Carry non-selected keys
    -- through the projection only until the final sort.
    local order,hidden={},{}
    if not skip_sort then
      local projected={}
      for i,field in ipairs(q.columns) do
        if field.expr.column_id then projected[field.expr.column_id]=names[i] end
      end
      local function selected(node)
        local name,qualifier=identifier(node)
        if node.column_id then name=projected[node.column_id]
        elseif qualifier then return end
        if name and aliases[name:lower()] then return column(names[aliases[name:lower()]]) end
      end
      for i,key in ipairs(q.order_by or {}) do
        local value=selected(key.expr)
        if not value and ctx.options.spark_fidelity=='idiomatic' then
          local missing=false
          local function projected_key(node)
            local ref=selected(node)
            if not ref then missing=true end
            return ref
          end
          local output=setmetatable({}, {__index=ctx})
          output.grouped_value=function(node)
            if node.kind=='aggregate' then
              local summary=summaries[expressions.emit(node,ctx,resolve)]
              if summary then return column(summary) end
              missing=true
            end
          end
          value=expressions.emit(key.expr,output,projected_key)
          if missing or not value then
            local name=private_name('__sas_order_'..i)
            local source_value=expressions.emit(key.expr,post or ctx,resolve)
            if not source_value then return end
            fields[#fields+1]='('..source_value..').alias('..py.literal(name)..')'
            hidden[#hidden+1]=py.literal(name)
            value=column(name)
          end
        end
        if not value then return end
        local descending=key.direction and key.direction:lower()=='desc'
        local nulls=key.nulls and key.nulls:lower() or (descending and 'last' or 'first')
        if nulls~='first' and nulls~='last' then return end
        order[i]=value..(descending and '.desc_nulls_' or '.asc_nulls_')..nulls..'()'
      end
    end
    if #groups>0 then
      if #stats==0 then return end
      current=frame('summary',method(method(current,'groupBy',groups),'agg',stats))
      if condition then current=frame('filtered',method(current,'filter',{condition})) end
    end
    if prefix and #updates>1 then
      -- These metrics depend only on grouped inputs, so a single
      -- projection can add all of them in their SELECT order.
      local entries={}
      for i,args in ipairs(updates) do entries[i]=args[1]..': '..args[2]:gsub('\n','\n    ') end
      local mapping='{\n    '..table.concat(entries,',\n    ')..',\n}'
      current=frame('derived',method(current,'withColumns',{mapping}))
    elseif direct then
      for _,args in ipairs(updates) do current=frame(prefix and 'derived' or 'formatted',method(current,'withColumn',args)) end
    elseif #fields~=1 or fields[1]~=py.literal('*') then
      current=frame('selected',method(current,'select',fields))
    end
    if having then
      current=frame('filtered',method(current,'filter',{column(having)})..'.drop('..py.literal(having)..')')
    end
    -- Normalize projected text before both the ordinary and hidden-order
    -- DISTINCT paths. Do not trim binary digests or hidden sort columns.
    if q.distinct then
      local updates={}
      for i,field in ipairs(q.columns) do
        if is_text(field.expr.type) then
          updates[#updates+1]=field_name(names[i])..': '..expressions.text_key(column(names[i]))
        end
      end
      if #updates>0 then
        current=frame('normalized',method(current,'withColumns',{'{'..table.concat(updates,', ')..'}'}))
      end
    end
    if q.distinct and #hidden>0 then
      -- Hidden sort values must not widen the DISTINCT key. Keep the
      -- first occurrence in requested order for each projected tuple.
      lines[#lines+1]='# WARNING SAS-ORDER-003 DISTINCT uses the first sorted row for each output tuple.'
      lines[#lines+1]='# Review the sort rule if duplicate outputs have different hidden ordering keys.'
      local keys={}
      for i,name in ipairs(names) do keys[i]=column(name) end
      local rank=private_name('__sas_order_rank')
      local window=call(call('Window.partitionBy',keys)..'.orderBy',order)
      current=frame('ranked',method(current,'withColumn',{py.literal(rank),'F.row_number().over('..window..')'}))
      current=frame('distinct_rows',method(current,'filter',{column(rank)..' == 1'}))
      hidden[#hidden+1]=py.literal(rank)
    elseif q.distinct then current=frame('distinct_rows',method(current,'distinct',{})) end
    if #order>0 then current=frame('ordered',method(current,'orderBy',order)) end
    if #hidden>0 then current=frame('result',method(current,'drop',hidden)) end
    return current,names,native,direct
  end

  -- Flatten consecutive ALL arms only. A distinct boundary must be applied
  -- before any later UNION ALL, even for a set operation in a derived table.
  combine=function(root)
    if ctx.options.spark_fidelity~='idiomatic' then return end
    local frames={}
    local columns=root==query and table_schema and table_schema.columns
    local function align()
      return require('sas2pyspark.transpilers.idiomatic').align_columns(
        frames,columns,{positional=true,identifier=field_name,native_temporal=ctx.native_temporal,ntz=calendars.ntz(ctx)})
    end
    local function append(q)
      if q.kind=='set_operation' then
        if q.limit or not append(q.left) or not append(q.right) then return end
        if q.op=='union' then
          local aligned=align()
          if not aligned then return end
          -- Normalize SAS character widths before eliminating duplicates.
          local pads={}
          for _,field in ipairs(columns) do
            if field.spark_type=='STRING' then
              pads[#pads+1]=field_name(field.name)..': SAS.char_pad('..column(field.name)..', '..field.sas.length..')'
            end
          end
          if #pads>0 then aligned=aligned..'.withColumns({'..table.concat(pads,', ')..'})' end
          frames={aligned..'.distinct()'}
        elseif q.op~='union_all' then return end
        return true
      end
      local value,names=emit(q,true)
      if not value then return end
      if not columns then
        columns={}
        local output=require('sas2pyspark.dialects.spark_output')
        for i,resolved in ipairs(root.set_columns) do
          local t,attr=resolved.type,resolved.attributes or {}
          if not t or (t.kind~='numeric' and t.kind~='character') then return end
          columns[i]=output.map_column({name=names[i],type=t.kind,length=t.length,
            semantic_kind=t.semantic_kind,format=attr.format,informat=attr.informat},ctx.options.spark_fidelity)
        end
      end
      frames[#frames+1]=expression(value)
      return true
    end
    if not append(root) then return end
    if #frames==1 then return frames[1] end
    return align()
  end
  if union then
    local aligned=combine(query)
    if aligned then return lines,aligned,reads end
    return
  end

  local current,names,native,direct=emit(query)
  if not current then return end
  if table_schema and not fuse and not direct then
    local fields={}
    for i,output in ipairs(table_schema.columns) do
      if not names[i] then return end
      local node=query.columns[i].expr
      if not native or node.kind~='identifier' or not node.column_id then
        local value=column(names[i])
        if not (ctx.native_temporal and calendar.kind(node)) then
          value=value..'.cast('..py.literal(output.spark_type)..')'
        end
        if native then
          fields[#fields+1]=field_name(output.name)..': '..value
        else
          fields[i]=value..'.alias('..field_name(output.name)..')'
        end
      end
    end
    if not native then
      current=frame('result',method(current,'select',fields))
    elseif #fields>0 then
      local items=#fields==1 and fields[1] or '\n    '..table.concat(fields,',\n    ')..',\n'
      current=frame('result',method(current,'withColumns',{'{'..items..'}'}))
    end
  end
  return lines,expression(current),reads
end

return M
