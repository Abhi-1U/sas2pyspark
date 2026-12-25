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

--- PROC SORT SQL emitter. Accepts validated, SQL-neutral Sort IR only.
---
--- IR contract (all identifiers are strings or {raw=...} objects):
---   kind = "ProcSort", validated = true, support_level = 1|2,
---   source = { name = "schema.input" },
---   target = { name = "schema.output", mode = "create"|"replace" },
---   columns = {"id", "amount", ...}, -- final projection, after dataset options
---   by = {
---     { column = "id", direction = "ASC"|"DESC",
---       missing = { policy = "first"|"last"|"sas",
---                   rank_expr = <semantic expression IR> } }, ...
---   },
---   nodupkey = false,
---   stable_sequence = {column="__sas_observation_number", unique=true,
---                      nonnull=true, represents_input_order=true},
---   preserve_sequence = false, -- only if a later stage explicitly needs it
---   sequence_output_column = "__sas_observation_number" [when preserved],
---   output_order_contract = false [true only with dialect-backed proof],
---   span = <source span>.
---
--- Expressions are NEVER raw SQL. A dialect must implement render_expr(expr).
--- If special numeric missing ranks are present, semantic lowering must provide
--- a rank_expr (and a compatible partition expression for NODUPKEY, if needed).
---
--- Dialect contract:
---   quote_identifier(segment) -> SQL-quoted segment
---   render_expr(expression_ir) -> SQL expression
---   render_create_table_as(target_quoted, select_sql) -> SQL statement
---   render_replace_table(target_quoted, select_sql, ir) -> SQL statement(s)
---       Required for overwrite. Must be transactional/atomic per caller policy.
---   Optional render_partition_key(key, base_expression) -> SQL expression
---   Optional supports_output_order_contract(ir) -> true only when guaranteed.
---
--- Built-in basic CTAS/SELECT INTO is available for postgres, oracle,
--- snowflake and sqlserver; overwrite is intentionally delegated. Ordinary SQL
--- relations do NOT guarantee physical iteration order after materialization.
---
--- SqlBundle = {statements={...}, sql="...", output=..., order_metadata=...,
---              authoritative=true, warnings={...}}.

local M = {}

local function diagnostic(code, message, span, notes)
  return {code=code, severity="error", message=message, span=span,
          notes=notes or {}, hints={}}
end

local function fail(ir, code, message, notes)
  return nil, {diagnostic(code, message, type(ir)=="table" and ir.span or nil, notes)}
end

local function name_of(identifier)
  if type(identifier) == "string" then return identifier end
  if type(identifier) == "table" then return identifier.raw end
end

local function quote_name(identifier, dialect)
  local name = name_of(identifier)
  assert(type(name)=="string" and name~="", "validated IR requires an identifier")
  assert(type(dialect.quote_identifier)=="function", "dialect.quote_identifier required")
  -- Dataset names may contain schema qualification; SAS quoted identifiers are
  -- represented as {raw=...} and must not be split at embedded periods.
  if type(identifier)=="table" then return dialect.quote_identifier(name) end
  local segments = {}
  for segment in name:gmatch("[^.]+") do
    assert(segment~="", "empty qualified identifier segment")
    segments[#segments+1] = dialect.quote_identifier(segment)
  end
  assert(table.concat(segments, ".")~="" and name:sub(1,1)~="."
         and name:sub(-1)~="." and not name:find("..", 1, true),
         "invalid qualified identifier")
  return table.concat(segments, ".")
end

local function column_sql(column, ctx)
  return quote_name(column, ctx.dialect)
end

local function render_base(key, ctx)
  if key.expr ~= nil then
    assert(type(ctx.dialect.render_expr)=="function",
           "dialect.render_expr required for lowered expressions")
    return ctx.dialect.render_expr(key.expr)
  end
  assert(key.column ~= nil, "validated BY key must have a column or expression")
  local column=column_sql(key.column, ctx)
  if key.qualifier then column=column_sql({raw=key.qualifier}, ctx).."."..column end
  if key.character_length then
    return "RPAD(COALESCE("..column..", ' '), "..key.character_length..", ' ')"
  end
  return column
end

local function normalized_direction(key)
  local direction = (key.direction or "ASC"):upper()
  assert(direction=="ASC" or direction=="DESC", "invalid validated BY direction")
  return direction
end

local function render_key_parts(key, ctx)
  local expr = render_base(key, ctx)
  local dir = normalized_direction(key)
  local missing = key.missing or {}
  local policy = missing.policy or "sas"
  assert(policy=="sas" or policy=="first" or policy=="last",
         "invalid validated missing sort policy")
  -- SAS missing values sort before ordinary values in ascending order, and
  -- their relative position reverses under descending order. A complete rank
  -- expression can preserve ._, ., .A ... .Z where the backend can represent
  -- them. A bare SQL NULL must be handled explicitly on all four dialects.
  if policy=="sas" then policy = dir=="ASC" and "first" or "last" end
  if ctx.dialect.name=="pyspark" and ctx.options and ctx.options.spark_code_style=="clean" and
     missing.rank_expr==nil and missing.special_values~=true then
    return {expr .. " " .. dir .. " NULLS " .. policy:upper()}
  end
  local rank
  if missing.rank_expr ~= nil then
    assert(type(ctx.dialect.render_expr)=="function",
           "dialect.render_expr required for missing rank expression")
    rank = ctx.dialect.render_expr(missing.rank_expr)
  else
    assert(missing.special_values ~= true,
           "special SAS missing ordering requires validated rank_expr")
    rank = "CASE WHEN " .. expr .. " IS NULL THEN 0 ELSE 1 END"
  end
  -- rank_expr is assumed to encode ascending SAS missing ranks; it is NOT a
  -- boolean and must be validated upstream. DESC reverses the ranking.
  local rank_dir
  if missing.rank_expr ~= nil then
    rank_dir = dir
  else
    rank_dir = policy=="first" and "ASC" or "DESC"
  end
  return {rank .. " " .. rank_dir, expr .. " " .. dir}
end

--- Emit one BY key as a comma-separated ORDER BY fragment.
function M.emit_order_key(key, ctx)
  assert(type(key)=="table" and type(ctx)=="table" and type(ctx.dialect)=="table",
         "validated BY key and dialect context required")
  return table.concat(render_key_parts(key, ctx), ", ")
end

local function builtin_create(dialect, target, query)
  local id = type(dialect.name)=="string" and dialect.name:lower() or nil
  if id=="sqlserver" or id=="sql_server" or id=="mssql" then
    -- SELECT INTO cannot accept a SELECT preceded by CTEs as a wrapped query;
    -- a derived table keeps the emitted SELECT self-contained.
    return "SELECT * INTO " .. target .. " FROM (" .. query .. ") AS " ..
           dialect.quote_identifier("_sas_sort_result")
  elseif id=="postgres" or id=="postgresql" or id=="oracle" or id=="snowflake" then
    return "CREATE TABLE " .. target .. " AS " .. query
  end
  return nil
end

local function render_projection(columns, ctx, project)
  assert(type(columns)=="table" and #columns>0,
         "validated Sort IR requires explicit final projection")
  local parts = {}
  for i, col in ipairs(columns) do
    local sql=column_sql(col, ctx)
    if project then
      sql=project(i,type(col)=="table" and (col.alias or col.raw) or col,sql)
    elseif type(col)=="table" and col.alias and col.alias~=col.raw then
      sql=sql.." AS "..column_sql({raw=col.alias}, ctx)
    end
    parts[#parts+1]=sql
  end
  return table.concat(parts, ", ")
end

local function contains_column(columns, wanted)
  for _, col in ipairs(columns) do
    if name_of(col)==name_of(wanted) then return true end
  end
  return false
end

local function render_sequence(ir, ctx)
  local seq = ir.stable_sequence
  assert(type(seq)=="table" and (seq.column~=nil or seq.order_by) and seq.unique==true
         and seq.nonnull==true and seq.represents_input_order==true,
         "validated NODUPKEY requires unique, nonnull, input-order stable sequence")
  if seq.order_by then
    local terms={}
    for i,key in ipairs(seq.order_by) do terms[i]=M.emit_order_key(key,ctx) end
    return table.concat(terms,', ')
  end
  return column_sql(seq.column, ctx)..' ASC'
end

local function parenthesized_select(ir, ctx, include_order, project)
  local d = ctx.dialect
  local input = quote_name(ir.source.name, d)
  local qualifier=ir.source.alias and ' '..column_sql({raw=ir.source.alias},ctx) or ''
  local projection = render_projection(ir.columns, ctx, project)
  local order = {}
  local partitions = {}
  for _, key in ipairs(ir.by) do
    order[#order+1] = M.emit_order_key(key, ctx)
    if ir.nodupkey then
      local base = render_base(key, ctx)
      if key.partition_expr ~= nil then
        assert(type(d.render_expr)=="function", "dialect.render_expr required")
        base = d.render_expr(key.partition_expr)
      elseif type(d.render_partition_key)=="function" then
        if d.name=='pyspark' then
          base=d.render_partition_key(base,key.partition_type or {kind=key.character_length and 'character' or 'numeric'})
        else
          base=d.render_partition_key(key,base)
        end
      end
      assert(key.partition_compatible~=false,
             "validated NODUPKEY BY partition equivalence is unsupported")
      partitions[#partitions+1] = base
    end
  end
  local sort_clause = table.concat(order, ", ")
  if ir.nodupkey or ir.record_columns then
    assert(#ir.by>0, "validated NODUPKEY requires BY keys")
    local sequence
    if ir.unordered_key then
      local ties={}
      for i,name in ipairs(ir.tie_columns) do ties[i]=column_sql(name,ctx)..' ASC NULLS FIRST' end
      sequence=table.concat(ties,', ')
    else
      sequence=render_sequence(ir,ctx)
    end
    local window_order=sort_clause..', '..sequence
    local helper=ir.window_column or '__sas_sort_row_number'
    local alias=column_sql({raw=helper},ctx)
    assert(not contains_column(ir.columns,helper),"compiler helper column conflicts with output projection")
    local window
    if ir.nodupkey then
      window='ROW_NUMBER() OVER (PARTITION BY '..table.concat(partitions,', ')..' ORDER BY '..window_order..')'
    else
      local over=' OVER (ORDER BY '..window_order..')'
      local comparisons={}
      for i,col in ipairs(ir.record_columns) do
        local field=d.render_partition_key(column_sql(col,ctx),col.type)
        comparisons[i]='('..field..' <=> LAG('..field..')'..over..')'
      end
      window='CASE WHEN LAG(1)'..over..' IS NULL OR NOT ('..
        table.concat(comparisons,' AND ')..') THEN 1 ELSE 0 END'
    end
    local inner='SELECT *, '..window..' AS '..alias..' FROM '..input..qualifier
    local ordering=include_order and (" ORDER BY " .. window_order) or ""
    return "SELECT " .. projection .. " FROM (" .. inner .. ") AS " ..
      (ir.source.alias and column_sql({raw=ir.source.alias},ctx) or column_sql("_sas_sort_ranked", ctx))..
      " WHERE " .. alias .. (ir.duplicates and " <> 1" or " = 1") .. ordering, inner .. ordering
  end
  if #order>0 then
    local alias=ir.source.alias
    return "SELECT " .. projection .. " FROM " .. input ..
      (alias and (" " .. column_sql({raw=alias}, ctx)) or "") ..
      (include_order and (" ORDER BY " .. sort_clause) or "")
  end
  -- SAS PROC SORT without BY may still have special behavior; rejected upstream.
  error("validated PROC SORT requires BY keys")
end

--- Emit an authoritative statement bundle, or nil plus diagnostics.
local function emit_one(ir, ctx)
  if type(ir)~="table" or type(ctx)~="table" or type(ctx.dialect)~="table" then
    return fail(ir, "SQL-SORT-001", "PROC SORT requires validated IR and dialect context")
  end
  if ir.kind~="ProcSort" or ir.validated~=true or
     (ir.support_level~=1 and ir.support_level~=2) then
    return fail(ir, "SQL-SORT-002", "PROC SORT IR is not validated as translatable")
  end
  if type(ir.source)~="table" or ir.source.name==nil or
     type(ir.target)~="table" or ir.target.name==nil or
     type(ir.by)~="table" or #ir.by==0 or type(ir.columns)~="table" or #ir.columns==0 then
    return fail(ir, "SQL-SORT-003", "PROC SORT IR lacks required source, target, BY, or projection")
  end
  local d = ctx.dialect
  if type(d.quote_identifier)~="function" then
    return fail(ir, "DIA-SORT-001", "Dialect lacks quote_identifier")
  end
  if ir.nodupkey or ir.record_columns then
    local seq = ir.stable_sequence
    if ir.unordered_key and ctx.options and ctx.options.spark_fidelity=='idiomatic' then
      if not ir.tie_columns or #ir.tie_columns==0 then return fail(ir,'SQL-SORT-004','Missing sort tie columns') end
    elseif type(seq)~="table" or not (seq.column or seq.order_by) or seq.unique~=true or
       seq.nonnull~=true or seq.represents_input_order~=true or
       ir.dedup_first_in_input_order~=true then
      return fail(ir, "SQL-SORT-004",
        "NODUPKEY needs validated stable input order and first-observation survivor policy",
        {"Classify as support Level 3 if stable input ordering cannot be proven."})
    end
    if ir.nodupkey and ir.nodupkey_partition_validated~=true then
      return fail(ir, "SQL-SORT-005", "NODUPKEY requires validated BY-key equality/partition semantics")
    end
  end
  if ir.preserve_sequence then
    if type(ir.stable_sequence)~="table" or ir.sequence_output_column==nil or
       name_of(ir.sequence_output_column)~=name_of(ir.stable_sequence.column) or
       not contains_column(ir.columns, ir.sequence_output_column) then
      return fail(ir, "SQL-SORT-006", "Preserving sequence requires an explicit projected metadata column")
    end
  end
  if ir.output_order_contract==true and
     (type(d.supports_output_order_contract)~="function" or
      d.supports_output_order_contract(ir)~=true) then
    return fail(ir, "SQL-SORT-007", "Target does not guarantee persistent row order")
  end
  local mode = ir.target.mode or "create"
  if mode~="create" and mode~="replace" then
    return fail(ir, "SQL-SORT-008", "Unsupported output mode; overwrite policy must be resolved upstream")
  end
  -- The Spark adapter supplies a replacement CTAS for Iceberg. Delta captures
  -- the SELECT behind the CTAS and passes it to the transactional table writer.
  local spark_replace=mode=="replace" and d.name=='pyspark' and ctx.options and
    (ctx.options.spark_profile=='minio-delta' or ctx.options.spark_output_policy=='replace')
  if mode=="replace" and not spark_replace and type(d.render_replace_table)~="function" then
    return fail(ir, "DIA-SORT-002", "Dialect requires a safe replacement strategy for PROC SORT overwrite")
  end
  -- Avoid dropping/overwriting input via a naïve CREATE TABLE AS SELECT.
  if name_of(ir.source.name)==name_of(ir.target.name) and mode~="replace" then
    return fail(ir, "SQL-SORT-009", "In-place PROC SORT requires validated replace mode")
  end
  -- Internal invariants are tested explicitly; caller must not emit debug SQL
  -- if one is violated. Catch only invariant failures and convert to diagnostics.
  local ranked
  local ok, result = pcall(function()
    local is_sqlserver = ({sqlserver=true, sql_server=true, mssql=true})[
      type(d.name)=="string" and d.name:lower() or ""]
    -- SQL Server rejects ORDER BY in a derived table unless accompanied by
    -- TOP/OFFSET. Materialized row order has no contract in any case.
    local target = quote_name(ir.target.name, d)
    local create=mode=="replace" and d.replace_projected_table_as or
      mode=="create" and d.create_projected_table_as
    local project
    -- Qualified BY keys still resolve to the input values before the output
    -- casts. Keep the existing wrapper for other sort shapes.
    if create and d.project_output_field and ir.source.alias and not ir.nodupkey and not ir.record_columns then
      local qualified=true
      for _,key in ipairs(ir.by) do
        if key.expr or key.missing and key.missing.rank_expr or key.qualifier~=ir.source.alias then
          qualified=false
          break
        end
      end
      if qualified then
        project=function(i,name,value) return d.project_output_field(target,i,name,value) end
      end
    end
    local ordered=not is_sqlserver or type(d.create_table_as)=="function"
    if ctx.options and ctx.options.spark_write_order=='skip' and not ir.output_order_contract then ordered=false end
    local query
    query,ranked = parenthesized_select(ir, ctx, ordered,project)
    local statement
    if project then
      statement=create(target,query)
    elseif mode=="replace" and not spark_replace then
      statement = d.render_replace_table(target, query, ir)
    elseif type(d.render_create_table_as)=="function" then
      statement = d.render_create_table_as(target, query, ir)
    elseif type(d.create_table_as)=="function" then
      statement = d.create_table_as(target, query)
    else
      statement = builtin_create(d, target, query)
    end
    return statement
  end)
  if not ok then return fail(ir, "SQL-SORT-010", "Invalid validated PROC SORT IR: "..tostring(result)) end
  if result==nil then
    return fail(ir, "DIA-SORT-003", "Dialect does not support PROC SORT table materialization")
  end
  local statements
  if type(result)=="string" and result~="" then statements={result}
  elseif type(result)=="table" and #result>0 then statements=result
  else return fail(ir, "DIA-SORT-004", "Dialect returned an invalid output statement bundle") end
  local metadata = {
    physically_ordered = ir.output_order_contract==true,
    logical_by = ir.by,
    stable_sequence_column = ir.preserve_sequence and ir.sequence_output_column or nil,
    -- Sequence metadata is useful only if the column was materialized and later
    -- consumers know how to order it. An ORDER BY in CTAS is not a storage promise.
    sequence_available = ir.preserve_sequence==true,
  }
  return {statements=statements, sql=table.concat(statements, ";\n"),
          output=ir.target.name, order_metadata=metadata,ranked=ranked,
          authoritative=true, warnings={}}, {}
end

function M.emit(ir,ctx)
  local result,issues=emit_one(ir,ctx)
  if not result or not ir.dupout then return result,issues end
  local duplicate={}
  for key,value in pairs(ir) do duplicate[key]=value end
  for key,value in pairs(ir.dupout) do duplicate[key]=value end
  local other,errors=emit_one(duplicate,ctx)
  if not other then return nil,errors end
  -- Capture the rejected observations before replacing their source.
  local first,last=result.statements,other.statements
  if ir.target.mode=='replace' then first,last=last,first end
  for _,statement in ipairs(last) do first[#first+1]=statement end
  result.statements=first
  result.sql=table.concat(result.statements,";\n")
  return result,issues
end

-- Keep the review point next to the generated operation, even on SQL fallback.
function M.order_warning(plan,line)
  if not plan.unordered_key then return end
  local keys={}
  for i,key in ipairs(plan.by) do keys[i]=name_of(key.column) end
  local function comment_text(value) return (value:gsub('[%c]', ' ')) end
  if plan.record_columns then
    return table.concat({
      '# WARNING SAS-ORDER-002',
      '# Source       Line '..(line or 'unknown'),
      '# Operation    PROC SORT NODUPRECS / NODUP',
      '# Dataset      '..comment_text(name_of(plan.source.name)),
      '# Key          '..comment_text(table.concat(keys, ', ')),
      '# SAS compares adjacent records. Without verified input order, sorting',
      '# ties by row values may change adjacency and the number of duplicates.',
      '# Review the window ordering before relying on these counts.',
    }, '\n')
  end
  return table.concat({
    '# WARNING SAS-ORDER-001',
    '# Source       Line '..(line or 'unknown'),
    '# Operation    PROC SORT NODUPKEY',
    '# Dataset      '..comment_text(name_of(plan.source.name)),
    '# Key          '..comment_text(table.concat(keys, ', ')),
    '#',
    '# SAS retains the first observation within each key.',
    '# No verified input order is available. Spark may retain a different',
    '# observation when duplicate keys contain conflicting values.',
    plan.dupout and '# Review the shared DUPOUT ranking. Row values are a technical fallback.'
      or '# Review which row should survive before relying on this result.',
    '# To select by the original sequence, recompile with --observation-order order.csv.',
  }, '\n')
end

-- Use SAS-normalized keys only for comparison. Project the original values
-- after ranking so that KEEP, DROP and RENAME cannot affect record identity.
function M.key_dataframe(plan,ctx,tables)
  local opts=ctx.options
  if opts.spark_fidelity~='idiomatic' or
      (plan.target.mode=='replace' and opts.spark_profile~='minio-delta') then return end
  local py=require('sas2pyspark.transpilers.python')
  local function col(name) return 'F.col('..py.literal(ctx.dialect.quote_identifier(name))..')' end
  local is_text=require('sas2pyspark.dialects.spark_output').is_text
  local function input(name)
    local value=col(name)
    if not opts.spark_native_inputs then
      local kind=plan.input_types[name:lower()]
      value=value..'.cast('..py.literal(kind=='character' and 'string' or kind=='binary' and 'binary' or kind=='bigint' and 'bigint' or 'double')..')'
    end
    return value
  end
  local function normalized(name,character)
    local value=input(name)
    if character then return 'F.rtrim(F.coalesce('..value..', F.lit("")))' end
    return value
  end
  local function ordered(value,key)
    return value..(key.descending and '.desc_nulls_last()' or '.asc_nulls_first()')
  end
  local rows=py.input(ctx,plan.source.name,quote_name(plan.source.name,ctx.dialect),plan.inline_order)
  local keys,order,temps,lines,used={},{},{},{},{}
  local simple=plan.unordered_key and plan.nodupkey and not plan.dupout
  for _,field in ipairs(plan.tie_columns or {}) do used[field:lower()]=true end
  for i,key in ipairs(plan.by) do
    if key.expr or key.partition_expr or key.missing and key.missing.rank_expr then return end
    local name=key.column.raw
    local text_key=key.character_length and (not key.partition_type or is_text(key.partition_type))
    local value=normalized(name,text_key)
    order[i]=ordered(value,key)
    if simple and (text_key or not opts.spark_native_inputs) then
      local helper=plan.window_column..string.rep('_',i)
      while used[helper] do helper=helper..'_' end
      used[helper]=true
      temps[#temps+1]=py.literal(helper)
      rows=py.call(rows..'.withColumn',{py.literal(helper),value})
      name=helper
    end
    keys[i]=simple and py.literal(name) or value
  end
  local function output(branch,frame,index)
    if opts.spark_write_order=='preserve' then frame=py.call(frame..'.orderBy',order) end
    -- Lazy native reads already have the declared order, names and types.
    -- A rank/filter/drop preserves that schema on both sides of DUPOUT.
    local cast=not opts.spark_native_inputs or not (opts.spark_lazy_work or plan.unordered_key)
    local fields,project={},#branch.columns~=plan.input_width
    for i,c in ipairs(branch.columns) do
      local value=col(c.raw)
      if cast then
        value=value..'.cast('..py.literal(tables[index].columns[i].spark_type:lower())..')'
      end
      if c.raw~=c.alias or cast then
        project=true
        value=value..'.alias('..py.literal(c.alias)..')'
      end
      fields[i]=value
    end
    if project then frame=py.call(frame..'.select',fields) end
    local name=branch.target.name
    lines[#lines+1]=py.write(ctx,frame,name,quote_name(name,ctx.dialect))
  end
  if simple then
    rows=rows..'.dropDuplicates(['..table.concat(keys,', ')..'])'
    if #temps>0 then rows=py.call(rows..'.drop',temps) end
    output(plan,rows,1)
  elseif plan.nodupkey or plan.record_columns then
    local ties={}
    if plan.unordered_key then
      for i,name in ipairs(plan.tie_columns) do ties[i]=input(name) end
    else
      -- A preceding sort often repeats the NODUPKEY terms. They are
      -- constant within the survivor window. Match the normalized
      -- expressions so blank-sensitive tie breakers are never dropped.
      local fixed={}
      for _,key in ipairs(keys) do fixed[key]=true end
      for _,key in ipairs(plan.stable_sequence.order_by) do
        local value=normalized(key.column.raw,key.character_length and (not key.partition_type or is_text(key.partition_type)))
        if not fixed[value] then ties[#ties+1]=ordered(value,key) end
      end
      if #ties==0 then ties[1]=order[1] end
    end
    local rank=py.literal(plan.window_column)
    lines[1]='survivors = '..py.call(py.call('Window.partitionBy',keys)..'.orderBy',ties)
    local flag='F.row_number().over(survivors)'
    if plan.record_columns then
      local record={}
      for i,c in ipairs(plan.record_columns) do record[i]=normalized(c.raw,is_text(c.type)) end
      lines[#lines+1]='record = '..py.call('F.struct',record)
      -- A struct of null fields is non-null, unlike LAG on the first row.
      flag='record.eqNullSafe(F.lag(record).over(survivors))'
    end
    lines[#lines+1]='ranked_rows = '..rows..'.withColumn('..rank..', '..flag..')'
    local function branch(duplicate)
      local test='F.col('..rank..')'
      if plan.record_columns then test=(duplicate and '' or '~')..test
      else test=test..(duplicate and ' > 1' or ' == 1') end
      local drop=plan.inline_order and rank..', '..py.literal(plan.inline_order) or rank
      return 'ranked_rows.filter('..test..').drop('..drop..')'
    end
    local persist=plan.dupout and not opts.spark_lazy_work
    if persist then
      lines[#lines]=lines[#lines]..'.persist()'
      lines[#lines+1]='try:'
    end
    local first=#lines+1
    if plan.dupout and plan.target.mode=='replace' then output(plan.dupout,branch(true),2) end
    output(plan,branch(false),1)
    if plan.dupout and plan.target.mode~='replace' then output(plan.dupout,branch(true),2) end
    if persist then
      for i=first,#lines do lines[i]='    '..lines[i]:gsub('\n','\n    ') end
      lines[#lines+1]='finally:'
      lines[#lines+1]='    ranked_rows.unpersist()'
    end
  else
    output(plan,rows,1)
  end
  return lines
end

-- Materialize the shared window once. Only the output projections can drop
-- the sequence or rename a BY key. Never leak the helper into either dataset.
function M.split_dataframe(plan,ranked,tables,ctx,inputs)
  local py=require('sas2pyspark.transpilers.python')
  local output=require('sas2pyspark.dialects.spark_output')
  local d=ctx.dialect
  local bindings={}
  if inputs then ranked,bindings=require('sas2pyspark.transpilers.spark_layout').frame_relations(ranked,inputs) end
  local args={py.sql_string(ranked,false)}
  for _,var in ipairs(bindings) do args[#args+1]=var..'='..var end
  local lines={'ranked_rows = '..py.call('spark.sql',args)}
  local indent=''
  if not inputs then
    lines[1]=lines[1]..'.persist()'
    lines[2]='try:'
    indent='    '
  end
  local branches={plan,plan.dupout}
  for _,i in ipairs(plan.target.mode=='replace' and {2,1} or {1,2}) do
    local branch=branches[i]
    local fields={}
    for j,col in ipairs(branch.columns) do
      fields[j]=py.literal(output.field(d,d.quote_identifier(col.raw),tables[i].columns[j]))
    end
    local predicate=d.quote_identifier(plan.window_column)..(branch.duplicates and ' <> 1' or ' = 1')
    local frame=branch.duplicates and 'duplicate_rows' or 'kept_rows'
    local selection=py.call('ranked_rows.filter('..py.literal(predicate)..').selectExpr',fields)
    lines[#lines+1]=indent..frame..' = '..selection:gsub('\n','\n'..indent)
    local name=branch.target.name
    lines[#lines+1]=indent..py.write(ctx,frame,name,quote_name(name,d)):gsub('\n','\n'..indent)
  end
  if not inputs then
    lines[#lines+1]='finally:'
    lines[#lines+1]='    ranked_rows.unpersist()'
  end
  return lines
end

-- A complete macro invocation that lowers to a simple ascending PROC SORT can
-- share one Python function across input tables with different SAS descriptors.
function M.macro_dataframe(plan,macro,schema,ctx)
  if plan.record_columns or plan.preserve_sequence then return end
  local py=require('sas2pyspark.transpilers.python')
  local keys,columns={},{}
  for i,key in ipairs(plan.by) do
    local missing=key.missing or {}
    if key.expr or key.character_length or key.partition_expr or normalized_direction(key)~='ASC' or
        missing.rank_expr or missing.special_values or missing.policy=='last' then return end
    keys[i]=py.literal(column_sql(key.column,ctx))
  end
  for i,col in ipairs(plan.columns) do
    local physical=name_of(col)
    if not physical or schema.columns[i].name~=physical then return end
    columns[i]=py.literal(physical)..': '..py.literal(schema.columns[i].spark_type)
  end
  local name='macro_'..macro
  local sequence={}
  if plan.nodupkey then
    if (ctx.options.spark_profile~='minio-delta' and not ctx.options.native_columns) or ctx.options.spark_code_style~='clean' or
        not plan.nodupkey_partition_validated or not plan.dedup_first_in_input_order then return end
    local stable=plan.stable_sequence
    if not stable or not stable.unique or not stable.nonnull or not stable.represents_input_order then return end
    for i,key in ipairs(stable.order_by or {{column=stable.column,direction='ASC'}}) do
      if not key.column or key.expr or key.character_length or normalized_direction(key)~='ASC' then return end
      sequence[i]=py.literal(column_sql(key.column,ctx))
    end
    if #sequence==0 then return end
    name=name..'_first'
  end
  if ctx.options.native_columns then
    local source=quote_name(plan.source.name,ctx.dialect)
    local input=py.input(ctx,name_of(plan.source.name),source)
    local lines={}
    local rows=input
    if not ctx.options.spark_lazy_work then lines[1]='rows = '..input;rows='rows' end
    local function cols(keys)
      local result={}
      for i,key in ipairs(keys) do result[i]='F.col('..key..')' end
      return table.concat(result,', ')
    end
    if plan.nodupkey then
      local rank=py.literal(plan.window_column)
      lines[#lines+1]='survivors = Window.partitionBy('..cols(keys)..').orderBy('..cols(sequence)..')'
      lines[#lines+1]='rows = '..rows..'.withColumn('..rank..', F.row_number().over(survivors))'
      lines[#lines+1]='rows = rows.filter(F.col('..rank..') == 1)'
      rows='rows'
    end
    if ctx.options.spark_write_order~='skip' or plan.output_order_contract then
      lines[#lines+1]='rows = '..rows..'.orderBy('..cols(keys)..')'
      rows='rows'
    end
    local fields={}
    for i,c in ipairs(schema.columns) do
      fields[i]='F.col('..py.literal(ctx.dialect.quote_identifier(c.name))..').cast('..
        py.literal(c.spark_type:lower())..').alias('..py.literal(c.name)..')'
    end
    local result=py.call(rows..'.select',fields)
    if not ctx.options.spark_lazy_work then lines[#lines+1]='rows = '..result;result='rows' end
    lines[#lines+1]=py.write(ctx,result,name_of(plan.target.name),quote_name(plan.target.name,ctx.dialect))
    return lines
  end
  local preamble='def '..name..[=[(frame: DataFrame, by: List[str], columns: Dict[str, str]) -> DataFrame:
    """Sort by ascending SAS keys and project the declared output types."""
]=]
  if plan.nodupkey then
    preamble='def '..name..[=[(frame: DataFrame, by: List[str], columns: Dict[str, str], sequence: List[str], rank: str) -> DataFrame:
    """Keep the first SAS observation in each validated BY group."""
    window = Window.partitionBy(*(F.col(key) for key in by)).orderBy(*(F.col(key).asc() for key in sequence))
    frame = frame.withColumn(rank, F.row_number().over(window)).filter(F.col(rank) == 1).drop(rank)
]=]
  end
  local skip=ctx.options.spark_write_order=='skip' and not plan.output_order_contract
  local helper=preamble..(skip and '    return frame' or [=[
    ordered = frame.orderBy(*(F.col(key).asc_nulls_first() for key in by))
    return ordered]=])..[=[.select(*(
        F.col("`" + col.replace("`", "``") + "`").cast(dtype).alias(col)
        for col, dtype in columns.items()
    ))


]=]
  local frame='df_'..name_of(plan.target.name):lower():gsub('[^%w_]','_')
  local args={
    'spark.table('..py.literal(quote_name(plan.source.name,ctx.dialect))..')',
    'by=['..table.concat(keys,', ')..']','columns={'..table.concat(columns,', ')..'}'}
  if plan.nodupkey then
    args[#args+1]='sequence=['..table.concat(sequence,', ')..']'
    args[#args+1]='rank='..py.literal(plan.window_column)
  end
  return {frame..' = '..py.call(name,args),
    py.output_call(ctx.options.spark_profile,frame,name_of(plan.target.name))},helper,name
end

return M
