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

--- PROC TRANSPOSE SQL emitter for the validated, explicit-ID subset.
--
-- IR contract (all names are resolved, never raw SAS source fragments):
-- {
--   kind = "proc_transpose", source = { parts = {"schema", "table"} },
--   by = { {name="customer_id"}, ... },
--   id = {name="year"},
--   vars = { {name="premium", output_name="premium"}, ... },
--   id_domain = { {value=2024, column_name="_2024"}, ... },
--   output = {name_column="_NAME_", name_label="_LABEL_" (optional),
--             by_names={...} (optional), columns={...} (optional)},
--   duplicate_resolution = "unique" | "last", -- certified by validation
--   uniqueness_proven = true, -- required with duplicate_resolution="unique"
--   order = {parts={"__sas_observation_number"}, unique=true}, -- required for "last"
--   missing_id_policy = "excluded" | "none", -- certified by validation
--   missing_id_excluded_proven = true, -- required for "excluded"
--   native_pivot_validated = false, -- native strategy requires separate proof
--   span = Span,
-- }
-- ctx.dialect must implement quote_identifier(name), and may implement
-- quote_literal(value), supports_native_pivot, emit_transpose_pivot(spec,ctx).
-- output.columns, when supplied, must match generated id_domain column names.
-- This module deliberately handles no implicit VAR discovery, unknown ID
-- domains, formatted ID conversion, or name collision resolution: these belong
-- to semantic validation and must be materialized in the IR.

local M = {}

local function diagnostic(code, message, span, hint)
  return { code=code, severity="error", message=message, span=span,
           notes={}, hints=hint and {hint} or {} }
end

local function identifier(node)
  if type(node) == "string" then return node end
  if type(node) == "table" then return node.name or node.raw end
  return nil
end

local function q(d, name)
  assert(type(name)=="string" and name~="", "validated identifier required")
  return d.quote_identifier(name)
end

local function lit(d, value)
  if d.render_literal and type(value)~='boolean' then
    return d.render_literal(value,{kind=type(value)=='number' and 'numeric' or 'character'})
  end
  if d.quote_literal then return d.quote_literal(value) end
  if value == nil then return "NULL" end
  if type(value) == "number" then
    assert(value==value and value~=math.huge and value~=-math.huge, "finite number required")
    return tostring(value)
  end
  if type(value)=="boolean" then return value and "TRUE" or "FALSE" end
  assert(type(value)=="string", "validated scalar literal required")
  return "'" .. value:gsub("'", "''") .. "'"
end

local function source_sql(d, source)
  local parts = source.parts
  local out = {}
  for _, p in ipairs(parts) do out[#out+1] = q(d, p) end
  return table.concat(out, ".")
end

local function join(list, separator) return table.concat(list, separator or ", ") end

local function check(spec, ctx)
  local issues = {}
  local function fail(code, message, hint)
    issues[#issues+1] = diagnostic(code, message, spec and spec.span, hint)
  end
  if type(spec)~="table" or spec.kind~="proc_transpose" then
    fail("SQL-TRN-001", "Expected a validated proc_transpose IR")
    return issues
  end
  local d = ctx and ctx.dialect
  if type(d)~="table" or type(d.quote_identifier)~="function" then
    fail("DIA-TRN-001", "Dialect must supply quote_identifier(name)")
    return issues
  end
  if type(spec.source)~="table" or type(spec.source.parts)~="table" or #spec.source.parts==0 then
    fail("SQL-TRN-002", "Source relation must have resolved identifier parts")
  else
    for _,part in ipairs(spec.source.parts) do
      if type(part)~="string" or part=="" then fail("SQL-TRN-002", "Invalid source identifier part") end
    end
  end
  if type(spec.id)~="table" or not identifier(spec.id) then
    fail("SQL-TRN-003", "Exactly one resolved ID variable is required")
  end
  if type(spec.vars)~="table" or #spec.vars==0 then
    fail("SQL-TRN-004", "VAR list must be resolved and nonempty")
  else
    for _,v in ipairs(spec.vars) do
      if not identifier(v) or type(v.output_name)~="string" or v.output_name=="" then
        fail("SQL-TRN-004", "Each VAR requires a resolved name and SAS output name")
      end
    end
  end
  if type(spec.by)~="table" then fail("SQL-TRN-005", "Resolved BY list is required")
  else
    for _,v in ipairs(spec.by) do
      if not identifier(v) then fail("SQL-TRN-005", "Invalid BY variable") end
    end
  end
  if type(spec.id_domain)~="table" or #spec.id_domain==0 then
    fail("SQL-TRN-006", "Known nonempty ID domain is required", "Validate distinct formatted ID values before emission")
  else
    local seen_names, seen_values = {}, {}
    for _, entry in ipairs(spec.id_domain) do
      if type(entry)~="table" or entry.value==nil or type(entry.column_name)~="string" or entry.column_name=="" then
        fail("SQL-TRN-007", "ID domain requires nonmissing value and validated output column_name")
      else
        local nm = entry.column_name:lower()
        local val = type(entry.value)..":"..tostring(entry.value)
        if seen_names[nm] or seen_values[val] then
          fail("SQL-TRN-008", "ID domain contains duplicate values or colliding output names")
        end
        seen_names[nm], seen_values[val] = true, true
      end
    end
  end
  if spec.id_domain_complete~=true then
    fail("SQL-TRN-009", "Validation must certify that the ID domain is complete")
  end
  if spec.duplicate_resolution=="unique" then
    if spec.uniqueness_proven~=true and not (spec.check_unique and d.name=='pyspark') then
      fail("SQL-TRN-010", "MAX requires validated uniqueness of BY + ID observations")
    end
  elseif spec.duplicate_resolution=="last" then
    if not spec.let_validated then
      fail("SQL-TRN-011", "LAST duplicate resolution requires validated PROC TRANSPOSE LET semantics")
    end
    if type(spec.order)~="table" or type(spec.order.parts)~="table" or #spec.order.parts==0 or spec.order.unique~=true then
      fail("SQL-TRN-012", "LET requires a genuine stable, unique observation ordering key")
    end
  else
    fail("SQL-TRN-013", "Unsupported duplicate rule; use proven unique or validated LET-last")
  end
  if spec.missing_id_policy=="excluded" then
    if spec.missing_id_excluded_proven~=true then
      fail("SQL-TRN-014", "Missing ID exclusion must be certified by validation")
    end
  elseif spec.missing_id_policy~="none" then
    fail("SQL-TRN-015", "Missing ID semantics must be explicitly validated")
  end
  if spec.output~=nil and type(spec.output)~="table" then
    fail("SQL-TRN-016", "Invalid output schema")
  end
  if type(spec.output)=="table" and spec.output.columns then
    if #spec.output.columns~=#(spec.id_domain or {}) then
      fail("SQL-TRN-017", "Output columns must match ID domain ordering")
    else
      for i, n in ipairs(spec.output.columns) do
        if n~=(spec.id_domain[i] and spec.id_domain[i].column_name) then
          fail("SQL-TRN-017", "Output columns must match ID domain ordering")
          break
        end
      end
    end
  end
  if spec.id_equality~="sql_exact" then
    fail("SQL-TRN-018", "Validated SQL equality equivalence for formatted ID values is required")
  end
  if spec.var_types_compatible~=true then
    fail("SQL-TRN-019", "VAR types must have a validated common SQL output type")
  end
  -- Even a validated domain must not collide with BY or metadata names.
  if type(spec.id_domain)=="table" and type(spec.by)=="table" then
    local used={}
    for _,b in ipairs(spec.by) do
      local name=identifier(b)
      if name then used[name:lower()]=true end
    end
    local o=type(spec.output)=="table" and spec.output or {}
    local metadata={o.name_column or "_NAME_", o.name_label}
    for _,name in ipairs(metadata) do
      if name then
        if used[name:lower()] then fail("SQL-TRN-021", "Metadata column collides with BY column") end
        used[name:lower()]=true
      end
    end
    for _,e in ipairs(spec.id_domain) do
      if type(e)=="table" and type(e.column_name)=="string" then
        if used[e.column_name:lower()] then
          fail("SQL-TRN-022", "ID output column collides with BY or metadata column")
        end
      end
    end
  end
  if spec.output_name_column_validated~=true then
    fail("SQL-TRN-020", "_NAME_ output semantics must be validated")
  end
  return issues
end

local function spark_pivot(spec,ctx)
  local d=ctx.dialect
  local function quote(name) return q(d,name) end
  local source=source_sql(d,spec.source)
  local id=d.render_partition_key(quote(spec.id.name),spec.id.type)
  local keys,fields,values,used={},{},{},{}
  used[spec.id.name:lower()]=true
  for i,key in ipairs(spec.by) do
    used[key.name:lower()]=true
    local sql=d.render_partition_key(quote(key.name),key.type)
    keys[i]=sql
    if key.type.kind=='character' then sql="RPAD("..sql..", "..key.type.length..", ' ')" end
    fields[i]=sql..' AS '..quote(key.output_name)
  end
  for _,variable in ipairs(spec.vars) do used[variable.name:lower()]=true end
  for i,entry in ipairs(spec.id_domain) do values[i]=lit(d,entry.value) end
  local missing=spec.id.type.kind=='character' and id.." = ''" or id..' IS NULL'
  local where='CASE WHEN '..missing..' THEN FALSE WHEN '..id..' IN ('..join(values)..
    ") THEN TRUE ELSE CAST(RAISE_ERROR('Unexpected PROC TRANSPOSE ID') AS BOOLEAN) END"
  local cte='WITH transpose_source AS (SELECT * FROM '..source..' WHERE '..where..')\n'
  local rank
  local working='transpose_source'
  if spec.duplicate_resolution=='last' then
    local order={}
    for _,term in ipairs(spec.order.parts) do
      used[term.name:lower()]=true
      local sql=quote(term.name)
      if term.type.kind=='character' then
        sql="RPAD(COALESCE("..sql..", ''), "..term.type.length..", ' ')"
      end
      order[#order+1]=sql..(term.descending and ' ASC NULLS FIRST' or ' DESC NULLS LAST')
    end
    rank='__sas_transpose_rank'
    while used[rank] do rank=rank..'_' end
    rank=quote(rank)
    local partition={table.unpack(keys)}
    partition[#partition+1]=id
    cte=cte:gsub('\n$',',\n')..'transpose_ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY '..
      join(partition)..' ORDER BY '..join(order)..') AS '..rank..' FROM transpose_source)\n'
    working='transpose_ranked'
  end
  local union={}
  for i,variable in ipairs(spec.vars) do
    local columns={table.unpack(fields)}
    columns[#columns+1]=lit(d,variable.output_name)..' AS '..quote(spec.output.name_column)
    for j,entry in ipairs(spec.id_domain) do
      local predicate=id..' = '..values[j]
      local sql='MAX(CASE WHEN '..predicate..' THEN '..quote(variable.name)..' END)'
      if spec.result_type.kind=='character' then
        sql='COALESCE('..sql..', '..lit(d,string.rep(' ',spec.result_type.length))..')'
      end
      if spec.check_unique then
        local cast=spec.result_type.kind=='character' and 'STRING' or 'DOUBLE'
        sql='CASE WHEN COUNT(CASE WHEN '..predicate.." THEN 1 END) > 1 THEN CAST(RAISE_ERROR('Duplicate PROC TRANSPOSE ID') AS "..
          cast..') ELSE '..sql..' END'
      end
      columns[#columns+1]=sql..' AS '..quote(entry.column_name)
    end
    local filter=rank and (' WHERE '..rank..' = 1') or ''
    local group=#keys>0 and (' GROUP BY '..join(keys)) or ' HAVING COUNT(*) > 0'
    union[i]='SELECT '..join(columns)..' FROM '..working..filter..group
  end
  return cte..join(union,'\nUNION ALL\n')
end

--- Return a single SELECT query, never CTAS or unvalidated partial SQL.
function M.emit_conditional_aggregate(spec, ctx)
  if spec.check_domain then return spark_pivot(spec,ctx) end
  local d = ctx.dialect
  local by, by_names = {}, {}
  for _,b in ipairs(spec.by) do
    local name = identifier(b)
    by[#by+1], by_names[#by_names+1] = q(d,name), name
  end
  local id_sql = q(d, identifier(spec.id))
  local rel = source_sql(d,spec.source)
  local working = rel
  local ctes = {}
  local input_cols = {}
  for _,name in ipairs(by_names) do input_cols[#input_cols+1] = q(d,name) end
  input_cols[#input_cols+1] = id_sql
  for _,v in ipairs(spec.vars) do input_cols[#input_cols+1] = q(d,identifier(v)) end

  if spec.duplicate_resolution=="last" then
    local partition = {}
    for _,s in ipairs(by) do partition[#partition+1] = s end
    partition[#partition+1] = id_sql
    local ord = {}
    for _,part in ipairs(spec.order.parts) do ord[#ord+1]=q(d,part).." DESC" end
    ctes[#ctes+1] = "__transpose_ranked AS (SELECT " .. join(input_cols)
      .. ", ROW_NUMBER() OVER (PARTITION BY " .. join(partition)
      .. " ORDER BY " .. join(ord) .. ") AS " .. q(d,"__transpose_rn")
      .. " FROM " .. rel .. ")"
    working = q(d,"__transpose_ranked")
  end

  local union = {}
  local out = spec.output or {}
  local name_column = out.name_column or "_NAME_"
  for _,v in ipairs(spec.vars) do
    local selections = {}
    for _,name in ipairs(by_names) do selections[#selections+1] = q(d,name) end
    selections[#selections+1] = lit(d,v.output_name).." AS "..q(d,name_column)
    if out.name_label then
      selections[#selections+1] = lit(d,v.label or "").." AS "..q(d,out.name_label)
    end
    for _,item in ipairs(spec.id_domain) do
      -- MAX is safe only when prior validation proves at most one qualifying
      -- observation per BY+ID or LET ranking has selected precisely one.
      selections[#selections+1] = "MAX(CASE WHEN "..id_sql.." = "..lit(d,item.value)
        .." THEN "..q(d,identifier(v)).." ELSE NULL END) AS "..q(d,item.column_name)
    end
    local where = spec.duplicate_resolution=="last"
      and (" WHERE "..q(d,"__transpose_rn").." = 1") or ""
    local group = #by > 0 and (" GROUP BY "..join(by)) or ""
    -- A BY group with no rows is naturally absent. No-BY requires a nonempty
    -- source to produce PROC TRANSPOSE output; validation handles empty inputs.
    union[#union+1] = "SELECT "..join(selections).." FROM "..working..where..group
  end
  local body = join(union, "\nUNION ALL\n")
  if #ctes>0 then body = "WITH "..join(ctes, ",\n").."\n"..body end
  return body
end

function M.emit_native_pivot(spec, ctx)
  local d = ctx.dialect
  if not (spec.native_pivot_validated==true and d.supports_native_pivot==true
          and type(d.emit_transpose_pivot)=="function") then
    return nil, diagnostic("DIA-TRN-002",
      "No independently validated native PROC TRANSPOSE pivot strategy", spec.span)
  end
  return d.emit_transpose_pivot(spec,ctx)
end

function M.emit(spec, ctx)
  local diagnostics = check(spec,ctx)
  local bundle = {statements={}, sql=nil, output_schema=nil, authoritative=false}
  if #diagnostics>0 then return bundle, diagnostics end
  local sql
  if ctx.prefer_native_pivot then
    sql = M.emit_native_pivot(spec,ctx)
  end
  if not sql then sql = M.emit_conditional_aggregate(spec,ctx) end
  bundle.sql = sql
  bundle.statements = {{sql=sql, kind="query"}}
  bundle.output_schema = {by={}, name_column=(spec.output and spec.output.name_column) or "_NAME_", columns={}}
  for _,b in ipairs(spec.by) do bundle.output_schema.by[#bundle.output_schema.by+1] = identifier(b) end
  for _,v in ipairs(spec.id_domain) do
    bundle.output_schema.columns[#bundle.output_schema.columns+1] = v.column_name
  end
  bundle.authoritative = true
  return bundle, diagnostics
end

--- Emit the validated Spark subset using Columns and a fixed ID schema.
function M.dataframe(spec,ctx,schema)
  local py=require('sas2pyspark.transpilers.python')
  local literal,call=py.literal,py.call
  local function col(name) return 'F.col('..literal(name)..')' end
  local function input(name) return col(q(ctx.dialect,name)) end
  local function alias(value,name) return value..'.alias('..literal(name)..')' end
  local function text(value) return 'F.coalesce('..value..', F.lit(""))' end
  local function key(name,kind)
    local value=input(name)
    if kind=='character' then return 'F.rtrim('..text(value)..')' end
    return value
  end
  local function id_value(value)
    if type(value)=='string' then return literal(value,true) end
    local number=('%.17g'):format(value)
    return number:find('[.eE]') and number or number..'.0'
  end

  local groups,inputs,vars,order,domain={},{},{},{},{}
  for i,by in ipairs(spec.by) do
    local name='key_'..i
    groups[i]=col(name)
    inputs[i]=alias(key(by.name,by.type.kind),name)
  end
  inputs[#inputs+1]=alias(key(spec.id.name,spec.id.type.kind),'pivot_id')
  for i,var in ipairs(spec.vars) do
    local name='value_'..i
    vars[i]=alias(input(var.name),name)
  end
  inputs[#inputs+1]=alias(call('F.struct',vars),'observation')
  for i,term in ipairs(spec.order and spec.order.parts or {}) do
    local name='order_'..i
    local value=input(term.name)
    if term.type.kind=='character' then
      value='F.rpad('..text(value)..', '..term.type.length..', " ")'
    end
    inputs[#inputs+1]=alias(value,name)
    order[i]=col(name)..(term.descending and '.asc_nulls_first()' or '.desc_nulls_last()')
  end
  local source=py.input(ctx,table.concat(spec.source.parts,'.'),source_sql(ctx.dialect,spec.source))
  local lines={'rows = '..source,'rows = '..call('rows.select',inputs)}
  local id=col('pivot_id')
  for i,entry in ipairs(spec.id_domain) do domain[i]=id_value(entry.value) end
  local missing=spec.id.type.kind=='character' and id..' == ""' or id..'.isNull()'
  lines[#lines+1]='rows = rows.filter(F.when('..missing..', False)\n'..
    '    .when('..call(id..'.isin',domain)..', True)\n'..
    '    .otherwise(F.raise_error(F.lit("Unexpected PROC TRANSPOSE ID")).cast("boolean")))'
  if #order>0 then
    local partition={table.unpack(groups)}
    partition[#partition+1]=id
    lines[#lines+1]='last_observation = '..call('Window.partitionBy',partition)..'.orderBy('..join(order)..')'
    lines[#lines+1]='rows = rows.withColumn("observation_rank", F.row_number().over(last_observation))\n'..
      'rows = rows.filter(F.col("observation_rank") == 1)'
  end

  -- Aggregate one observation struct per ID, then expand the VAR rows.
  local aggregates,duplicates={},{},{}
  for i,value in ipairs(domain) do
    local match=id..' == '..value
    aggregates[#aggregates+1]=alias('F.max(F.when('..match..', F.col("observation")))','cell_'..i)
    if spec.check_unique then
      local count='count_'..i
      aggregates[#aggregates+1]=alias('F.count(F.when('..match..', 1))',count)
      duplicates[i]='('..col(count)..' > 1)'
    end
  end
  -- A constant grouping key also gives zero rows for an empty no-BY input.
  local grouped=call('rows.groupBy',#groups>0 and groups or {'F.lit(1)'})
  lines[#lines+1]='wide = '..call(grouped..'.agg',aggregates)
  if #duplicates>0 then
    lines[#lines+1]='wide = wide.filter(F.when(\n    '..join(duplicates,' |\n    ')..',\n'..
      '    F.raise_error(F.lit("Duplicate PROC TRANSPOSE ID")).cast("boolean"),\n).otherwise(True))'
  end
  local expanded={}
  for i,var in ipairs(spec.vars) do
    local fields={alias('F.lit('..literal(var.output_name)..')','var_name')}
    for j in ipairs(domain) do
      fields[j+1]=alias(col('cell_'..j..'.value_'..i),'value_'..j)
    end
    expanded[i]=call('F.struct',fields)
  end
  lines[#lines+1]='long_rows = '..call('wide.withColumn',{
    literal('variable'),call('F.explode',{call('F.array',expanded)})})
  local fields={}
  for i,by in ipairs(spec.by) do
    local value=groups[i]
    if by.type.kind=='character' then value='F.rpad('..value..', '..by.type.length..', " ")' end
    fields[i]=value
  end
  fields[#fields+1]=col('variable.var_name')
  for i in ipairs(domain) do
    local value=col('variable.value_'..i)
    if spec.result_type.kind=='character' then
      value='F.coalesce('..value..', F.lit('..literal(string.rep(' ',spec.result_type.length))..'))'
    end
    fields[#fields+1]=value
  end
  for i,value in ipairs(fields) do
    local output=schema.columns[i]
    fields[i]=alias(value..'.cast('..literal(output.spark_type:lower())..')',output.name)
  end
  lines[#lines+1]='result = '..call('long_rows.select',fields)
  return lines,'result'
end

return M
