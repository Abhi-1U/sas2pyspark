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

--- Bind the dialect instance methods to the SQL emitters' function interface.
local base = require('sas2pyspark.dialects.base')
local arithmetic = require('sas2pyspark.dialects.float_arithmetic')
local character = require('sas2pyspark.dialects.spark_character')
local row_functions = require('sas2pyspark.dialects.spark_row_functions')
local M = {}

local function rounded_steps(quotient)
  -- Follow the documented SAS approximation for near-halfway inputs.
  return 'ROUND('..quotient..' + LEAST(1E-6D, '..quotient..' * 1E-12D), 0)'
end

local function rounded_magnitude(quotient,unit,reciprocal,integer,multiple)
  multiple=multiple or rounded_steps(quotient)
  if not reciprocal then return multiple..' / '..integer end
  -- For reciprocal units such as 0.01, divide the integer multiple to
  -- reproduce the binary value of the corresponding decimal literal.
  return 'CASE WHEN '..reciprocal..' BETWEEN 1D AND 9007199254740991D AND ABS('..
    reciprocal..' - '..integer..') <= '..reciprocal..' * 1.7763568394002505E-15D THEN '..
    multiple..' / '..integer..' ELSE '..multiple..' * '..unit..' END'
end

local function signed_round(value,quotient,magnitude)
  -- Beyond 2^53 steps, the unit is smaller than the spacing of adjacent doubles.
  return 'CASE WHEN '..quotient..' >= 9007199254740992D THEN '..value..
    ' ELSE SIGNUM('..value..') * ('..magnitude..') END'
end

local function spark_round(args)
  local value='CAST('..args[1]..' AS DOUBLE)'
  local unit='CAST('..args[2]..' AS DOUBLE)'
  local quotient='TRY_DIVIDE(ABS('..value..'), '..unit..')'
  local reciprocal='TRY_DIVIDE(1D, '..unit..')'
  local result=rounded_magnitude(quotient,unit,reciprocal,'ROUND('..reciprocal..', 0)')
  return 'CASE WHEN '..unit..' > 0D THEN '..signed_round(value,quotient,result)..' END'
end

local function clean_spark_round(args,reciprocal_literal,bind_steps)
  -- An array with one element introduces a local name without filtering
  -- missing inputs or moving the evaluation across a query boundary.
  local function local_value(name,value,body)
    return 'ELEMENT_AT(TRANSFORM(ARRAY('..value..'), '..name..' -> '..body..'), 1)'
  end
  local quotient='scaled_value'
  if reciprocal_literal then
    local scaled='TRY_DIVIDE(ABS(round_value), CAST('..args[2]..' AS DOUBLE))'
    return local_value('round_value','CAST('..args[1]..' AS DOUBLE)',
      local_value(quotient,scaled,
        signed_round('round_value',quotient,rounded_magnitude(quotient,nil,nil,reciprocal_literal))))
  end
  local body
  if bind_steps then
    -- Bind independent values together to keep the Spark lambda analysis shallow.
    local scaled,reciprocal='round_scale.quotient','round_scale.reciprocal'
    local magnitude=local_value('round_numbers',
      "NAMED_STRUCT('whole_units', ROUND("..reciprocal..", 0), 'steps', "..rounded_steps(scaled)..')',
      rounded_magnitude(scaled,'round_input.unit',reciprocal,'round_numbers.whole_units','round_numbers.steps'))
    body=local_value('round_scale',
      "NAMED_STRUCT('quotient', TRY_DIVIDE(ABS(round_input.value), round_input.unit), "..
      "'reciprocal', TRY_DIVIDE(1D, round_input.unit))",signed_round('round_input.value',scaled,magnitude))
  else
    local magnitude=local_value('units_per_one','TRY_DIVIDE(1D, round_input.unit)',
      local_value('whole_units','ROUND(units_per_one, 0)',
        rounded_magnitude(quotient,'round_input.unit','units_per_one','whole_units')))
    body=local_value(quotient,'TRY_DIVIDE(ABS(round_input.value), round_input.unit)',
      signed_round('round_input.value',quotient,magnitude))
  end
  body='CASE WHEN round_input.unit > 0D THEN '..body..' END'
  return local_value('round_input',
    "NAMED_STRUCT('value', CAST("..args[1].." AS DOUBLE), 'unit', CAST("..args[2]..' AS DOUBLE))',body)
end

function M.resolve(name,context)
  local key=name:lower()
  local options
  if (key=='spark' or key=='pyspark') and context and context.options then
    options=context.options
  end
  local d, issue = base.create(key,options)
  if not d then return nil,{issue} end
  local function cast(sql,typ)
    local reference = d.name=='pyspark' and typ.semantic_kind=='reference_id'
    local dbtype = d:render_type(typ.kind=='numeric' and not reference and {kind='double'} or typ)
    if dbtype then return d:cast(sql,dbtype) end
  end
  local function cast_double(sql) return cast(sql,{kind='numeric'}) end
  local adapter={
    name=d.name,
    quote_identifier=function(id) return d:quote_ident(id) end,
    render_cast=cast,
    render_literal=function(value,typ)
      if typ.kind=='character' then
        if d.name=='snowflake' then value=value:gsub('\\','\\\\') end
        local literal=d:string_literal(value)
        if literal and d.name=='sqlserver' then literal='N'..literal end
        return literal
      end
      if typ.kind=='numeric' and type(value)=='number' and math.abs(value)<math.huge then
        if d.name=='pyspark' and typ.semantic_kind=='reference_id' then
          return cast(tostring(math.tointeger(value)),typ)
        end
        if d.render_numeric_literal then return d:render_numeric_literal(value) end
        return cast(string.format('%.17g',value),typ)
      end
    end,
    render_null=function(typ) return cast('NULL',typ) end,
    render_mean_division=function(sum,count)
      return '('..sum..' / NULLIF('..cast(count,{kind='numeric'})..', 0))'
    end,
    render_numeric_truth=function(sql) return '(COALESCE('..sql..', 0) <> 0)' end,
    render_sas_arithmetic=function(op,left,right,node)
      if d.name=='pyspark' or d.name=='postgresql' then
        return arithmetic.render(op,cast_double(left),right,node,cast_double,d.name)
      end
      if op=='/' then right='NULLIF('..right..', 0)' end
      if op=='+' or op=='-' or op=='*' or op=='/' then
        return '('..cast(left,{kind='numeric'})..' '..op..' '..right..')'
      end
    end,
    one_row_select=function(alias) return 'SELECT 1 AS '..alias..(d.name=='oracle' and ' FROM DUAL' or '') end,
    create_table_as=function(target,sql)
      local materialize=d.ctas_quoted or d.ctas
      local statements,err=materialize(d,target,sql)
      if statements and #statements==1 then return statements[1] end
      return nil,err
    end,
  }
  if d.name=='postgresql' then adapter.functions={N=row_functions.functions.N} end
  if d.name=='pyspark' then
    adapter.compact_data_step=true
    adapter.create_staging_table_as=adapter.create_table_as
    if options and options.spark_output_policy=='replace' then
      adapter.replace_table_as=function(target,sql)
        return 'CREATE OR REPLACE TABLE '..target..' USING ICEBERG AS\n'..sql..';'
      end
      adapter.create_table_as=adapter.replace_table_as
    end
    adapter.render_sas_comparison=function(a,b,op,node) return d:render_sas_comparison(a,b,op,node) end
    adapter.render_character_comparison=function(a,b,op,node)
      if node and node.character_mode=='prefix' then return character.prefix_compare(a,b,op) end
      return d:render_sas_comparison("RTRIM(COALESCE("..a..", ''))",
        "RTRIM(COALESCE("..b..", ''))",op)
    end
    adapter.render_like=function(value,pattern,node)
      if node.escape_backslashes then
        pattern="REPLACE(RTRIM(COALESCE("..pattern..", '')), CHR(92), CONCAT(CHR(92), CHR(92)))"
      end
      local escape=node.escape and ' ESCAPE '..d:string_literal(node.escape) or ''
      local op=node.negated and ' NOT LIKE ' or ' LIKE '
      return "(RTRIM(COALESCE("..value..", ''))"..op..pattern..escape..')'
    end
    adapter.finite_summary=row_functions.finite_summary
    adapter.render_partitioned_summary=function(fn,arg,partition,distinct)
      local over=' OVER ('..(#partition>0 and 'PARTITION BY '..table.concat(partition,', ') or '')..')'
      if distinct and fn=='COUNT' then return 'SIZE(COLLECT_SET('..arg..')'..over..')' end
      if distinct and (fn=='SUM' or fn=='AVG') then
        local values='COLLECT_SET(CAST('..arg..' AS DOUBLE))'..over
        local sum='AGGREGATE('..values..', CAST(NULL AS DOUBLE), (s, v) -> COALESCE(s, 0D) + v)'
        return fn=='SUM' and sum or 'TRY_DIVIDE('..sum..', SIZE('..values..'))'
      end
      if distinct and (fn=='STDDEV_SAMP' or fn=='VAR_SAMP') then
        local values='COLLECT_SET(CAST('..arg..' AS DOUBLE))'..over
        local delta='(x - s.avg)'
        local count='(s.n + 1)'
        local mean='(s.avg + '..delta..' / '..count..')'
        local finish='CASE WHEN s.n > 1 THEN s.m2 / (s.n - 1) END'
        if fn=='STDDEV_SAMP' then finish='SQRT('..finish..')' end
        return 'AGGREGATE('..values..", NAMED_STRUCT('n', 0, 'avg', 0D, 'm2', 0D),"..
          " (s, x) -> NAMED_STRUCT('n', "..count..", 'avg', "..mean..", 'm2', s.m2 + "..
          delta..' * (x - '..mean..')), s -> '..finish..')'
      end
      if distinct and fn=='MEDIAN' then
        local values='ARRAY_SORT(COLLECT_SET(CAST('..arg..' AS DOUBLE))'..over..')'
        return 'AGGREGATE(ARRAY('..values..'), CAST(NULL AS DOUBLE), (s, xs) -> '..
          'CASE WHEN SIZE(xs) % 2 = 1 THEN GET(xs, CAST(FLOOR(SIZE(xs) / 2) AS INT)) ELSE '..
          'GET(xs, CAST(FLOOR(SIZE(xs) / 2) AS INT)) / 2D + '..
          'GET(xs, CAST(FLOOR((SIZE(xs) - 1) / 2) AS INT)) / 2D END)'
      end
      return fn..'('..arg..')'..over
    end
    local is_text=require('sas2pyspark.dialects.spark_output').is_text
    adapter.render_partition_key=function(sql,typ)
      if is_text(typ) then return "RTRIM(COALESCE("..sql..", ''))" end
      return sql
    end
    adapter.render_limit=function(query,n)
      local limit=d:limit_clause(n)
      return limit and query..'\n'..limit
    end
    adapter.functions={}
    adapter.functions.SAS_BOUND_VALUE=function(_,node) return ':'..node.parameter end
    adapter.functions.SAS_RUNTIME_NUMBER=function(_,node)
      return ':__sas_macro_'..tostring(math.tointeger(node.args[1].value))
    end
    adapter.functions.SAS_RUNTIME_IN=function(args,node)
      local value=args[1]
      if (node.args[1].type or node.args[1].value_type).kind=='character' then
        value="RTRIM(COALESCE("..value..", ''))"
      end
      local id=tostring(math.tointeger(node.args[2].value))
      return 'EXISTS(:__sas_macro_'..id..', __sas_item -> __sas_item <=> '..value..')'
    end
    for name,render in pairs(require('sas2pyspark.dialects.spark_temporal').functions) do
      adapter.functions[name]=render
    end
    for name,render in pairs(require('sas2pyspark.dialects.spark_character').functions) do
      adapter.functions[name]=render
    end
    if key=='pyspark' then
      adapter.runtime_functions={}
      adapter.runtime_patterns={index={}}
      require('sas2pyspark.dialects.spark_runtime').bind(adapter.functions,adapter.runtime_functions,adapter.runtime_patterns)
    end
    for name,render in pairs(require('sas2pyspark.dialects.spark_native')) do
      if key=='pyspark' or name~='SUBSTR' then adapter.functions[name]=render end
    end
    for name,render in pairs(require('sas2pyspark.dialects.spark_numeric').functions) do
      adapter.functions[name]=render
    end
    for name,render in pairs(row_functions.functions) do
      adapter.functions[name]=render
    end
    for name,render in pairs(require('sas2pyspark.dialects.spark_formats').functions) do
      adapter.functions[name]=render
    end
    adapter.functions.SAS_SELECT_UNMATCHED=function()
      return "CAST(RAISE_ERROR('SAS SELECT has no matching WHEN and no OTHERWISE') AS DOUBLE)"
    end
    adapter.functions.SAS_ARRAY_INDEX=function(args,node)
      local bounds=node.resolved_signature
      local low=bounds.lower>0 and ' >= '..bounds.lower or ' > '..(bounds.lower-1)
      local high=bounds.upper<0 and ' <= '..bounds.upper or ' < '..(bounds.upper+1)
      local position='CAST(sas_subscript AS BIGINT)'
      if bounds.lower~=1 then position=position..' - ('..bounds.lower..') + 1' end
      return 'ELEMENT_AT(TRANSFORM(ARRAY('..args[1]..'), sas_subscript -> CASE WHEN sas_subscript'..
        low..' AND sas_subscript'..high..' THEN CAST('..position.." AS INT) ELSE "..
        "CAST(RAISE_ERROR('SAS array subscript out of range') AS INT) END), 1)"
    end
    adapter.functions.SAS_ARRAY_GET=function(args,node)
      local values={}
      for i=2,#args do
        values[#values+1]=node.type.kind=='numeric' and 'CAST('..args[i]..' AS DOUBLE)' or args[i]
      end
      return 'ELEMENT_AT(ARRAY('..table.concat(values,', ')..'), CAST('..args[1]..' AS INT))'
    end
    adapter.functions.ROUND=function(args,node)
      local scale
      local unit=node.args and node.args[2]
      if options and options.spark_code_style=='clean' and unit and
          unit.kind:lower()=='literal' and type(unit.value)=='number' and unit.value>0 then
        local inverse=1.0/unit.value
        if inverse>=1 and inverse<=9007199254740991 and inverse%1==0 then
          scale=d:render_numeric_literal(inverse)
        end
        return clean_spark_round(args,scale,true)
      end
      if unit and unit.function_id=='SAS_BOUND_VALUE' then
        return clean_spark_round(args,nil,options and options.spark_code_style=='clean')
      end
      return spark_round(args)
    end
    adapter.functions.INT=function(args)
      local value='CAST('..args[1]..' AS DOUBLE)'
      local magnitude='ABS('..value..')'
      local ceiling='CEIL('..magnitude..')'
      -- All representable doubles at or above 2^52 are already integral.
      -- Working on the magnitude applies the SAS fuzz equally to both signs.
      return 'CASE WHEN '..magnitude..' >= 4503599627370496D THEN '..value..
        ' ELSE SIGNUM('..value..') * (CASE WHEN '..ceiling..' - '..magnitude..' <= 1E-12D THEN '..
        ceiling..' ELSE FLOOR('..magnitude..') END) END'
    end
  end
  return adapter,{}
end
return M
