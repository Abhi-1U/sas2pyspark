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

--- Spark SQL 3.5, as executed by SparkSession.sql.
local Base = require('sas2pyspark.dialects.base')
local Spark = Base.extend('pyspark')

function Spark.new(opts)
  local self=setmetatable(Base.new({
    name='pyspark', identifier_quote='`',
    capabilities={full_outer_join=true, nulls_first_last=true,
      ctas_form='create_table_as', pagination='limit_offset', limit_top='limit',
      sql_nulls_order='low'},
  }), Spark)
  self.provider=opts and opts.spark_table_provider=='iceberg' and 'ICEBERG' or 'PARQUET'
  return self
end

function Spark:render_type(t)
  if t.semantic_kind=='reference_id' then return 'BIGINT' end
  if t.semantic_kind=='digest' then return 'BINARY' end
  local kind=t.kind
  if kind=='character' or kind=='varchar' or kind=='text' then return 'STRING' end
  if kind=='numeric' or kind=='double' or kind=='float' or kind=='time' then return 'DOUBLE' end
  if kind=='boolean' then return 'BOOLEAN' end
  if kind=='datetime' or kind=='timestamp' then return 'TIMESTAMP_NTZ' end
  return Base.render_type(self,t)
end

function Spark:string_literal(value)
  if type(value)~='string' or value:find('\0',1,true) then
    return nil,Base.diagnostic('DIA-002','string_literal','Expected string without NUL')
  end
  local function quoted(text)
    return "'"..text:gsub('[\\\']', function(ch) return '\\'..ch end).."'"
  end
  local first=value:find('${',1,true)
  if not first then return quoted(value) end
  -- Spark expands ${...} before parsing SQL, including inside quotes.
  local parts,start={},1
  repeat
    if first>start then parts[#parts+1]=quoted(value:sub(start,first-1)) end
    parts[#parts+1]='CHR(36)'
    start=first+1
    first=value:find('${',start,true)
  until not first
  parts[#parts+1]=quoted(value:sub(start))
  return 'CONCAT('..table.concat(parts,', ')..')'
end

function Spark:ctas(target, query)
  if type(target)~='string' or not target:match('%S') or
      type(query)~='string' or not query:match('%S') then
    return nil,Base.diagnostic('DIA-002','ctas','Expected rendered target and query')
  end
  return {'CREATE TABLE '..target..' USING '..self.provider..' AS\n'..query..';'}
end

function Spark:limit_clause(n,offset)
  local function valid(value)
    return type(value)=='number' and value>=0 and value<math.huge and value%1==0
  end
  if not valid(n) or offset~=nil and not valid(offset) then
    return nil,Base.diagnostic('DIA-002','limit_clause','Expected nonnegative integer limit and offset')
  end
  return ('LIMIT %d'):format(n)..(offset and (' OFFSET %d'):format(offset) or '')
end

function Spark:render_numeric_literal(value)
  -- D forces a Spark DOUBLE even for large integral or scientific literals.
  local short=tostring(value)
  return (tonumber(short)==value and short or string.format('%.17g',value))..'D'
end

function Spark:render_sas_comparison(a,b,op,node)
  if op=='=' then return '('..a..' <=> '..b..')' end
  if op=='<>' then return '(NOT ('..a..' <=> '..b..'))' end
  local left,right=node and node.left,node and node.right
  if op=='>' or op=='>=' then
    a,b,left,right,op=b,a,right,left,op=='>' and '<' or '<='
  end
  local comparison=a..' '..op..' '..b
  local fallback=a..' IS NULL'
  if left and left.kind and left.kind:lower()=='literal' then fallback='FALSE'
  elseif op=='<' and not (right and right.kind and right.kind:lower()=='literal') then
    fallback=fallback..' AND '..b..' IS NOT NULL'
  end
  return 'COALESCE('..comparison..', '..fallback..')'
end

return Spark
