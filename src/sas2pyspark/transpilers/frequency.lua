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

--- PROC FREQ projections over observed cell counts. The last two keys
--- identify rows and columns. All preceding dimensions identify strata.
local M={}
local is_text=require('sas2pyspark.dialects.spark_output').is_text

local function partition(keys,n,extra)
  local parts={table.unpack(keys,1,n)}
  if extra then parts[#parts+1]=keys[extra] end
  return #parts>0 and 'PARTITION BY '..table.concat(parts,', ') or ''
end

local function total(keys,n,extra)
  return 'SUM(eligible) OVER ('..partition(keys,n,extra)..')'
end

local function expected(keys,n)
  return 'TRY_DIVIDE('..total(keys,n-1)..' * 1D * '..total(keys,n-2,n)..', '..total(keys,n-2)..')'
end

local function pearson(plan,base,keys,fields)
  local n=#keys
  local one=#plan.dims==1
  local strata=one and n-1 or n-2
  local window=' OVER ('..partition(keys,strata)..')'
  local denominator=total(keys,strata)
  local e=one and 'TRY_DIVIDE('..denominator..', COUNT(eligible)'..window..')' or expected(keys,n)
  local cells='SELECT *, '..e..' AS expected, '..denominator..' AS sample_size\nFROM ('..base..') AS valid_cells'..
    '\nWHERE eligible IS NOT NULL'..(plan.weight and ' AND min_weight >= 0' or '')
  local function degrees(i)
    -- STRUCT makes a null level count as a real category under MISSING.
    return '(COUNT(DISTINCT STRUCT('..keys[i]..')) - 1D)'
  end
  local dof=one and degrees(n) or degrees(n-1)..' * '..degrees(n)
  local outputs={table.unpack(keys,1,strata)}
  outputs[#outputs+1]='MAX(sample_size) AS size_n'
  outputs[#outputs+1]='MAX(missing_count) AS size_missing'
  outputs[#outputs+1]=dof..' AS degrees'
  -- Empty cells contribute their expected counts. Compute this difference
  -- from the total rather than materializing a product of category levels.
  outputs[#outputs+1]='SUM(TRY_DIVIDE(POWER(eligible - expected, 2), expected))'..
    ' + GREATEST(0D, MAX(sample_size) - SUM(expected)) AS statistic'
  local summary='SELECT '..table.concat(outputs,', ')..'\nFROM ('..cells..') AS expected_cells'
  if strata>0 then summary=summary..'\nGROUP BY '..table.concat(keys,', ',1,strata) end
  fields[#fields+1]='CAST(size_n AS DOUBLE) AS N'
  fields[#fields+1]='CAST(size_missing AS DOUBLE) AS NMISS'
  fields[#fields+1]='CASE WHEN degrees > 0 THEN statistic END AS _PCHI_'
  fields[#fields+1]='CASE WHEN degrees > 0 THEN degrees END AS DF_PCHI'
  -- Spark includes Apache Commons Math. Use its upper incomplete gamma
  -- ratio to preserve small tail probabilities, with no Python package.
  fields[#fields+1]="CASE WHEN degrees > 0 THEN CAST(java_method('org.apache.commons.math3.special.Gamma', "..
    "'regularizedGammaQ', degrees * 0.5D, statistic * 0.5D) AS DOUBLE) END AS P_PCHI"
  return 'SELECT '..table.concat(fields,', ')..'\nFROM ('..summary..') AS pearson\nWHERE size_n > 0'
end

function M.project(d,plan,grouped,output_group)
  local q=d.quote_identifier
  local keys,fields,sort,aux={},{},{},{}
  local b,n=#plan.by,#plan.by+#plan.dims
  for i=1,n do keys[i]=q('k'..i) end
  local by=partition(keys,b)
  local valid=plan.include_missing and 'f' or 'CASE WHEN '..keys[n]..' IS NOT NULL THEN f END'
  aux[1]=valid..' AS eligible'
  if plan.weight then aux[#aux+1]='MIN(smallest_weight) OVER ('..by..') AS min_weight' end
  if plan.statistics then
    local incomplete=plan.include_missing and '0D' or 'CASE WHEN '..keys[n]..' IS NULL THEN f ELSE 0D END'
    aux[#aux+1]='SUM('..incomplete..') OVER ('..partition(keys,math.max(b,n-2))..') AS missing_count'
  end
  local function calculated(expr,name)
    if plan.weight then expr='CASE WHEN min_weight >= 0 THEN '..expr..' END' end
    fields[#fields+1]=expr..' AS '..q(name)
  end
  local function pct(denominator,name)
    calculated('TRY_DIVIDE(eligible * 100D, '..denominator..')',name)
  end
  for i,col in ipairs(plan.by) do
    fields[#fields+1]=output_group(d,keys[i],col)
    sort[#sort+1]=keys[i]..(plan.descending[i] and ' DESC NULLS LAST' or ' ASC NULLS FIRST')
  end
  local levels={}
  for i,col in ipairs(plan.dims) do
    local index=b+i
    local id=keys[index]
    if not plan.statistics or index<=n-2 then fields[#fields+1]=output_group(d,id,col) end
    if plan.frequency_order and not plan.statistics then
      local missing=id..' IS NULL'..(is_text(col.type) and ' OR '..id.." = ''" or '')
      levels[#levels+1]='CASE WHEN '..missing..' THEN 0 ELSE 1 END'
      local margin='margin'..index
      aux[#aux+1]='SUM(f) OVER ('..partition(keys,b,index)..') AS '..margin
      levels[#levels+1]=margin..' DESC'
    end
    levels[#levels+1]=id..' ASC NULLS FIRST'
  end
  local base='SELECT *, '..table.concat(aux,', ')..'\nFROM ('..grouped..') AS cells'
  if plan.statistics then return pearson(plan,base,keys,fields) end
  fields[#fields+1]='CAST(f AS DOUBLE) AS '..q('COUNT')
  pct(total(keys,b),'PERCENT')
  if plan.outexpect then
    calculated('CASE WHEN eligible IS NOT NULL THEN '..expected(keys,n)..' END','EXPECTED')
  end
  if plan.outpct then
    pct(total(keys,n-2),'PCT_TABL')
    pct(total(keys,n-1),'PCT_ROW')
    pct(total(keys,n-2,n),'PCT_COL')
  end
  if plan.outcum then
    local cumulative='SUM(eligible) OVER ('..by..' ORDER BY '..table.concat(levels,', ')..
      ' ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)'
    fields[#fields+1]='CAST('..cumulative..' AS DOUBLE) AS '..q('CUM_FREQ')
    calculated('TRY_DIVIDE('..cumulative..' * 100D, '..total(keys,b)..')','CUM_PCT')
  end
  for _,term in ipairs(levels) do sort[#sort+1]=term end
  return 'SELECT '..table.concat(fields,', ')..'\nFROM ('..base..') AS counts\nORDER BY '..table.concat(sort,', ')
end

return M
