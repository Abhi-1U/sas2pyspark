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

-- Render validated arguments as data. No SAS expressions become Python code.
local py=require('sas2pyspark.transpilers.python')
local M={}
local function literal(value)
  if type(value)=='string' then return py.literal(value) end
  if type(value)=='boolean' then return value and 'True' or 'False' end
  if type(value)=='number' then
    assert(math.abs(value)<math.huge,'Expected a finite number')
    return tostring(value)
  end
  assert(type(value)=='table','Unsupported analytical parameter')
  local entries={}
  if value[1]~=nil or not next(value) then
    for i,item in ipairs(value) do entries[i]=literal(item) end
    return '['..table.concat(entries,', ')..']'
  end
  for k,v in pairs(value) do entries[#entries+1]=py.literal(k)..': '..literal(v) end
  table.sort(entries)
  return '{'..table.concat(entries,', ')..'}'
end

function M.emit(plan,ctx,schema,imports)
  local quote=ctx.dialect.quote_identifier
  local function relation(name)
    local parts={}
    for part in name:gmatch('[^.]+') do parts[#parts+1]=quote(part) end
    return table.concat(parts,'.')
  end
  local function read(name,fields)
    local select={}
    for i,c in ipairs(fields) do
      select[i]=py.literal(quote(c.source_name or c.name)..' AS '..quote(c.name))
    end
    return py.call(py.input(ctx,name,relation(name))..'.selectExpr',select)
  end
  local args={read(plan.source,plan.inputs)}
  if plan.score then args[#args+1]=read(plan.score,plan.score_columns) end
  for _,value in ipairs(plan.args) do args[#args+1]=literal(value) end
  local fn=plan.fn
  assert(fn:match('^[%a_][%w_]*$') and plan.module:match('^%a+$'))
  imports['from sas_runtime.'..plan.module..' import '..fn]=true
  local call=py.call(fn,args)
  if plan.report then return {py.call('queries.append',{call})} end
  local select={}
  for i,c in ipairs(plan.projection) do
    select[i]=py.literal('CAST('..quote(c.source_name)..' AS '..schema.columns[i].spark_type..') AS '..quote(c.name))
  end
  local result=py.call(call..'.selectExpr',select)
  return {py.write(ctx,result,plan.target,relation(plan.target))}
end
return M
