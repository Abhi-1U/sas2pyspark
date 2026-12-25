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

--- Resolve calendar fields before a step overwrites its own input descriptor.
local key=require('sas2pyspark.semantic.symbols').dataset_key
local M={}

function M.ntz(ctx)
  return ctx and ctx.options and ctx.options.spark_timestamp_mode=='ntz'
end

function M.timestamp_type(ctx)
  return M.ntz(ctx) and 'timestamp_ntz' or 'timestamp'
end

function M.fields(output)
  local fields={}
  for _,field in ipairs(output.columns) do
    local unit=field.sas and field.sas.temporal
    if unit and (unit.kind=='date' or unit.kind=='datetime') then fields[field.name]=unit.kind end
  end
  return next(fields) and fields
end

function M.bind(previous,external,outputs,relations)
  local sources={}
  for _,name in pairs(relations) do sources[key(name)]=previous[key(name)] end
  for name,fields in pairs(external or {}) do sources[name]=fields.temporal end
  for _,output in ipairs(outputs or {}) do
    previous[key(table.concat(output.name_parts,'.'))]=M.fields(output)
  end
  return sources
end

-- The runtime inspects only the schema. Physical DATE and TIMESTAMP columns
-- are unchanged on native paths. Older plans expect numeric days/seconds.
function M.adapt(frame,fields,numeric,ntz)
  if not fields then return frame end
  local py=require('sas2pyspark.transpilers.python')
  for _,kind in ipairs{'date','datetime'} do
    local args={}
    for name,unit in pairs(fields) do
      if kind==unit then args[#args+1]=py.literal(name) end
    end
    if #args>0 then
      table.sort(args)
      local adapter=kind=='datetime' and ntz and 'datetime_ntz' or kind
      table.insert(args,1,'SAS.'..adapter..'_frame')
      if numeric then args[#args+1]='numeric=True' end
      frame=py.call(frame..'.transform',args)
    end
  end
  return frame
end

function M.output(frame,tables,name,ntz)
  for _,target in ipairs(tables or {}) do
    if key(table.concat(target.name_parts,'.'))==key(name) then
      return M.adapt(frame,M.fields(target),false,ntz)
    end
  end
  return frame
end

return M
