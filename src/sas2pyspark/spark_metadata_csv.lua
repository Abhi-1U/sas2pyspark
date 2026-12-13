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

--- Read the CLI's declarations for order-sensitive Spark programs.
local rows=require('sas2pyspark.schema_csv').records
local symbols=require('sas2pyspark.semantic.symbols')
local M={}

local function trim(s) return s and s:match('^%s*(.-)%s*$') or '' end
local function table_key(s,fail)
  s=trim(s)
  if s=='' or s:find('^%.') or s:find('%.$') or s:find('%.%.') or s:find('%z') then fail('Invalid SAS dataset name') end
  local _,dots=s:gsub('%.','')
  if dots>1 then fail('Expected a member or libref.member') end
  return symbols.dataset_key(s)
end

local function names(text,descending,fail)
  local list={}
  if trim(text)=='' then return list end
  for column in (text..'|'):gmatch('(.-)|') do
    local key=trim(column)
    local desc=descending and key:sub(1,1)=='-'
    if desc then key=trim(key:sub(2)) end
    if key=='' then fail('Empty column in key list') end
    list[#list+1]=desc and {name=key,descending=true} or key
  end
  return list
end

function M.order(source,path)
  local result={}
  for row,fail in rows(source,path,{'dataset'}) do
    local dataset=table_key(row.dataset,fail)
    if result[dataset] then fail('Repeated observation-order dataset '..dataset) end
    local key=trim(row.sequence)
    local synthetic=trim(row.synthetic):lower()
    if synthetic~='' and synthetic~='true' and synthetic~='false' then fail('SYNTHETIC must be true or false') end
    if key=='' and synthetic=='true' then fail('SYNTHETIC requires a SEQUENCE column') end
    result[dataset]={key=key~='' and key or nil,stable=key~='',unique=key~='',source='metadata',
      nonnull=names(row.nonnull,false,fail),
      sorted_by=names(row.sorted_by,true,fail),unique_by=names(row.unique_by,false,fail),synthetic=synthetic=='true'}
  end
  return result
end

function M.transpose(source,path)
  local result={}
  for row,fail in rows(source,path,{'dataset','id','type','value','column_name'}) do
    local dataset=table_key(row.dataset,fail)
    local id=trim(row.id):lower()
    local name=trim(row.column_name)
    if id=='' or name=='' then fail('ID and COLUMN_NAME must be nonempty') end
    local kind=trim(row.type):lower()
    local value=row.value
    if kind=='numeric' then
      value=tonumber(value)
      if not value or math.abs(value)==math.huge then fail('Expected a finite numeric ID value') end
    elseif kind~='character' then fail('TYPE must be numeric or character') end
    result[dataset]=result[dataset] or {}
    local domain=result[dataset][id] or {}
    domain[#domain+1]={value=value,column_name=name}
    result[dataset][id]=domain
  end
  return result
end

return M
