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

local lpeg = require('lpeg')
local P, S, C, Cp, Cs, Ct = lpeg.P, lpeg.S, lpeg.C, lpeg.Cp, lpeg.Cs, lpeg.Ct

local quoted = P('"') * Cs(((P('""') / '"') + (1 - P('"')))^0) * P('"')
local field = quoted + C((1 - S(',"\r\n'))^0)
local newline = P('\r\n') + S('\r\n')
local record = Ct(field * (P(',') * field)^0) * (newline + -P(1)) * Cp()

local required = {'libname', 'memname', 'name', 'type', 'length', 'varnum'}
local storage_types = {
  ['1']='numeric', ['2']='character',
  numeric='numeric', character='character', bigint='numeric',
  date='numeric', datetime='numeric', time='numeric',
}

local function trim(value)
  return value:match('^%s*(.-)%s*$')
end

local function optional(value)
  value = trim(value or '')
  if value ~= '' and value ~= '.' then return value end
end

local function positive_integer(value)
  if value:match('^%d+$') then
    local integer = math.tointeger(tonumber(value))
    if integer and integer > 0 then return integer end
  end
end

local function records(source,path,required_fields)
  local line,offset,header,width=1,1
  local function next_row()
    while offset<=#source do
      local row_line=line
      local function fail(message) error(('%s:%d: %s'):format(path,row_line,message),0) end
      local values,after=record:match(source,offset)
      if not values then fail('Malformed CSV record') end
      local _,breaks=source:sub(offset,after-1):gsub('\r\n','\n'):gsub('[\r\n]','')
      line,offset=line+breaks,after
      if #values>1 or trim(values[1])~='' then
        if not header then
          header,width={},#values
          for i,value in ipairs(values) do
            local key=trim(value):lower()
            if key=='' then fail('Empty header name') end
            if header[key] then fail('Duplicate header '..key) end
            header[key]=i
          end
          for _,key in ipairs(required_fields) do
            if not header[key] then fail('Missing required header '..key) end
          end
        else
          if #values~=width then fail(('Expected %d CSV fields, got %d'):format(width,#values)) end
          local row={}
          for key,i in pairs(header) do row[key]=values[i] end
          return row,fail
        end
      end
    end
    if not header then error(('%s:%d: Expected a CSV header'):format(path,line),0) end
  end
  return next_row
end

local function parse(source, path)
  local groups = {}
  for row,fail in records(source,path,required) do
    local libname,memname,name=row.libname,row.memname,row.name
    if trim(libname)=='' or trim(memname)=='' or libname:find('[%.%z]') or memname:find('[%.%z]') then
      fail('Expected LIBNAME and MEMNAME without embedded dots or NUL bytes')
    end
    if trim(name)=='' or name:find('%z') then fail('Invalid column NAME') end
    local declared_type=trim(row.type):lower()
    local storage=storage_types[declared_type]
    if not storage then fail(('Unknown TYPE %q for %s'):format(declared_type,name)) end
    local varnum=positive_integer(trim(row.varnum))
    if not varnum then fail('VARNUM must be a positive integer for '..name) end
    local raw_length=optional(row.length)
    local length=raw_length and positive_integer(raw_length)
    if not length and (raw_length or storage=='character') then
      fail('LENGTH must be a positive integer for '..name)
    end
    local dataset=(libname..'.'..memname):lower()
    local group=groups[dataset]
    if not group then
      group={columns={},names={},positions={}}
      groups[dataset]=group
    end
    local key=name:lower()
    if group.names[key] then fail('Duplicate column '..name..' for '..dataset) end
    if group.positions[varnum] then fail('Duplicate VARNUM '..varnum..' for '..dataset) end
    group.names[key],group.positions[varnum]=true,true
    local nullable
    if trim(row.nullable or ''):lower()=='false' then nullable=false end
    group.columns[#group.columns+1]={
      nullable=nullable,
      name=name,type=storage,length=length,varnum=varnum,
      semantic_kind=({date='date',datetime='datetime',time='time',bigint='reference_id'})[declared_type],
      label=optional(row.label),format=optional(row.format),informat=optional(row.informat),
    }
  end
  local schemas = {}
  for dataset, group in pairs(groups) do
    table.sort(group.columns, function(a, b) return a.varnum < b.varnum end)
    schemas[dataset] = group.columns
  end
  return schemas
end

return {parse=parse,records=records}
