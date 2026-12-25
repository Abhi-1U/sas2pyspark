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

--- Spark table storage policy. SAS descriptors remain alongside physical types.
local M = {}
local spark_types = {numeric='DOUBLE', character='STRING', boolean='BOOLEAN'}
local temporal_units = {
  date={unit='days', epoch='1960-01-01'},
  datetime={unit='seconds', epoch='1960-01-01T00:00:00'},
  time={unit='seconds', epoch='midnight'},
}
local format_kinds = {
  DATE='date', DDMMYY='date', MMDDYY='date', YYMMDD='date', YYMMDDN='date',
  WORDDATE='date', WEEKDATE='date', JULIAN='date', MONYY='date', ANYDTDTE='date',
  E8601DA='date', B8601DA='date', DATETIME='datetime', DATEAMPM='datetime',
  E8601DT='datetime', B8601DT='datetime', TIME='time', TIMEAMPM='time',
  HHMM='time', TOD='time', E8601TM='time', B8601TM='time',
}

local registry=require('sas2pyspark.dialects.format_registry')
local function format_kind(format,fidelity)
  if type(format)~='string' then return end
  -- Metadata CSVs may carry a format name without the SAS source terminator.
  local upper=format:upper()
  local name=upper:match('^(.-)%d*%.%d*$') or upper:match('^(.-)%d*$')
  local def=name and registry[name]
  if def and def.dates and (not def.idiomatic or fidelity=='idiomatic') then return 'date' end
  return name and format_kinds[name]
end

-- SAS stores digests as character variables, but Spark must compare raw bytes.
function M.is_text(typ)
  return typ.kind=='character' and typ.semantic_kind~='digest'
end

function M.temporal_kind(kind,attributes,fidelity)
  return kind or format_kind(attributes.format,fidelity) or format_kind(attributes.informat,fidelity)
end

function M.map_column(column,fidelity)
  local sas={type=column.type,length=column.length,label=column.label,format=column.format,informat=column.informat}
  if column.type=='numeric' and column.semantic_kind~='reference_id' then
    local kind=M.temporal_kind(column.semantic_kind,column,fidelity)
    local units=temporal_units[kind]
    if units then
      sas.temporal={kind=kind,unit=units.unit,epoch=units.epoch}
    end
  end
  local physical=column.semantic_kind=='reference_id' and 'BIGINT'
    or column.semantic_kind=='digest' and 'BINARY' or assert(spark_types[column.type])
  return {name=column.name,position=column.varnum,spark_type=physical,sas=sas}
end

-- The default lazy Delta writer exposes dates only in permanent tables.
-- Native mode also types timestamps and temporary frames.
function M.delta_manifest(manifest,native,ntz)
  local result={version=manifest.version,dialect=manifest.dialect,tables={}}
  for i,output in ipairs(manifest.tables) do
    local parts=output.name_parts
    local library=#parts>1 and parts[#parts-1]:lower() or 'work'
    local permanent=library~='work' and library~='temp'
    local columns={}
    for j,field in ipairs(output.columns) do
      local temporal=field.sas.temporal
      if temporal and ((native or permanent) and temporal.kind=='date' or native and temporal.kind=='datetime') then
        local physical=temporal.kind=='date' and 'DATE' or ntz and 'TIMESTAMP_NTZ' or 'TIMESTAMP'
        columns[j]={name=field.name,position=field.position,spark_type=physical,sas=field.sas}
      else
        columns[j]=field
      end
    end
    result.tables[i]={name_parts=parts,columns=columns}
  end
  return result
end

function M.field(dialect,value,column)
  return 'CAST('..value..' AS '..column.spark_type..') AS '..dialect.quote_identifier(column.name)
end

function M.bind(dialect,outputs,clean,fidelity)
  local tables,projections,descriptors={},{},{}
  local quote=dialect.quote_identifier
  for _,output in ipairs(outputs) do
    local name,columns,fields,parts={},{},{},{}
    for part in output.name:gmatch('[^.]+') do
      name[#name+1]=quote(part)
      parts[#parts+1]=part
    end
    for i,column in ipairs(output.columns) do
      local mapped=M.map_column(column,fidelity)
      columns[i]=mapped
      fields[i]=M.field(dialect,'`__sas_output`.'..quote(mapped.name),mapped)
    end
    tables[#tables+1]={name_parts=parts,columns=columns}
    local target=table.concat(name,'.')
    projections[target]=table.concat(fields,', ')
    descriptors[target]=columns
  end
  local adapter={}
  for key,value in pairs(dialect) do adapter[key]=value end
  local function wrap(create)
    return function(target,query,...)
      local fields=assert(projections[target],'No Spark output schema for '..target)
      return create(target,'SELECT '..fields..'\nFROM (\n'..query..'\n) AS `__sas_output`',...)
    end
  end
  adapter.create_table_as=wrap(dialect.create_table_as)
  if dialect.replace_table_as then adapter.replace_table_as=wrap(dialect.replace_table_as) end
  if clean then
    adapter.project_output_field=function(target,i,name,expression)
      local column=assert(descriptors[target] and descriptors[target][i],'Missing Spark output column')
      assert(column.name==name,'Spark output projection differs from its descriptor')
      return M.field(dialect,expression,column)
    end
    adapter.create_projected_table_as=dialect.create_table_as
    adapter.replace_projected_table_as=dialect.replace_table_as
  end
  return adapter,tables
end

return M
