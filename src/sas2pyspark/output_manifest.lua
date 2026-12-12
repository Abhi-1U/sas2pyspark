--- JSON interchange for the Spark output manifest.
local M = {}

local function quote(value)
  return '"'..value:gsub('[%z\1-\31\\"]',function(ch)
    if ch=='\\' or ch=='"' then return '\\'..ch end
    return ('\\u%04x'):format(ch:byte())
  end)..'"'
end

local function array(items,encode)
  local values={}
  for i,item in ipairs(items) do values[i]=encode(item) end
  return '['..table.concat(values,', ')..']'
end

local function object(fields)
  local pairs_json={}
  for key,value in pairs(fields) do
    pairs_json[#pairs_json+1]=quote(key)..': '..value
  end
  table.sort(pairs_json)
  return '{'..table.concat(pairs_json,', ')..'}'
end

local function encode_column(column)
  local sas=column.sas
  local descriptor={type=quote(sas.type),length=sas.length and tostring(sas.length),
    label=sas.label and quote(sas.label),format=sas.format and quote(sas.format),informat=sas.informat and quote(sas.informat)}
  if sas.temporal then
    descriptor.temporal=object({kind=quote(sas.temporal.kind),unit=quote(sas.temporal.unit),
      epoch=quote(sas.temporal.epoch)})
  end
  return object({name=quote(column.name),position=tostring(column.position),
    spark_type=quote(column.spark_type),sas=object(descriptor)})
end

function M.encode(manifest)
  local tables={}
  for i,output in ipairs(manifest.tables) do
    tables[i]='    '..object({name_parts=array(output.name_parts,quote),
      columns=array(output.columns,encode_column)})
  end
  return ('{\n  "version": %d,\n  "dialect": %s,\n  "tables": [\n%s\n  ]\n}\n'):format(
    manifest.version,quote(manifest.dialect),table.concat(tables,',\n'))
end

return M
