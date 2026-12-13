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

--- Serialize the already interpreted SAS records and describe their Spark readers.
local M={}
M.options={
  {'escape','"'},
  {'ignoreLeadingWhiteSpace','false'},
  {'ignoreTrailingWhiteSpace','false'},
  {'mode','FAILFAST'},
}

local function csv_cell(value)
  if type(value)=='string' then return '"'..value:gsub('"','""')..'"' end
  if value~=nil then return ('%.17g'):format(value) end
  return ''
end

function M.build(n,dialect,uri)
  local names,header,fields={},{},{}
  for i,column in ipairs(n.columns) do
    names[i]=column.name
    header[i]=csv_cell(column.name)
    fields[i]=dialect.quote_identifier(column.name)..
      (column.type.kind=='character' and ' STRING' or ' DOUBLE')
  end
  header=table.concat(header,',')
  local lines={header}
  for _,row in ipairs(n.rows) do
    local cells={}
    for i,cell in ipairs(row) do cells[i]=csv_cell(cell.value) end
    lines[#lines+1]=table.concat(cells,',')
  end
  local content=table.concat(lines,'\n')..'\n'
  -- A content-specific name lets recompiles publish new data without
  -- invalidating SQL/Python already referring to earlier CSV files.
  local hash=0xcbf29ce484222325
  for i=1,#content do hash=(hash ~ content:byte(i)) * 0x100000001b3 end
  local name=('datalines-%s-%016x.csv'):format(n.id,hash)
  local path=uri..(uri:sub(-1)=='/' and '' or '/')..name
  return {name=name,content=content,path=path,header=header,names=names,
    schema=table.concat(fields,', '),source_span=n.origin.span}
end

function M.sql_source(artifact,dialect,columns)
  local q=dialect.quote_identifier
  local function literal(text) return dialect.render_literal(text,{kind='character'}) end
  local options={}
  for i,entry in ipairs(M.options) do options[i]=literal(entry[1])..', '..literal(entry[2]) end
  local fields={}
  for i,col in ipairs(columns) do fields[i]=q('record')..'.'..q(artifact.names[i])..' AS '..q(col.alias) end
  -- Parse one physical CSV record at a time. No temporary catalog objects
  -- are needed, and the generated ordinal supplies order independently.
  return 'SELECT '..table.concat(fields,', ')..'\nFROM (\nSELECT FROM_CSV('..q('value')..
    ', '..literal(artifact.schema)..', MAP('..table.concat(options,', ')..')) AS '..q('record')..
    '\nFROM text.'..q(artifact.path)..'\nWHERE '..q('value')..' <> '..literal(artifact.header)..'\n) AS '..q('csv_rows')
end

return M
