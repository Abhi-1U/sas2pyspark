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

--- Package the final Python job and compiler metadata for the notebook renderer.
local M={}
local location=assert(package.searchpath('sas2pyspark.notebook',package.path))
local cli=(location:match('^(.*[/\\])') or './')..'../../cli/'

-- The payload contains records with string keys and dense lists. Empty
-- collections (in particular jobs without diagnostics) are always lists.
local function json(value)
  if type(value)=='string' then
    return '"'..value:gsub('[%z\1-\31\\"]',function(ch)
      if ch=='\\' or ch=='"' then return '\\'..ch end
      return ('\\u%04x'):format(ch:byte())
    end)..'"'
  end
  if type(value)~='table' then return tostring(value) end
  local fields={}
  if value[1]~=nil or not next(value) then
    for i,item in ipairs(value) do fields[i]=json(item) end
    return '['..table.concat(fields,',')..']'
  end
  for key,item in pairs(value) do fields[#fields+1]=json(key)..':'..json(item) end
  table.sort(fields)
  return '{'..table.concat(fields,',')..'}'
end

local function quote(path)
  return "'"..path:gsub("'", "'\\''").."'"
end

local function run_python(filename,payload)
  -- Lua's popen is one-way. Send potentially large jobs via stdin without
  -- placing any SAS text, file arguments or diagnostic messages in the shell.
  local path=os.tmpname()
  local ok,result=pcall(function()
    local file=assert(io.open(path,'wb'))
    local written,issue=file:write(payload)
    local closed,close_issue=file:close()
    if not written or not closed then error(issue or close_issue,0) end
    local command='python3 -B -E -S -X utf8 -- '..quote(cli..filename)..' < '..quote(path)
    local process=assert(io.popen(command,'r'))
    local output=process:read('*a')
    if not process:close() or not output or output=='' then
      error('Cannot run '..filename..' (requires Python 3.9+ and the compiler checkout).',0)
    end
    return output
  end)
  os.remove(path)
  if not ok then error(result,0) end
  return result
end

-- Script compilation also works on Lua-only installations. Formatting is
-- optional there, unlike rendering a notebook which always needs Python.
function M.format_script(source)
  if not os.execute('command -v python3 >/dev/null 2>&1') then return source end
  local formatter=io.open(cli..'python_layout.py','rb')
  if not formatter then return source end
  formatter:close()
  return run_python('python_layout.py',source)
end

function M.render(source,options,args,diagnostics,notebook)
  notebook=notebook or {}
  local messages={}
  for i,d in ipairs(diagnostics) do
    local span=d.span or {}
    messages[i]={code=d.code,severity=d.severity,message=d.message,
      line=span.start_line,column=span.start_col}
  end
  local flags={}
  for key,value in pairs(options) do
    if key~='included_files' then flags[key]=value end
  end
  local payload=json({source=source,input=options.input,options=flags,
    args={table.unpack(args)},diagnostics=messages,steps=notebook.steps or {},settings=notebook.settings})

  return run_python('notebook.py',payload)
end

return M
