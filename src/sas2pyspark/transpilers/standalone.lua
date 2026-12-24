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

--- Select helpers from this checkout at compile time. No Python packages are loaded.
local M={}
local location=assert(package.searchpath('sas2pyspark.transpilers.standalone',package.path))
local root=(location:match('^(.*[/\\])') or './')..'../../../'

function M.warnings(ir)
  local warnings,seen={},{}
  for _,graph in ipairs(ir.subgraphs) do
    for code,messages in pairs(graph.warnings or {}) do
      if code=='SEM-STANDALONE-MPMATH' or code=='SEM-STANDALONE-OPENPYXL' then
        for _,message in ipairs(messages) do
          if not seen[message] then
            warnings[#warnings+1]=message
            seen[message]=true
          end
        end
      end
    end
  end
  table.sort(warnings)
  return warnings
end

-- Lua's popen is one-way. Use a compiler-side text file for the input, even
-- when writing a large job to stdout. Only the finished script goes to Spark.
function M.inline(job)
  if not job:find('from sas_runtime',1,true) then return job end
  local function quote(value) return "'"..value:gsub("'", "'\\''").."'" end
  local created,path=pcall(os.tmpname)
  if not created then return nil,tostring(path) end
  local ok,result=pcall(function()
    local file=assert(io.open(path,'wb'))
    local written,issue=file:write(job)
    local closed,close_issue=file:close()
    if not written or not closed then error(issue or close_issue,0) end
    local command='python3 -I -S '..quote(root..'cli/standalone.py')..' '..quote(path)
    local process=assert(io.popen(command,'r'))
    local output=process:read('*a')
    if not process:close() or not output or output=='' then
      error('Cannot inline standalone helpers (requires Python 3.9+ and the compiler checkout). '..
        (output or ''):gsub('%s+$',''),0)
    end
    return output
  end)
  os.remove(path)
  if not ok then return nil,tostring(result) end
  return result
end

return M
