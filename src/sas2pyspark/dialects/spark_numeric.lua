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

--- Native Spark SQL forms used by the SQL path for SAS scalar functions.
local M={functions={}}
local direct={ABS='ABS',SIGN='SIGNUM'}
local domains={SQRT={name='SQRT',valid=' >= 0D'},
  LOG={name='LOG',valid=' > 0D'},LOG2={name='LOG2',valid=' > 0D'},
  LOG10={name='LOG10',valid=' > 0D'},LOG1PX={name='LOG1P',valid=' > -1D'}}

local function number(sql)
  return 'CAST('..sql..' AS DOUBLE)'
end

for name,func in pairs(direct) do
  M.functions[name]=function(args) return func..'('..number(args[1])..')' end
end
for name,rule in pairs(domains) do
  M.functions[name]=function(args)
    local value=number(args[1])
    return 'CASE WHEN '..value..rule.valid..' THEN '..rule.name..'('..value..') END'
  end
end

function M.functions.EXP(args)
  local exp='EXP('..number(args[1])..')'
  return "CASE WHEN "..exp.." < CAST('Infinity' AS DOUBLE) THEN "..exp.." END"
end

return M
