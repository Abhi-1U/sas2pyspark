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
