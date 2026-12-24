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

--- Preserve SAS missing results for overflowing binary64 operations.
local numeric_functions=require('sas2pyspark.functions.numeric')
local M={}
local max_finite=0x1.fffffffffffffp1023
local operations={
  ['+']=function(a,b) return a+b end,
  ['-']=function(a,b) return a-b end,
  ['*']=function(a,b) return a*b end,
  ['/']=function(a,b) return a/b end,
  ['**']=function(a,b) return a^b end,
}

local function ordinary(op,left,right)
  if op=='**' then return 'POWER('..left..', '..right..')' end
  if op=='/' then right='NULLIF('..right..', 0)' end
  return '('..left..' '..op..' '..right..')'
end

local function pg_literal(value)
  return ("CAST('%.17g' AS DOUBLE PRECISION)"):format(value)
end

local function pg_overflow(op)
  local a,b='ABS(sas_operands.a)','ABS(sas_operands.b)'
  if op=='*' then
    -- When either magnitude is at most one the product cannot overflow.
    -- Scaling both factors by 2^-513 keeps the probe in range, with normal
    -- precision at the overflow boundary.
    local scale=pg_literal(2.0^-513)
    return 'CASE WHEN '..a..' > 1 AND '..b..' > 1 THEN ('..a..' * '..scale..') * ('..
      b..' * '..scale..') > '..pg_literal(max_finite*2.0^-1026)..' END'
  elseif op=='/' then
    local as='('..a..' * '..pg_literal(2.0^-544)..')'
    local bs='('..b..' * '..pg_literal(2.0^544)..')'
    -- A nonzero binary64 divisor is at least 2^-1074. A numerator at
    -- most 2^-64 cannot overflow. Skip ratios too small for the probe.
    return 'CASE WHEN '..a..' > '..pg_literal(2.0^-64)..' AND '..b..' > 0 AND '..b..' < 1 THEN '..
      'CASE WHEN '..as..' >= '..bs..' * '..pg_literal(2.0^-65)..' THEN '..as..' / '..bs..
      ' > '..pg_literal((max_finite*2.0^-544)*2.0^-544)..' END END'
  end
  local half=pg_literal(max_finite/2)
  -- Halving normal values is exact. The small operand cut-off keeps
  -- subnormals out of the probe and has no effect at this scale.
  local function scaled(column,magnitude)
    return '(CASE WHEN '..magnitude..' >= 1 THEN '..column..' / 2 ELSE 0 END)'
  end
  return 'CASE WHEN '..a..' > '..half..' OR '..b..' > '..half..' THEN ABS('..
    scaled('sas_operands.a',a)..' '..op..' '..scaled('sas_operands.b',b)..') > '..half..' END'
end

function M.render(op,left,right,node,cast,dialect)
  if not operations[op] or op=='**' and dialect~='pyspark' then return end
  local a=numeric_functions.constant_numeric(node and node.left)
  local b=numeric_functions.constant_numeric(node and node.right)
  local raw=ordinary(op,left,right)
  if a and b then
    local value=operations[op](a+0.0,b+0.0)
    if value~=value or math.abs(value)==math.huge then return cast('NULL') end
    return raw
  end
  -- Fast path for common units and offsets that cannot overflow binary64
  -- with any finite value of the other operand.
  local known=a or b
  if (op=='+' or op=='-') and known and math.abs(known)<2.0^970
      or op=='*' and known and math.abs(known)<=1
      or op=='/' and b and math.abs(b)>=1 then return raw end

  if dialect=='pyspark' then
    return 'ELEMENT_AT(TRANSFORM(ARRAY('..raw..'), sas_result -> CASE WHEN ABS(sas_result) <= '..
      '1.7976931348623157E308D THEN sas_result END), 1)'
  end
  -- PostgreSQL raises before a nonfinite result can be tested. Use the
  -- scaled probe first, then compute the unchanged double operation.
  return '(SELECT CASE WHEN '..pg_overflow(op)..' THEN NULL ELSE '..
    ordinary(op,'sas_operands.a','sas_operands.b')..' END FROM (VALUES ('..left..', '..cast(right)..
    ')) AS sas_operands(a, b))'
end

return M
