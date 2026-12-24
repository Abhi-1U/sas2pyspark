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

--- SAS literal lexer. Positions are 1-based byte offsets, end-exclusive.
--- Captures are source-faithful tables; diagnostics are attached to captures.
--- No SQL or target-dialect choices are made here.
---@class SasLiteral
---@field kind string
---@field value any
---@field raw string
---@field span_offsets table
---@field span table
---@field diagnostics table
local lpeg = require('lpeg')
local P, R, S, C, Cp, Cmt = lpeg.P, lpeg.R, lpeg.S, lpeg.C, lpeg.Cp, lpeg.Cmt
local floor = math.floor
local L = { YEARCUTOFF = 1920 }

local span = require('sas2pyspark.lexer.span').at

local function diagnostic(source, first, last, code, message)
  return { code = code, severity = 'error', message = message,
    span = span(source, first, last), notes = {}, hints = {} }
end

local function node(source, first, last, kind, value, fields)
  local result = {kind = kind, value = value, raw = source:sub(first, last - 1),
    span_offsets = {first, last}, span = span(source, first, last), diagnostics = {}}
  for k, v in pairs(fields or {}) do result[k] = v end
  return result
end

local function bad(n, code, message, source)
  n.diagnostics[#n.diagnostics + 1] = diagnostic(source,
    n.span.start_offset, n.span.end_offset, code, message)
  n.invalid = true
  return n
end

-- Astronomical year numbering / proleptic Gregorian calendar (year >= 1 in literals).
local function leap(y) return y % 4 == 0 and (y % 100 ~= 0 or y % 400 == 0) end
local days_in_month = {31,28,31,30,31,30,31,31,30,31,30,31}
local function valid_date(y,m,d)
  return y and m and d and y >= 1 and y <= 9999 and m >= 1 and m <= 12
    and d >= 1 and d <= (m == 2 and (leap(y) and 29 or 28) or days_in_month[m])
end
local function civil_to_days(y,m,d)
  y = y - (m <= 2 and 1 or 0)
  local era = floor(y / 400)
  local yoe = y - era * 400
  local mp = m + (m > 2 and -3 or 9)
  local doy = floor((153 * mp + 2)/5) + d - 1
  return era * 146097 + yoe * 365 + floor(yoe/4) - floor(yoe/100) + doy
end
local function days_to_civil(z)
  local era = floor(z / 146097)
  local doe = z - era * 146097
  local yoe = floor((doe - floor(doe/1460) + floor(doe/36524) - floor(doe/146096))/365)
  local y = yoe + era * 400
  local doy = doe - (365 * yoe + floor(yoe/4) - floor(yoe/100))
  local mp = floor((5*doy + 2)/153)
  local d = doy - floor((153*mp + 2)/5) + 1
  local m = mp + (mp < 10 and 3 or -9)
  y = y + (m <= 2 and 1 or 0)
  return y,m,d
end
local epoch = civil_to_days(1960,1,1)
function L.sas_date_to_days(y,m,d)
  if not valid_date(y,m,d) then return nil, 'invalid Gregorian calendar date' end
  return civil_to_days(y,m,d) - epoch
end
function L.iso_date_to_days(text)
  if type(text)~='string' then return end
  local y,m,d=text:match('^(%d%d%d%d)%-(%d%d)%-(%d%d)$')
  if y then return L.sas_date_to_days(tonumber(y),tonumber(m),tonumber(d)) end
end
function L.days_to_ymd(days)
  if type(days) ~= 'number' or days ~= floor(days) or days ~= days then
    return nil, 'day offset must be an integer'
  end
  return days_to_civil(days + epoch)
end
local months = {JAN=1,FEB=2,MAR=3,APR=4,MAY=5,JUN=6,
  JUL=7,AUG=8,SEP=9,OCT=10,NOV=11,DEC=12}
function L.month_number(abbrev)
  if type(abbrev) ~= 'string' then return nil end
  return months[abbrev:upper()]
end

local digit, hexdigit = R('09'), R('09','af','AF')
local word = R('az','AZ','09') + P('_')
local function suffix(chars)
  local p = P(true)
  for i = 1, #chars do
    local c = chars:sub(i,i)
    p = p * S(c:lower() .. c:upper())
  end
  return p * -word
end
local single = P("'") * (P("''") + (1 - P("'")))^0 * P("'")
local double = P('"') * (P('""') + (1 - P('"')))^0 * P('"')
local quoted = single + double
local function decode(raw)
  local q = raw:sub(1,1)
  return (raw:sub(2,-2):gsub(q..q, q))
end
local function wrap(pattern, kind, convert)
  return Cmt(Cp() * C(pattern) * Cp(), function(source, _, first, raw, last)
    local n = node(source, first, last, kind, raw)
    if convert then convert(n, source) end
    return true, n
  end)
end
local function suffix_raw(raw, n) return decode(raw:sub(1, #raw - n)) end

L.name_literal = wrap(quoted * suffix('n'), 'name_literal', function(n)
  n.value = suffix_raw(n.raw,1)
  n.key = n.value:lower()
  n.quoted = true
end)
L.hex_string = wrap(quoted * suffix('x'), 'hex_string', function(n, src)
  n.value = suffix_raw(n.raw,1)
  if not n.value:match('^[%da-fA-F]*$') or #n.value % 2 ~= 0 then
    bad(n, 'LEX-HEX-STRING', 'hex string requires an even number of hexadecimal digits', src)
  end
  n.requires_support_validation = true
end)
L.bit_string = wrap(quoted * suffix('b'), 'bit_string', function(n,src)
  n.value = suffix_raw(n.raw,1)
  if not n.value:match('^[01]*$') then
    bad(n, 'LEX-BIT-STRING', 'bit string may only contain 0 and 1', src)
  end
  n.requires_support_validation = true
end)

local function expand_year(yy)
  local cutoff = L.YEARCUTOFF
  if type(cutoff) ~= 'number' or cutoff ~= floor(cutoff) or cutoff < 1 or cutoff > 9900 then
    return nil, 'YEARCUTOFF must be an integer in [1, 9900]'
  end
  local first = cutoff + ((yy - cutoff) % 100)
  return first
end
local function parse_calendar(s)
  local day, mon, year = s:match('^(%d%d?)(%a%a%a)(%d%d%d?%d?)$')
  if not day then return nil, 'expected DDMMMYY or DDMMMYYYY' end
  local m = L.month_number(mon)
  local y = tonumber(year)
  if #year ~= 2 and #year ~= 4 then return nil, 'year must have two or four digits' end
  if #year == 2 then y = expand_year(y) end
  local d = tonumber(day)
  if not valid_date(y,m,d) then return nil, 'invalid Gregorian calendar date' end
  return {year=y, month=m, day=d, days=L.sas_date_to_days(y,m,d),
    two_digit_year=(#year == 2), year_text=year}
end
local function parse_clock(s)
  local hh, mm, ss, fraction = s:match('^(%d%d?):(%d%d):(%d%d)%.(%d+)$')
  if not hh then hh,mm,ss = s:match('^(%d%d?):(%d%d):(%d%d)$') end
  if not hh then
    hh,mm=s:match('^(%d%d?):(%d%d)$')
    ss='00'
  end
  if not hh then return nil, 'expected HH:MM[:SS[.fraction]]' end
  local h, m, sec = tonumber(hh),tonumber(mm),tonumber(ss)
  -- v1 chooses wall-clock literals only (00-23); SAS duration-style >24h is unsupported.
  if h > 23 or m > 59 or sec > 59 then return nil, 'time component out of range (v1 hours 0-23)' end
  local second_text = fraction and (ss .. '.' .. fraction) or ss
  return {hour=h, minute=m, second=sec, fractional_digits=fraction,
    second_text=second_text, seconds=h*3600+m*60+sec,
    seconds_fraction_text=fraction and (tostring(h*3600+m*60+sec)..'.'..fraction) or nil}
end

L.date = wrap(quoted * suffix('d'), 'date', function(n,src)
  local parsed, err = parse_calendar(suffix_raw(n.raw,1))
  if not parsed then bad(n,'LEX-DATE',err,src); return end
  for k,v in pairs(parsed) do n[k]=v end
  n.value = parsed.days
end)
L.time = wrap(quoted * suffix('t'), 'time', function(n,src)
  local parsed, err = parse_clock(suffix_raw(n.raw,1))
  if not parsed then bad(n,'LEX-TIME',err,src); return end
  for k,v in pairs(parsed) do n[k]=v end
  n.value = parsed.seconds_fraction_text or parsed.seconds
end)
L.datetime = wrap(quoted * suffix('dt'), 'datetime', function(n,src)
  local content = suffix_raw(n.raw,2)
  local calendar, clock = content:match('^(.-):(%d.*)$')
  local day, derr = parse_calendar(calendar or '')
  local time, terr = parse_clock(clock or '')
  if not day then bad(n,'LEX-DATETIME',derr,src); return end
  if not time then bad(n,'LEX-DATETIME',terr,src); return end
  for k,v in pairs(day) do n[k]=v end
  for k,v in pairs(time) do n[k]=v end
  -- A signed timestamp with a fractional part cannot be constructed by
  -- concatenating a signed integer and fraction (pre-epoch dates differ).
  -- Keep exact components until semantic lowering chooses a representation.
  n.value = time.fractional_digits and
    {days=day.days, seconds=time.seconds, fractional_digits=time.fractional_digits}
    or day.days*86400 + time.seconds
end)
L.string = wrap(quoted, 'string', function(n) n.value = decode(n.raw) end)

local exponent = S('eE') * S('+-')^-1 * digit^1
local integer = digit^1
local decimal = (integer * P('.') * digit^0) + (P('.') * digit^1) + integer
local ordinary_number = decimal * exponent^-1
-- A hex numeric constant must begin with a digit, end in x/X and be bounded.
local hex_number = digit * hexdigit^0 * S('xX') * -word
local numeric_pattern = (hex_number + ordinary_number) * -word
L.number = wrap(numeric_pattern, 'number', function(n)
  if n.raw:match('^[%da-fA-F]+[xX]$') then
    n.numeric_form = 'hex'
    local h = n.raw:sub(1,-2):gsub('^0+', '')
    -- Lua integer conversion can wrap a long hex string into a negative value.
    local v = h == '' and 0 or (#h <= 14 and tonumber(h,16))
    n.value = v and v <= 9007199254740991 and v or n.raw
    n.exact = type(n.value) == 'number'
  elseif n.raw:match('^%d+$') then
    n.numeric_form = 'integer'
    local v = tonumber(n.raw)
    n.value = v and v <= 9007199254740991 and v or n.raw
    n.exact = type(n.value) == 'number'
  else
    -- Decimal floats can silently lose precision: preserve exact spelling.
    n.numeric_form = 'decimal'
    n.value = n.raw
    n.exact = false
  end
end)
L.missing = wrap(P('.') * (S('_') + R('az','AZ'))^-1 * -word, 'missing', function(n)
  n.missing_code = n.raw:sub(2):upper()
  n.value = n.missing_code == '' and '.' or '.'..n.missing_code
end)

local unterminated = Cmt(Cp(), function(source, pos, start)
  local q = source:sub(start,start)
  if q ~= "'" and q ~= '"' then return false end
  -- Only report unterminated quotes; valid quoted content is handled above.
  local i = start + 1
  while i <= #source do
    if source:sub(i,i) == q then
      if source:sub(i+1,i+1) == q then i = i+2
      else return false end
    else i=i+1 end
  end
  local n = node(source,start,#source+1,'invalid_literal',nil)
  bad(n,'LEX-UNTERMINATED-STRING','unterminated quoted literal',source)
  return #source+1,n
end)

-- Priority is important: 'dt' before 'd', suffixed strings before plain strings,
-- hex numbers before decimals, and .5 before missing values.
L.any = L.datetime + L.date + L.time + L.name_literal + L.hex_string +
  L.bit_string + L.string + L.number + L.missing + unterminated

--- Match a literal at an offset, returning capture and its diagnostics; nil if absent.
function L.scan(source, offset, cutoff)
  local result = lpeg.match(L.any, source, offset or 1)
  if not result then return nil, {} end
  -- Keep the shared LPeg patterns immutable across compiler instances.
  if cutoff and result.two_digit_year then
    local year = cutoff + (tonumber(result.year_text) - cutoff) % 100
    local days, err = L.sas_date_to_days(year, result.month, result.day)
    if not days then
      bad(result, 'LEX-DATE', err, source)
    else
      result.year, result.days = year, days
      if result.kind == 'date' then result.value = days
      elseif result.fractional_digits then result.value.days = days
      else result.value = days * 86400 + result.seconds end
    end
  end
  return result, result.diagnostics
end

return L
