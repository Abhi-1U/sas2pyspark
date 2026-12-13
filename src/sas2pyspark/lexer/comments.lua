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

--- SAS comments and source-preserving comment stripping.
--- Offsets are 1-based byte positions; end_offset is exclusive.
--- This module intentionally has no dependency on tokens.lua or literals.lua.
local lpeg = require('lpeg')
local P, S, Cp, Cmt = lpeg.P, lpeg.S, lpeg.Cp, lpeg.Cmt

local C = {}
local any = P(1)
local block_body = (any - P('*/'))^0
local complete_block = P('/*') * block_body * P('*/')

-- A malformed block is still consumed, and emits a capture which callers
-- using lpeg.match(C.skip, source, position) can retrieve as a diagnostic.
-- strip() adds full source locations to its own diagnostics.
local incomplete_block = Cmt(Cp() * P('/*') * block_body * -any * Cp(),
  function(_, position, first, last)
    return position, position, {
      code = 'LEX-001', severity = 'error',
      message = 'Unterminated /* ... */ comment',
      start_offset = first, end_offset = last,
    }
  end)
C.block_comment = complete_block + incomplete_block

-- Statement comments are contextual. Do not insert this into C.skip.
-- The apostrophe in "* don't;" must not start a string.
C.statement_comment = P('*') * (any - P(';'))^0 * P(';')
local whitespace = S(' \t\r\n\v\f')^1
C.skip = (whitespace + C.block_comment)^0
C.skip_stmt_start = (whitespace + C.block_comment + C.statement_comment)^0

--- Whether the preceding significant token permits a new SAS statement.
--- Callers should use their token kind, not a character-class heuristic.
--- After THEN/ELSE/DO the parser is expecting an executable statement.
function C.is_statement_start_context(prev_token_kind)
  if prev_token_kind == nil then return true end
  local k = tostring(prev_token_kind):upper()
  return k == 'BOF' or k == 'SOF' or k == 'SEMICOLON' or k == ';'
    or k == 'THEN' or k == 'ELSE' or k == 'DO'
    or k == 'STMT_START'
end

local function locations(source)
  local line, col, i, len = 1, 1, 1, #source
  local lines, cols = {}, {}
  while i <= len do
    local b = source:byte(i)
    lines[i], cols[i] = line, col
    if b == 13 and source:byte(i + 1) == 10 then
      lines[i + 1], cols[i + 1] = line, col
      i, line, col = i + 2, line + 1, 1
    elseif b == 13 or b == 10 then
      i, line, col = i + 1, line + 1, 1
    else
      i, col = i + 1, col + 1
    end
  end
  lines[len + 1], cols[len + 1] = line, col
  return lines, cols
end

local function span(lines, cols, first, last)
  return {
    start_offset = first, end_offset = last,
    start_line = lines[first], start_col = cols[first],
    end_line = lines[last], end_col = cols[last],
  }
end

local function whitespace_byte(b)
  return b == 32 or b == 9 or b == 10 or b == 13 or b == 11 or b == 12
end

local function alpha(b)
  return b and ((b >= 65 and b <= 90) or (b >= 97 and b <= 122) or b == 95)
end
local function word_byte(b)
  return alpha(b) or (b and b >= 48 and b <= 57)
end

local function quote_end(source, first)
  local quote, i, len = source:sub(first, first), first + 1, #source
  while i <= len do
    if source:sub(i, i) == quote then
      if source:sub(i + 1, i + 1) == quote then i = i + 2
      else return i + 1 end
    else i = i + 1 end
  end
  return len + 1 -- leave unterminated literal diagnosis to literals.lua
end

local function blank_segment(source, first, last)
  return (source:sub(first, last - 1):gsub('[^\r\n]', ' '))
end

--- Strip comment bytes without changing source byte offsets or line breaks.
--- Returns stripped_source, comment_records, diagnostic_records.
--- Comments record {kind, text, span}; diagnostic records use shared Span.
--- Raw DATALINES/CARDS input ends at a line containing only ; or ;;;;.
function C.strip(source)
  assert(type(source) == 'string', 'source must be a string')
  local len = #source
  local lines, cols = locations(source)
  local result, comments, diagnostics = {}, {}, {}
  local i, copy_from = 1, 1
  local statement_start, pending_raw, raw_end = true, nil, nil

  local function add_diagnostic(code, message, first, last)
    diagnostics[#diagnostics + 1] = {
      code = code, severity = 'error', message = message,
      span = span(lines, cols, first, last), notes = {}, hints = {},
    }
  end
  local function add_comment(kind, first, last)
    result[#result + 1] = source:sub(copy_from, first - 1)
    result[#result + 1] = blank_segment(source, first, last)
    copy_from = last
    comments[#comments + 1] = {
      kind = kind, text = source:sub(first, last - 1),
      span = span(lines, cols, first, last),
    }
  end

  while i <= len do
    if raw_end then
      -- Read complete raw-data lines. Only a *whole* terminator line ends it;
      -- no quote, /*, *, or %* in raw observations has lexical meaning.
      local end_line = source:find('[\r\n]', i)
      local line_end = end_line or len + 1
      local body = source:sub(i, line_end - 1)
      local terminator = raw_end == '4' and ';;;;' or ';'
      if body:match('^%s*(.-)%s*$') == terminator then
        raw_end, statement_start = nil, true
      end
      if end_line then
        i = end_line + ((source:sub(end_line, end_line + 1) == '\r\n') and 2 or 1)
      else i = len + 1 end
    else
      local b = source:byte(i)
      local two = source:sub(i, i + 1)
      if whitespace_byte(b) then
        i = i + 1
      elseif two == '/*' then
        local close = source:find('*/', i + 2, true)
        local finish = close and close + 2 or len + 1
        add_comment('block', i, finish)
        if not close then
          add_diagnostic('LEX-001', 'Unterminated /* ... */ comment', i, finish)
        end
        i = finish
      elseif two == '%*' then
        local semi = source:find(';', i + 2, true)
        local finish = semi and semi + 1 or len + 1
        add_diagnostic('LEX-010', 'Macro statement comments (%* ... ;) are unsupported', i, finish)
        -- Macro input must remain visible to later unsupported-macro checks.
        statement_start, pending_raw, i = false, nil, finish
      elseif (b == 39 or b == 34) then
        i = quote_end(source, i)
        statement_start, pending_raw = false, nil
      elseif b == 42 and statement_start then
        local semi = source:find(';', i + 1, true)
        local finish = semi and semi + 1 or len + 1
        add_comment('statement', i, finish)
        if not semi then
          add_diagnostic('LEX-002', 'Unterminated * ... ; statement comment', i, finish)
        end
        -- Statement comments are complete statements; a new statement follows.
        statement_start, pending_raw, i = true, nil, finish
      elseif alpha(b) then
        local j = i + 1
        while word_byte(source:byte(j)) do j = j + 1 end
        local word = source:sub(i, j - 1):upper()
        if statement_start and (word == 'DATALINES' or word == 'CARDS'
          or word == 'DATALINES4' or word == 'CARDS4') then
          pending_raw = word:sub(-1) == '4' and '4' or '1'
        else
          pending_raw = nil
        end
        statement_start = (word == 'THEN' or word == 'ELSE' or word == 'DO')
        i = j
      elseif b == 59 then
        i = i + 1
        statement_start = true
        if pending_raw then raw_end, pending_raw = pending_raw, nil end
      else
        statement_start, pending_raw, i = false, nil, i + 1
      end
    end
  end
  result[#result + 1] = source:sub(copy_from)
  return table.concat(result), comments, diagnostics
end

return C
