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

--- Scannerless-friendly SAS lexical fragments and optional diagnostic token stream.
--- Operator table (longest symbolic spelling first where prefixes overlap):
---   ** power; * multiply; / divide; + - arithmetic; = == eq;
---   ^= ~= <> (not-equal forms in comparison context); >< / <> (SAS MIN/MAX
---   operators in expression contexts, see semantic parser for disambiguation);
---   < <= > >= comparisons; & | ! ^ ~ logical forms;
---   EQ NE LT LE GT GE AND OR NOT mnemonic operators.
--- IMPORTANT: <> can also be a SAS MAX operator and >< a MIN operator;
--- the lexer preserves the *spelling*, not an inferred meaning.
--- All source offsets are 1-based, half-open byte positions [start_offset,end_offset).
--- Columns likewise count bytes; CRLF counts as a single line break.
local lpeg = require('lpeg')
local P, R, S, C, Cp, Cmt = lpeg.P, lpeg.R, lpeg.S, lpeg.C, lpeg.Cp, lpeg.Cmt
local T = {}

local alpha = R('az', 'AZ') + P('_')
local digit = R('09')
local alnum = alpha + digit
local space = S(' \t\r\n\f\v')
local ordinary = alpha * alnum^0
local quoted_single = P("'") * (P("''") + (1 - P("'")))^0 * P("'")
local quoted_double = P('"') * (P('""') + (1 - P('"')))^0 * P('"')
local name_literal = (quoted_single + quoted_double) * S('nN')
local function unquote(raw)
  local body = raw:sub(2, -3)
  local q = raw:sub(1, 1)
  return body:gsub(q .. q, q)
end
local function identifier(raw)
  local quoted = raw:sub(1, 1) == "'" or raw:sub(1, 1) == '"'
  local name = quoted and unquote(raw) or raw
  return { key = name:lower(), raw = raw, quoted = quoted }
end
T.ident = C(name_literal + ordinary) / identifier

local function ci(s)
  local p = P(true)
  for i = 1, #s do
    local ch = s:sub(i,i)
    if ch:match('%a') then
      p = p * S(ch:lower() .. ch:upper())
    else
      p = p * P(ch)
    end
  end
  return p
end
local keyword_cache = {}
function T.kw(word)
  assert(type(word) == 'string' and word:match('^[%a_][%w_]*$'), 'keyword must be a word')
  local key = word:lower()
  if not keyword_cache[key] then
    keyword_cache[key] = C(ci(word) * -alnum) / string.lower
  end
  return keyword_cache[key]
end

local function dotted(raw)
  local parts = {}
  for part in raw:gmatch('[^.]+') do parts[#parts+1] = part end
  return { raw = raw, parts = parts, key = raw:lower() }
end
local dot_seg = (name_literal + ordinary)
T.dotted_name = C(dot_seg * (P('.') * dot_seg)^1) / dotted
T.first_last_ref = C((ci('first') + ci('last')) * P('.') * dot_seg * -P('.')) /
  function(raw)
    local head, tail = raw:match('^([^.]+)%.(.+)$')
    return { raw = raw, group = head:lower(), variable = identifier(tail) }
  end

local symbolic_list = { '**', '<=', '>=', '^=', '~=', '==', '<>', '><', '||', '!!', '&&',
  '+', '-', '*', '/', '=', '<', '>', '^', '~', '&', '|', '!' }
local symbolic = P(false)
for _, v in ipairs(symbolic_list) do symbolic = symbolic + P(v) end
local mnemonic_list = { 'eq', 'ne', 'lt', 'le', 'gt', 'ge', 'and', 'or', 'not',
  'in', 'like', 'between', 'contains', 'is' }
local mnemonics = {}
local mnemonic = P(false)
for _, v in ipairs(mnemonic_list) do
  mnemonics[v] = true
  mnemonic = mnemonic + T.kw(v)
end
T.op = C(symbolic) + mnemonic
T.punct = C(S(';,():[]{}.$'))
-- Contextual entry/statement words only. Other word-like tokens remain identifiers.
local reserved_words = { 'data', 'proc', 'run', 'quit', 'set', 'merge', 'by', 'if',
  'then', 'else', 'where', 'format', 'informat', 'length', 'keep', 'drop',
  'rename', 'datalines', 'cards', 'datalines4', 'cards4', 'output', 'retain' }
T.reserved = P(false)
for _, word in ipairs(reserved_words) do T.reserved = T.reserved + T.kw(word) end

-- A format specification is NOT a general number or dotted identifier.
-- Recognize e.g. $CHAR10. DATE9. DOLLAR12.2 8. ; parser establishes context.
local format_name = alpha * alnum^0
T.format_spec = C(P('$')^-1 * (format_name + digit^1) * P('.') * digit^0 * -alnum)

local number = C((digit^1 * (P('.') * digit^0)^-1 + P('.') * digit^1) *
  (S('eE') * S('+-')^-1 * digit^1)^-1)
local missing = C(P('.') * (S('_') + R('az','AZ'))^-1 * -alnum)
local string_literal = C(quoted_single + quoted_double)
T.macro_trigger = C((P('%') * (ordinary + P('*'))^-1) +
                    (P('&') * P('&')^-1 * ordinary^-1))
T.statement_terminator = C(P(';'))
local block_comment = C(P('/*') * (1 - P('*/'))^0 * P('*/'))

-- Raw cards consume the introducer, its terminating semicolon, and *all* data
-- lines through the first marker line. Data is not parsed as SAS source.
-- Delimiter is ';' for DATALINES/CARDS and ';;;;' for *4 variants.
local function raw_match(s, pos)
  local header_start, header_end, kind = s:find('^([%a%d]+)', pos)
  if header_start ~= pos then return false end
  kind = kind:lower()
  if kind ~= 'datalines' and kind ~= 'cards' and kind ~= 'datalines4' and kind ~= 'cards4' then
    return false
  end
  local i = header_end + 1
  while s:sub(i,i):match('[ \t]') do i = i + 1 end
  if s:sub(i,i) ~= ';' then return false end
  i = i + 1
  while s:sub(i,i):match('[ \t]') do i = i + 1 end
  local c = s:sub(i,i)
  if c ~= '\r' and c ~= '\n' and c ~= '' then return false end
  if c == '\r' and s:sub(i+1,i+1) == '\n' then i = i + 2
  elseif c ~= '' then i = i + 1 end
  local delimiter = kind:sub(-1) == '4' and ';;;;' or ';'
  local data_start = i
  while i <= #s do
    local line_end = s:find('[\r\n]', i) or (#s + 1)
    if s:sub(i, line_end-1):match('^%s*' .. delimiter .. '%s*$') then
      local after = line_end
      if s:sub(after,after) == '\r' and s:sub(after+1,after+1) == '\n' then
        after = after + 2
      elseif after <= #s then after = after + 1 end
      return after, { kind = kind, raw = s:sub(pos, after-1),
        data = s:sub(data_start, i-1), terminated = true }
    end
    if line_end > #s then break end
    i = line_end + (s:sub(line_end,line_end) == '\r' and
      s:sub(line_end+1,line_end+1) == '\n' and 2 or 1)
  end
  return #s+1, { kind = kind, raw = s:sub(pos),
    data = s:sub(data_start), terminated = false }
end
T.raw_region = Cmt(P(true), raw_match)

local make_span_index = require('sas2pyspark.lexer.span').index
T.span_index = make_span_index

local function probe(pattern, src, pos)
  return lpeg.match(pattern * Cp(), src, pos)
end
local function skip_statement_comment(src, pos)
  local semi = src:find(';', pos+1, true)
  return semi and semi+1 or #src+1
end
local function is_statement_start(tokens)
  if #tokens == 0 then return true end
  local t = tokens[#tokens]
  return t.type == 'terminator' or t.type == 'raw_region'
end
local function looks_like_operand(t)
  return t and (t.type == 'identifier' or t.type == 'number' or
    t.type == 'missing' or t.type == 'string' or t.type == 'dotted_name' or
    t.type == 'first_last_ref' or (t.type == 'punct' and t.value == ')'))
end
local function next_is_operand(src, p)
  while src:sub(p,p):match('%s') and p <= #src do p = p+1 end
  return src:sub(p,p):match('[%w_%.\'"(]') ~= nil
end

--- Debug/diagnostic lexer only: context-free parser patterns remain authoritative.
--- Heuristics: statement comments only at a statement boundary; FORMAT/INFORMAT
--- specs inside those statement bodies; FIRST./LAST. kept as a distinct pattern
--- in all contexts (semantic parser decides whether it is a BY indicator);
--- mnemonic operators only between plausible operands. Name literals supersede
--- strings when immediately followed by n/N. DATALINES only at statement start.
function T.tokenize(source)
  assert(type(source) == 'string', 'tokenize expects source string')
  local span = make_span_index(source)
  local tokens, diagnostics = {}, {}
  local pos, n = 1, #source
  local format_mode = false
  local function diag(code, severity, message, a, b)
    diagnostics[#diagnostics+1] = { code=code, severity=severity,
      message=message, span=span(a,b), notes={}, hints={} }
  end
  local function add(typ, value, a, b)
    local raw = source:sub(a,b-1)
    tokens[#tokens+1] = { type=typ, value=value, raw=raw, span=span(a,b) }
    if typ == 'identifier' and #value.key > 32 then
      diag('LEX-020','warning','Identifier exceeds the supported 32-byte SAS name convention',a,b)
    end
    if typ == 'terminator' then format_mode = false end
  end
  while pos <= n do
    local start = pos
    local ch = source:sub(pos,pos)
    if ch:match('%s') then
      pos = pos + 1
    elseif source:sub(pos,pos+1) == '/*' then
      local value, finish = probe(block_comment,source,pos)
      if value then pos = finish
      else
        diag('LEX-001','error','Unterminated block comment',pos,n+1)
        pos = n+1
      end
    elseif source:sub(pos,pos+1) == '%*' then
      local finish = skip_statement_comment(source,pos+1)
      diag('LEX-010','error','SAS macro comment is unsupported',pos,finish)
      add('macro_trigger',source:sub(pos,finish-1),pos,finish)
      pos = finish
    elseif ch == '*' and is_statement_start(tokens) then
      pos = skip_statement_comment(source,pos)
    elseif ch == '%' or ch == '&' then
      local value, finish = probe(T.macro_trigger,source,pos)
      diag('LEX-010','error','SAS macro language is unsupported',pos,finish)
      add('macro_trigger',value,pos,finish)
      pos = finish
    else
      local value, finish, typ
      if is_statement_start(tokens) then
        value, finish = probe(T.raw_region,source,pos)
        if value then typ='raw_region' end
      end
      if not typ and format_mode then
        value, finish = probe(T.format_spec,source,pos)
        if value then typ = 'format_spec' end
      end
      if not typ then
        value, finish = probe(T.ident,source,pos)
        if value and value.quoted then typ='identifier' else value=nil end
      end
      if not typ and (ch == '"' or ch == "'") then
        value, finish = probe(string_literal,source,pos)
        if value then typ='string' end
      end
      if not typ then
        value, finish = probe(T.first_last_ref,source,pos)
        if value then typ='first_last_ref' end
      end
      if not typ then
        value, finish = probe(T.dotted_name,source,pos)
        if value then typ='dotted_name' end
      end
      if not typ then
        value, finish = probe(number,source,pos)
        if value then typ='number' end
      end
      if not typ and ch == '.' then
        value, finish = probe(missing,source,pos)
        if value then typ='missing' end
      end
      if not typ then
        value, finish = probe(C(symbolic),source,pos)
        if value then typ='operator' end
      end
      if not typ then
        value, finish = probe(T.ident,source,pos)
        if value then
          local word = value.key
          if mnemonics[word] and looks_like_operand(tokens[#tokens]) and
             next_is_operand(source,finish) then
            typ='operator'; value=word
          else
            typ='identifier'
          end
        end
      end
      if not typ then
        value, finish = probe(T.statement_terminator,source,pos)
        if value then typ='terminator' end
      end
      if not typ then
        value, finish = probe(T.punct,source,pos)
        if value then typ='punct' end
      end
      if typ then
        add(typ,value,pos,finish)
        if typ == 'identifier' then -- FORMAT/INFORMAT statement keyword heuristic
          local key = value.key
          if (key == 'format' or key == 'informat') and
             (#tokens == 1 or tokens[#tokens-1].type == 'terminator') then
            format_mode = true
          end
        end
        if typ == 'raw_region' and not value.terminated then
          diag('LEX-099','error','Unterminated DATALINES/CARDS raw region',pos,finish)
        end
        pos = finish
      else
        diag('LEX-099','error','Unrecognized source character',pos,pos+1)
        pos = pos+1
      end
    end
  end
  add('eof','',n+1,n+1)
  return tokens, diagnostics
end
return T
