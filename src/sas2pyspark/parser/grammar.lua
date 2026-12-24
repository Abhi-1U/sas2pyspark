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

--- Top-level, source-faithful SAS program parser.
--
-- Sibling contracts:
--   nodes.program { steps, span, ... }
--   nodes.data_step / nodes.proc_step / nodes.unsupported(kind, fields)
--   datastep.parse(source, start_offset, options) -> node, next_offset, diagnostics
--   procedures.parse(source, start_offset, options) -> node, next_offset, diagnostics
-- All positions are 1-based byte offsets and end_offset is EXCLUSIVE.
-- Subparsers should return an end position no later than the containing step's end;
-- options.limit is that end position and options.step_end is the same boundary.
-- No SQL, semantic classification, or macro expansion occurs here.

local lpeg = require('lpeg')
local comments = require('sas2pyspark.lexer.comments')
local tokens = require('sas2pyspark.lexer.tokens')
local datastep = require('sas2pyspark.parser.datastep')
local procedures = require('sas2pyspark.parser.procedures')
local nodes = require('sas2pyspark.ast.nodes')

local P, R, S, C, Cp = lpeg.P, lpeg.R, lpeg.S, lpeg.C, lpeg.Cp
local letter = R('az', 'AZ') + P('_')
local ident_tail = letter + R('09')
local ident = C(letter * ident_tail^0)
local spaces = S(' \t\r\n\f\v')^1
local block = P('/*') * (1 - P('*/'))^0 * (P('*/') + -1)
local G = {}
local parser_tags = {ProcOption="ParsedProcOption",ByStatement="ParsedByStatement"}

-- Use shared token patterns when available; this grammar only needs keyword
-- recognition and boundaries. The fallback LPeg identifier is deliberately
-- conservative and is not a substitute for the project's full lexical scanner.
-- Loading lexer.tokens here ensures the project lexer is available; exact
-- lexical capture shapes remain the responsibility of lexer.tokens.
assert(type(tokens) == 'table', 'lexer.tokens must export token patterns')

local span = require('sas2pyspark.lexer.span').at

local function diagnostic(source, code, message, first, after, hint)
  return { code = code, severity = 'error', message = message,
    span = span(source, first, after), notes = {},
    hints = hint and { hint } or {} }
end

local function append(out, items)
  for _, item in ipairs(items or {}) do out[#out + 1] = item end
end

local function scan_string(source, i)
  local quote = source:sub(i, i)
  local j = i + 1
  while j <= #source do
    if source:sub(j, j) == quote then
      if source:sub(j + 1, j + 1) == quote then j = j + 2
      else return j + 1, true end
    else j = j + 1 end
  end
  return #source + 1, false
end

local function scan_block(source, i)
  local after = lpeg.match(block * Cp(), source, i)
  return after or #source + 1
end

local function scan_stmt_comment(source, i)
  local semi = source:find(';', i, true)
  return semi and semi + 1 or #source + 1
end

local function skip_trivia(source, start, at_stmt)
  local i, trivia = start, {}
  while i <= #source do
    local before = i
    local after = lpeg.match(spaces * Cp(), source, i)
    if after then i = after
    elseif source:sub(i, i + 1) == '/*' then i = scan_block(source, i)
    elseif at_stmt and (source:sub(i, i) == '*' or source:sub(i, i + 1) == '%*') then
      i = scan_stmt_comment(source, i)
    else
      break
    end
    trivia[#trivia + 1] = { span = span(source, before, i), raw = source:sub(before, i - 1) }
  end
  return i, trivia
end

local function raw_line_end(source, i)
  local j = source:find('\n', i, true)
  return j and j + 1 or #source + 1
end

local function raw_data_end(source, i, four)
  -- DATALINES/CARDS lines are raw text. A one-semicolon sentinel must be
  -- alone on its physical line (ignoring horizontal whitespace). DATALINES4
  -- / CARDS4 use four semicolons. No words inside raw text are tokenized.
  local sentinel = four and ';;;;' or ';'
  local j = i
  while j <= #source do
    local next_j = raw_line_end(source, j)
    local line = source:sub(j, next_j - 1):gsub('[\r\n]+$', '')
    if line:match('^%s*' .. sentinel .. '%s*$') then return next_j, true end
    j = next_j
  end
  return #source + 1, false
end

local function get_word(source, i)
  -- LPeg is used for the identifier grammar rather than Lua's %w class.
  -- If a shared lexer pattern has captures incompatible with this contract,
  -- use the fallback ident for the normalized header keyword.
  local value, after = lpeg.match(ident * Cp(), source, i)
  if not value then return nil end
  return value:upper(), after
end

local function is_macro(source, i)
  local c = source:sub(i, i)
  return (c == '%' and source:sub(i + 1, i + 1):match('[%a_]') ~= nil)
    or (c == '&' and source:sub(i + 1, i + 1):match('[%a_]') ~= nil)
end

-- Scan one syntactic step, never treating words inside quotes, comments, or
-- raw data as boundaries. Step boundary words are considered only when the
-- scanner is at a statement start; an unterminated preceding statement can
-- be recovered if RUN/QUIT/DATA/PROC begins on a later physical line.
local function boundary(source, start, kind)
  local n, i, at_stmt = #source, start, true
  local last_semicolon, macro_pos, errors = nil, nil, {}
  local raw_wait, raw_four = false, false
  while i <= n do
    local before = i
    -- %* ... ; is a macro statement comment. It is trivia for scanning,
    -- but it still makes the containing step macro-dependent.
    if source:sub(i, i + 1) == '%*' and not macro_pos then macro_pos = i end
    local next_i = skip_trivia(source, i, at_stmt)
    i = next_i
    if i > n then break end
    local c = source:sub(i, i)
    if kind=='SQL' and source:sub(i,i+1)=='--' then i=raw_line_end(source,i)
    elseif source:sub(i, i + 1) == '/*' then i = scan_block(source, i)
    elseif c == "'" or c == '"' then
      local closed
      local opening = i
      i, closed = scan_string(source, i)
      if c == '"' and not macro_pos then
        local trigger = source:sub(opening + 1, i - 1):find('[%%&][%a_]')
        if trigger then macro_pos = opening + trigger end
      end
      if not closed then
        errors[#errors + 1] = diagnostic(source, 'PAR-004', 'Unterminated string literal', before, i)
      end
      at_stmt = false
    elseif is_macro(source, i) then
      if not macro_pos then macro_pos = i end
      i = i + 1
      at_stmt = false
    elseif at_stmt and (c == '*' or source:sub(i, i + 1) == '%*') then
      if c == '%' and not macro_pos then macro_pos = i end
      i = scan_stmt_comment(source, i)
    else
      local word, after = get_word(source, i)
      local terminator = word == 'RUN' or word == 'QUIT'
      local nextstep = word == 'DATA' or word == 'PROC'
      if word=='DATA' and (kind=='PROC' or kind=='DATASETS') then
        local following=skip_trivia(source,after,false)
        if source:sub(following,following)=='=' then nextstep=false end
      end
      local line_break = source:sub(before, i - 1):find('\n', 1, true) ~= nil
      if word and (terminator or nextstep) and i > start and
          (at_stmt or (line_break and not raw_wait)) then
        if not at_stmt then
          errors[#errors + 1] = diagnostic(source, 'PAR-002',
            'Missing semicolon before ' .. word, i, after,
            'Terminate the preceding statement with a semicolon.')
        end
        if nextstep then return i, false, macro_pos, errors end
        local end_marker = skip_trivia(source, after, false)
        if source:sub(end_marker, end_marker) == ';' then
          local following=kind=='DATASETS' and word=='RUN' and
            get_word(source,skip_trivia(source,end_marker+1,true))
          if following~='DELETE' and following~='CHANGE' and following~='QUIT' then
            return end_marker + 1, true, macro_pos, errors, word
          end
        end
        -- RUN/QUIT without semicolon is not a trustworthy terminator.
      end
      if word then
        if (word == 'DATALINES' or word == 'CARDS' or word == 'DATALINES4' or word == 'CARDS4')
            and at_stmt and kind == 'DATA' then
          raw_wait, raw_four = true, (word:sub(-1) == '4')
        end
        i = after
        at_stmt = false
      elseif c == ';' then
        i = i + 1
        last_semicolon = i
        at_stmt = true
        if raw_wait then
          local found
          i, found = raw_data_end(source, i, raw_four)
          if not found then
            errors[#errors + 1] = diagnostic(source, 'PAR-005',
              'Unterminated inline raw-data section', i - 1, i)
          end
          raw_wait = false
          at_stmt = true
        end
      else
        i = i + 1
        at_stmt = false
      end
    end
  end
  return n + 1, false, macro_pos, errors
end

local function constructor(name)
  local fn = nodes[name]
  assert(type(fn) == 'function', 'Missing required AST constructor: nodes.' .. name)
  return fn
end

local function call_subparser(parser, source, first, finish, opts)
  local subopts = {}
  for k, v in pairs(opts or {}) do subopts[k] = v end
  subopts.limit, subopts.step_end = finish, finish
  return parser.parse(source:sub(1, finish - 1), first, subopts)
end

-- Preserve the subparsers' public fields and attach the canonical AST tags
-- and edges used by visitors. Source errors retain the original text.
local function canonical(node, source)
  if node.tag then return node end
  local kind = node.kind
  node.tag = parser_tags[kind] or kind
  if kind=='SetStatement' or kind=='MergeStatement' then node.sources=node.inputs
  elseif kind=='WhereStatement' then node.condition=node.expression
  elseif kind=='IfStatement' then node.then_body,node.else_body=node.then_branch,node.else_branch end
  local spec=nodes.schema[node.tag]
  if spec then
    for _,field in ipairs(spec.required) do
      if node[field]==nil then spec=nil; break end
    end
  end
  if not spec then
    node.raw=source:sub(node.span.start_offset,node.span.end_offset-1)
    node.tag='Unsupported'
    return node
  end
  for field,mode in pairs(spec.children) do
    local child=node[field]
    if child then
      if mode=='one' then canonical(child,source)
      else for _,item in ipairs(child) do canonical(item,source) end end
    end
  end
  return node
end

local function parse_step_impl(source, pos, opts)
  opts = opts or {}
  local diags = {}
  local first, leading = skip_trivia(source, pos, true)
  if first > #source then return nil, #source + 1, diags end
  local word, after = get_word(source, first)
  if word ~= 'DATA' and word ~= 'PROC' then
    -- Unknown top-level content is bounded by the next safe step header.
    local finish, _, _, scan_diags = boundary(source, first, 'UNKNOWN')
    append(diags, scan_diags)
    diags[#diags + 1] = diagnostic(source, 'PAR-001',
      'Expected DATA or PROC step', first, math.min(first + 1, finish))
    local bad = nodes.unsupported('InvalidStep', {
      span = span(source, first, finish), raw = source:sub(first, finish - 1) })
    return bad, finish, diags
  end

  local proc_name
  if word == 'PROC' then
    local at = skip_trivia(source, after, false)
    proc_name = get_word(source, at)
  end
  local finish, terminated, macro_pos, scan_diags, terminator = boundary(source, first, (proc_name=='SQL' or proc_name=='DATASETS') and proc_name or word)
  append(diags, scan_diags)
  if not terminated then
    diags[#diags + 1] = diagnostic(source, 'PAR-003',
      'Step has no complete RUN; or QUIT; terminator', first, finish,
      'Terminate the step explicitly before the next DATA or PROC header.')
  end
  local details = { span = span(source, first, finish), raw = source:sub(first, finish - 1),
    name = proc_name, macro_dependent = macro_pos ~= nil,
    terminated = terminated, full_span = span(source, pos, finish) }
  if opts.retain_trivia then details.trivia = { leading = leading } end

  -- The syntactic macro marker prevents a partial AST that could wrongly
  -- imply a complete parse. The semantic phase owns support classification.
  if macro_pos then
    diags[#diags + 1] = diagnostic(source, 'PAR-006',
      'Macro-dependent step cannot be parsed without macro expansion', macro_pos,
      math.min(macro_pos + 1, #source + 1))
    details.reason = 'macro-dependent'
    return nodes.unsupported('MacroDependentStep', details), finish, diags
  end

  local parser = word == 'DATA' and datastep or procedures
  assert(type(parser.parse) == 'function', 'Subparser must expose parse(source, pos, opts)')
  local node, next_pos, child_diags = call_subparser(parser, source, first, finish, opts)
  append(diags, child_diags)
  if next_pos and (next_pos < first or next_pos > finish) then
    diags[#diags + 1] = diagnostic(source, 'PAR-007',
      'Subparser returned an invalid source boundary', first, finish)
    node = nil
  end
  if not node then
    local ctor = word == 'DATA' and 'data_step' or 'proc_step'
    details.parse_failed = true
    node = constructor(ctor)(details)
  else
    -- Decorate only metadata fields, leaving semantic children untouched.
    node.span = details.span
    node.full_span = details.full_span
    node.terminated = terminated
    if opts.retain_trivia then node.trivia = details.trivia end
  end
  -- A standalone RUN after SQL QUIT is a no-op. Keep it outside the
  -- SQL subparser's source span and never consume a following step header.
  if node.analytical and terminator=='RUN' then
    local next_word,next_pos=get_word(source,skip_trivia(source,finish,true))
    if next_word=='QUIT' then
      local semi=skip_trivia(source,next_pos,false)
      if source:sub(semi,semi)==';' then finish=semi+1 end
    end
  elseif proc_name=='SQL' and terminator=='QUIT' and opts.spark_fidelity=='idiomatic' then
    local next_word,next_pos=get_word(source,skip_trivia(source,finish,true))
    if next_word=='RUN' then
      local semi=skip_trivia(source,next_pos,false)
      if source:sub(semi,semi)==';' then finish=semi+1 end
    end
  end
  return canonical(node,source), finish, diags
end

function G.parse_step(source, pos, opts)
  assert(type(source) == 'string', 'source must be a string')
  assert(type(pos) == 'number' and pos >= 1 and pos <= #source + 1,
    'pos must be a valid 1-based byte offset')
  return parse_step_impl(source, pos, opts)
end

local function parse_program(source, opts)
  assert(type(source) == 'string', 'source must be a string')
  opts = opts or {}
  local _, _, diags = comments.strip(source)
  local steps, pos = {}, 1
  local all_trivia = {}
  while pos <= #source do
    local before, trivia = skip_trivia(source, pos, true)
    if opts.retain_trivia then append(all_trivia, trivia) end
    if before > #source then break end
    local node, after, step_diags = parse_step_impl(source, pos, opts)
    if node then steps[#steps + 1] = node end
    append(diags, step_diags)
    assert(after > pos, 'Top-level parser must always advance')
    pos = after
  end
  table.sort(diags, function(a, b)
    return a.span.start_offset < b.span.start_offset
  end)
  local data = { units = steps, steps = steps, span = span(source, 1, #source + 1) }
  if opts.retain_trivia then data.trivia = all_trivia end
  return constructor('program')(data), diags
end

function G.parse(source, opts)
  local macro=require('sas2pyspark.parser.macro')
  local preserve=opts and (opts.retain_macros or opts.spark_profile=='minio-hive' or opts.spark_profile=='minio-delta')
  local expanded,map,issues=macro.expand(source,preserve,preserve and opts.spark_fidelity=='idiomatic',
    opts and opts.retain_macros,opts and opts.dialect=='pyspark',opts and opts.spark_fidelity=='idiomatic',opts)
  if not expanded then return nil,issues end
  local ast,diagnostics=parse_program(expanded,opts)
  if preserve or map.stubs or map.runtime then macro.bind_values(ast,map,expanded) end
  if map.lets then ast.lets=macro.retained(ast,map,expanded,opts.spark_schema) end
  local runtime_diagnostics={}
  macro.bind_runtime_references(ast,map,source,runtime_diagnostics)
  if expanded~=source then
    macro.remap(ast,map,source)
    macro.remap(diagnostics,map,source)
    ast.span=span(source,1,#source+1)
    ast.source_map=map
    ast.expanded_source=expanded
  end
  if map.stubs then
    ast.macro_stubs=map.stubs
    macro.stub_diagnostics(map,source,diagnostics)
  end
  append(diagnostics,runtime_diagnostics)
  if map.today then
    diagnostics[#diagnostics+1]={severity='warning',code='MACRO-TODAY',span=map.today,
      message='Macro expansion uses the compiler host date. Supply --batch-date YYYY-MM-DD and recompile for each batch.'}
  end
  append(diagnostics,map.ignored)
  append(diagnostics,map.messages)
  return ast,diagnostics
end

-- A whole-program LPeg expression would hide recovery diagnostics and cannot
-- represent the raw-data state machine cleanly. This public field is optional.
G.pattern = nil
return G
