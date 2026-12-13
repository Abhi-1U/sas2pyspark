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

local lpeg = require('lpeg')
local C = require('sas2pyspark.lexer.comments')

local function strip(source)
  local output, comments, diagnostics = C.strip(source)
  assert.equals(#source, #output)
  for i = 1, #source do
    local b = source:sub(i, i)
    if b == '\r' or b == '\n' then
      assert.equals(b, output:sub(i, i), 'newline at byte ' .. i)
    end
  end
  return output, comments, diagnostics
end

describe('SAS lexical comments', function()
  it('matches valid block comments and exposes malformed diagnostic capture', function()
    assert.equals(5, lpeg.match(C.block_comment, '/**/xyz'))
    assert.equals(6, lpeg.match(C.block_comment, '/***/'))
    local next_pos, diagnostic = lpeg.match(C.block_comment, '/* open')
    assert.equals(8, next_pos)
    assert.equals('LEX-001', diagnostic.code)
    assert.equals(1, diagnostic.start_offset)
    assert.equals(8, diagnostic.end_offset)
  end)

  it('skips whitespace and blocks anywhere but statement comments only at statement start', function()
    assert.equals(10, lpeg.match(C.skip, ' /*abc*/ x'))
    assert.equals(1, lpeg.match(C.skip, '* ignored;'))
    assert.equals(11, lpeg.match(C.skip_stmt_start, '* ignored;x'))
    assert.is_true(C.is_statement_start_context(nil))
    assert.is_true(C.is_statement_start_context('SEMICOLON'))
    assert.is_true(C.is_statement_start_context('THEN'))
    assert.is_false(C.is_statement_start_context('IDENTIFIER'))
    assert.is_false(C.is_statement_start_context('STAR'))
  end)

  it('preserves arithmetic * and ** and comments between expressions', function()
    local input = 'x=a*b; x=a**2; a/*c*/b;'
    local output, comments, diagnostics = strip(input)
    assert.equals('x=a*b; x=a**2; a     b;', output)
    assert.equals(1, #comments)
    assert.equals(0, #diagnostics)
  end)

  it('recognizes * comment; only at statement start, even with apostrophes', function()
    local input = "* don't;\nx=a*b; * hello;\n** comment;"
    local output, comments, diagnostics = strip(input)
    assert.equals(3, #comments)
    assert.equals(0, #diagnostics)
    assert.equals('statement', comments[1].kind)
    assert.equals('        \nx=a*b;         \n           ', output)
  end)

  it('ignores comment-like bytes inside quoted SAS literals and doubled quote escapes', function()
    local input = [[x='/* not comment */'; y="* not;"; z='don''t /*strip*/';]]
    local output, comments = strip(input)
    assert.equals(input, output)
    assert.equals(0, #comments)
  end)

  it('does not parse raw DATALINES/CARDS data as code', function()
    for _, keyword in ipairs({'DATALINES', 'cards', 'DATALINES4', 'CARDS4'}) do
      local ending = keyword:upper():sub(-1) == '4' and ';;;;' or ';'
      local input = 'data t; input x $; ' .. keyword .. ';\n/*raw*/\n* raw;\n%* raw;\n' .. ending .. '\n/*real*/'
      local output, comments, diagnostics = strip(input)
      assert.equals(1, #comments)
      assert.equals('/*real*/', comments[1].text)
      assert.matches('/*raw*/', output, 1, true)
      assert.equals(0, #diagnostics)
    end
  end)

  it('reports unsupported macro comments without erasing their source', function()
    local input = 'x=1; %* macro; y=2;'
    local output, comments, diagnostics = strip(input)
    assert.equals(input, output)
    assert.equals(0, #comments)
    assert.equals(1, #diagnostics)
    assert.equals('LEX-010', diagnostics[1].code)
    assert.equals(6, diagnostics[1].span.start_offset)
  end)

  it('reports unterminated comments and keeps CRLF offsets', function()
    local input = 'x=1;\r\n/* unterminated'
    local output, comments, diagnostics = strip(input)
    assert.equals(1, #comments)
    assert.equals(1, #diagnostics)
    assert.equals('LEX-001', diagnostics[1].code)
    assert.equals(2, diagnostics[1].span.start_line)
    assert.equals(1, diagnostics[1].span.start_col)
    assert.equals(#input + 1, diagnostics[1].span.end_offset)
    assert.equals('x=1;\r\n' .. (' '):rep(#input - 6), output)
  end)

  it('preserves comment newlines and exact byte count over many combinations', function()
    local parts = {'', ' ', '\n', '\r\n', 'x=a*b;', '/*a\nb*/', '* hi;',
      "'/*quoted*/'", 'datalines;\n*raw;\n;\n', '/* unfinished'}
    for _, a in ipairs(parts) do
      for _, b in ipairs(parts) do
        strip(a .. b)
      end
    end
  end)

  it('leaves * between IF and THEN as arithmetic unless it starts a statement', function()
    local input = 'if a/*between*/then x=1;'
    local output, comments = strip(input)
    assert.equals('if a           then x=1;', output)
    assert.equals(1, #comments)
  end)
end)
